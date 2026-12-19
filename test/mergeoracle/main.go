// Command mergeoracle checks merged reads through the proxy against what its
// own writes make true, while those writes race the feeder.
//
// One customer's orders are inserted pending and changed to shipped, newest
// first, the way a store moves the orders it just took. Readers ask the proxy
// for that customer's newest pending orders. The archive holds the recent
// orders too, a feeder lag behind, so its copy of an order shipped a moment ago
// still says pending: the case a merged read has to get right.
//
// Every write is timed from the moment it is sent to the moment it is
// acknowledged, so for each read there are orders whose state was settled for
// the whole read and orders that changed during it, which may show either way.
// A read is wrong if it returns an order shipped before the read was sent, or
// leaves out an order that was pending for the whole read and sorts ahead of
// the last order it returned (ahead of nothing when it returned fewer than its
// limit). Nothing is compared with a second database, so nothing else has to
// be held still.
//
//	mergeoracle -uri mongodb://... -db plgmbench -coll orders -secs 120
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type order struct {
	at                  int64 // created_at, unix ms, unique
	insSent, insAck     time.Time
	shipSent, shipAcked time.Time // zero while pending
}

type book struct {
	mu     sync.Mutex
	orders map[bson.ObjectID]*order
	recent []bson.ObjectID // inserted, newest last
}

func main() {
	uri := flag.String("uri", "", "the proxy")
	dbName := flag.String("db", "plgmbench", "database")
	collName := flag.String("coll", "orders", "a tiered collection with an index on {customer_id, created_at}")
	secs := flag.Int("secs", 120, "how long")
	readers := flag.Int("readers", 6, "concurrent readers")
	limit := flag.Int("limit", 20, "the read's limit")
	insertEvery := flag.Duration("insert-every", 20*time.Millisecond, "one insert per")
	shipEvery := flag.Duration("ship-every", 15*time.Millisecond, "one status change per")
	archiveURI := flag.String("archive-uri", "", "the archive, to seed -old pending orders only it holds")
	old := flag.Int("old", 0, "pending orders a year old, written to the archive alone before the run")
	flag.Parse()

	ctx := context.Background()
	cl, err := mongo.Connect(options.Client().ApplyURI(*uri))
	if err != nil {
		fmt.Println("connect:", err)
		os.Exit(2)
	}
	coll := cl.Database(*dbName).Collection(*collName)
	cust := -int64(time.Now().Unix() % 1_000_000_000)
	base := time.Now().UnixMilli()
	b := &book{orders: map[bson.ObjectID]*order{}}
	// History only the archive holds, older than any rule keeps in the fast
	// tier: the read needs the archive for these, so dropping more of its
	// answer than it may shows as an order left out.
	if *old > 0 {
		acl, err := mongo.Connect(options.Client().ApplyURI(*archiveURI))
		if err != nil {
			fmt.Println("archive connect:", err)
			os.Exit(2)
		}
		year := base - 400*86_400_000
		var docs []any
		for i := 0; i < *old; i++ {
			id := bson.NewObjectID()
			at := year + int64(i)
			docs = append(docs, bson.D{{Key: "_id", Value: id}, {Key: "customer_id", Value: cust},
				{Key: "created_at", Value: bson.DateTime(at)}, {Key: "status", Value: "pending"}, {Key: "total", Value: 1.5}})
			t := time.Now()
			b.orders[id] = &order{at: at, insSent: t, insAck: t}
		}
		if _, err := acl.Database(*dbName).Collection(*collName).InsertMany(ctx, docs); err != nil {
			fmt.Println("archive seed:", err)
			os.Exit(2)
		}
		now := time.Now()
		for _, o := range b.orders {
			o.insAck = now
		}
		_ = acl.Disconnect(ctx)
	}
	stop := time.Now().Add(time.Duration(*secs) * time.Second)
	var seq atomic.Int64
	var wg sync.WaitGroup
	var writeErrs, reads, wrong, shipped, inserted atomic.Int64

	// Inserts: pending, created_at a millisecond apart so the sort has no ties.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for time.Now().Before(stop) {
			id := bson.NewObjectID()
			o := &order{at: base + seq.Add(1)}
			o.insSent = time.Now()
			b.mu.Lock()
			b.orders[id] = o
			b.mu.Unlock()
			_, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "customer_id", Value: cust},
				{Key: "created_at", Value: bson.DateTime(o.at)}, {Key: "status", Value: "pending"}, {Key: "total", Value: 10.5}})
			ack := time.Now()
			if err != nil {
				writeErrs.Add(1)
				fmt.Println("insert:", err)
				continue
			}
			b.mu.Lock()
			o.insAck = ack
			b.recent = append(b.recent, id)
			b.mu.Unlock()
			inserted.Add(1)
			time.Sleep(*insertEvery)
		}
	}()

	// Status changes: a pending order among the newest, the newest likeliest.
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewSource(1))
		for time.Now().Before(stop) {
			b.mu.Lock()
			var pick bson.ObjectID
			var o *order
			for try := 0; try < 20 && len(b.recent) > 0; try++ {
				n := len(b.recent)
				back := int(rng.ExpFloat64() * 8)
				if back >= n {
					back = n - 1
				}
				c := b.recent[n-1-back]
				if b.orders[c].shipSent.IsZero() {
					pick, o = c, b.orders[c]
					break
				}
			}
			if o != nil {
				o.shipSent = time.Now()
			}
			b.mu.Unlock()
			if o == nil {
				time.Sleep(*shipEvery)
				continue
			}
			_, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: pick}}, bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "shipped"}}}})
			ack := time.Now()
			if err != nil {
				// Sent and not known: it may have landed, so it stays
				// sent and never counts as settled either way.
				writeErrs.Add(1)
				fmt.Println("update:", err)
			} else {
				b.mu.Lock()
				o.shipAcked = ack
				b.mu.Unlock()
				shipped.Add(1)
			}
			time.Sleep(*shipEvery)
		}
	}()

	opts := options.Find().SetSort(bson.D{{Key: "created_at", Value: -1}}).SetLimit(int64(*limit))
	for r := 0; r < *readers; r++ {
		// Half the readers ask for the shipped orders: a status change moves
		// an order into that answer, where nothing held it before, which a
		// cache has to see as well as an order leaving the pending one.
		status := "pending"
		if r%2 == 1 {
			status = "shipped"
		}
		filter := bson.D{{Key: "customer_id", Value: cust}, {Key: "status", Value: status}}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stop) {
				sent := time.Now()
				cur, err := coll.Find(ctx, filter, opts)
				var got []struct {
					ID     bson.ObjectID `bson:"_id"`
					At     bson.DateTime `bson:"created_at"`
					Status string        `bson:"status"`
				}
				if err == nil {
					err = cur.All(ctx, &got)
				}
				replied := time.Now()
				if err != nil {
					fmt.Println("read:", err)
					wrong.Add(1)
					continue
				}
				reads.Add(1)
				if msg := judge(b, status, sent, replied, got, *limit); msg != "" {
					wrong.Add(1)
					fmt.Printf("WRONG at %s: %s\n", sent.Format("15:04:05.000"), msg)
				}
			}
		}()
	}
	wg.Wait()
	fmt.Printf("mergeoracle: customer %d, %d inserted, %d shipped, %d reads, %d wrong, %d write errors\n",
		cust, inserted.Load(), shipped.Load(), reads.Load(), wrong.Load(), writeErrs.Load())
	if wrong.Load() > 0 {
		os.Exit(1)
	}
}

// judge says what is wrong with one read, or "".
func judge(b *book, status string, sent, replied time.Time, got []struct {
	ID     bson.ObjectID `bson:"_id"`
	At     bson.DateTime `bson:"created_at"`
	Status string        `bson:"status"`
}, limit int) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	seen := map[bson.ObjectID]bool{}
	var last int64 = -1 << 62
	for i, g := range got {
		if seen[g.ID] {
			return fmt.Sprintf("order %s twice", g.ID.Hex())
		}
		seen[g.ID] = true
		if g.Status != status {
			return fmt.Sprintf("order %s is %q in a read of %s", g.ID.Hex(), g.Status, status)
		}
		if i > 0 && int64(g.At) > int64(got[i-1].At) {
			return "not sorted newest first"
		}
		o := b.orders[g.ID]
		if o == nil {
			return fmt.Sprintf("order %s was never written", g.ID.Hex())
		}
		if status == "pending" && !o.shipAcked.IsZero() && o.shipAcked.Before(sent) {
			return fmt.Sprintf("order %s shipped %s before the read was sent, returned as pending",
				g.ID.Hex(), sent.Sub(o.shipAcked))
		}
		if status == "shipped" && (o.shipSent.IsZero() || o.shipSent.After(replied)) {
			return fmt.Sprintf("order %s returned as shipped before its change was sent", g.ID.Hex())
		}
		if o.insSent.After(replied) {
			return fmt.Sprintf("order %s returned before it was sent", g.ID.Hex())
		}
	}
	if len(got) == limit {
		last = int64(got[len(got)-1].At)
	}
	// Settled for the whole read. Pending: acknowledged before it was sent,
	// and no change sent before it was answered. Shipped: the change
	// acknowledged before it was sent.
	var missing []string
	for id, o := range b.orders {
		if seen[id] {
			continue
		}
		if status == "shipped" {
			if o.shipAcked.IsZero() || !o.shipAcked.Before(sent) {
				continue
			}
		} else {
			if o.insAck.IsZero() || !o.insAck.Before(sent) {
				continue
			}
			if !o.shipSent.IsZero() && o.shipSent.Before(replied) {
				continue
			}
		}
		if o.at > last {
			missing = append(missing, fmt.Sprintf("%s@%d", id.Hex(), o.at))
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Sprintf("%d %s orders left out ahead of the last returned (%d returned): %v", len(missing), status, len(got), missing)
	}
	return ""
}
