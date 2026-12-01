package livecache

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/zelmario/thermocline/internal/primarywatch"
)

// maxEventDoc is the largest document the stream carries whole. A larger one
// arrives without it, and its namespace is forgotten instead of updated.
const maxEventDoc = 4 << 20

// Run is the applier: it follows the fast tier's change stream, hands fills to
// workers and installs what they read, all in one goroutine, so a fill and the
// changes around it are applied in one order. See fill.go. skip names
// namespaces never to cache, the system's own.
//
// The stream is read through stream and fills through hot. They may be
// different nodes: a fill reads a snapshot at the position the stream has
// reached, which every member that delivered it has.
// WatchPrimary bounds the cache's change stream by the fast tier's primary.
func (c *Cache) WatchPrimary(w *primarywatch.Watch) { c.primary = w }

func (c *Cache) Run(ctx context.Context, hot, stream *mongo.Client, skip func(ns string) bool, log *slog.Logger) {
	// onPrimaryUntil is when a stream moved to the primary after its
	// secondary stalled goes back to the secondary. See secondaryStall.
	var onPrimaryUntil time.Time
	for ctx.Err() == nil {
		from, until := stream, time.Time{}
		if stream != hot && time.Now().Before(onPrimaryUntil) {
			from, until = hot, onPrimaryUntil
		}
		err := c.follow(ctx, hot, from, from != hot, until, skip, log)
		if errors.Is(err, primarywatch.ErrStalled) {
			onPrimaryUntil = time.Now().Add(secondaryRest)
		}
		// Whatever was applied before the stream broke is still right, but
		// what happened while it was down is unknown, so everything goes.
		c.Reset()
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, errBackToSecondary) {
			// Planned, and reopened at once: the rest after a stalled
			// secondary is over and router.live_cache.stream_from says where
			// the stream belongs.
			log.Info("reading the live cache's change stream from a secondary again, starting it with nothing cached")
			continue
		}
		if errors.Is(err, primarywatch.ErrStalled) {
			// Reopened at once on the primary, as the feeder does: every
			// second waited is a second the cache answers nothing.
			log.Warn("the secondary the live cache's change stream was on stopped answering, "+
				"reading from the primary for a while with nothing cached",
				"err", err, "for", secondaryRest, "stall_bound", secondaryStall)
			continue
		}
		log.Warn("the live cache's change stream stopped, starting it again with nothing cached",
			"err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

const (
	// secondaryStall is how long a wait on the secondary the stream reads
	// from may run before it is given up. A getMore returns within its 5ms
	// await on a member that answers. Nothing replaces a secondary that
	// hangs, so the primary's bound never fires for one; see
	// primarywatch.Reader.StallAfter.
	secondaryStall = 10 * time.Second
	// secondaryRest is how long the stream reads from the primary after a
	// secondary stalled, so a member still hung is not chosen again at once:
	// the driver stops selecting it only when its heartbeat times out.
	secondaryRest = time.Minute
)

// errBackToSecondary ends a stream read from the primary after a stall.
var errBackToSecondary = errors.New("the rest from the stalled secondary is over")

// follow reads the stream until it fails. onSecondary bounds every wait by
// secondaryStall; a non-zero until ends a stream read from the primary in
// place of the secondary, so Run reopens it there.
func (c *Cache) follow(ctx context.Context, hot, stream *mongo.Client, onSecondary bool, until time.Time,
	skip func(ns string) bool, log *slog.Logger) error {
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: bson.D{
			{Key: "operationType", Value: bson.D{{Key: "$in", Value: bson.A{
				"insert", "update", "replace", "delete", "drop", "rename", "dropDatabase", "invalidate",
			}}}},
			// Never cached, so never worth a lookup on the fast tier's primary:
			// the server's own databases and this system's.
			{Key: "ns.db", Value: bson.D{
				{Key: "$nin", Value: bson.A{"admin", "config", "local"}},
				{Key: "$not", Value: bson.Regex{Pattern: "^_thermocline"}},
			}},
		}}},
		{{Key: "$project", Value: bson.D{
			{Key: "operationType", Value: 1}, {Key: "ns", Value: 1}, {Key: "to", Value: 1},
			{Key: "documentKey", Value: 1}, {Key: "clusterTime", Value: 1},
			{Key: "fullDocument", Value: bson.D{{Key: "$cond", Value: bson.A{
				bson.D{{Key: "$lte", Value: bson.A{bson.D{{Key: "$bsonSize", Value: "$fullDocument"}}, maxEventDoc}}},
				"$fullDocument", "$$REMOVE"}}}},
			{Key: "updated", Value: bson.D{{Key: "$concatArrays", Value: bson.A{
				bson.D{{Key: "$map", Value: bson.D{
					{Key: "input", Value: bson.D{{Key: "$objectToArray", Value: bson.D{{Key: "$ifNull", Value: bson.A{"$updateDescription.updatedFields", bson.D{}}}}}}},
					{Key: "as", Value: "f"}, {Key: "in", Value: "$$f.k"}}}},
				bson.D{{Key: "$ifNull", Value: bson.A{"$updateDescription.removedFields", bson.A{}}}},
			}}}},
		}}},
	}
	opts := options.ChangeStream().SetFullDocument(options.UpdateLookup).SetMaxAwaitTime(5 * time.Millisecond)
	// The aggregate that opens the stream is bounded like the getMores after
	// it. See the feeder's runOnce, where an unbounded one waited 49 seconds
	// on a frozen primary.
	octx, obound := c.primary.NewReader(ctx)
	if onSecondary {
		obound.StallAfter(secondaryStall)
	}
	obound.Begin()
	cs, err := stream.Watch(octx, pipeline, opts)
	obound.End()
	ocause := context.Cause(octx)
	obound.Close()
	if err != nil {
		if ctx.Err() == nil && (errors.Is(ocause, primarywatch.ErrStalled) || errors.Is(ocause, primarywatch.ErrReplaced)) {
			return fmt.Errorf("%w: open change stream: %v", ocause, err)
		}
		return err
	}
	defer func() {
		// Bounded: killCursors goes to the member the cursor is on, which may
		// be the one that stopped answering.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_ = cs.Close(cctx)
		cancel()
	}()
	wctx, giveUp := context.WithCancelCause(ctx)
	defer giveUp(nil)
	if !until.IsZero() {
		back := time.AfterFunc(time.Until(until), func() { giveUp(errBackToSecondary) })
		defer back.Stop()
	}
	// Each getMore is bounded by the fast tier's primary, so a stream left on
	// a member that hangs is given up once the set has replaced it, and on a
	// secondary by the stall bound too. See primarywatch.
	wait, bound := c.primary.NewReader(wctx)
	defer bound.Close()
	if onSecondary {
		bound.StallAfter(secondaryStall)
	}
	fctx, stopFills := context.WithCancel(ctx)
	fs := newFillState()
	workers := c.startFills(fctx, hot, fs)
	defer func() {
		stopFills()
		workers.Wait()
	}()
	said := time.Now()
	// What the batch being read has held so far, whether it is a cursor's
	// first, and the largest event the stream has carried, to tell a batch
	// mongod may have cut short. See cutShort.
	batchN, batchBytes, biggest := 0, 0, 0
	var batch []bson.Raw
	var batchCursor int64
	for {
		if time.Since(said) >= 30*time.Second {
			said = time.Now()
			s := c.Stats()
			log.Info("live cache", "entries", s.Entries, "bytes", s.Bytes, "hits", s.Hits, "misses", s.Misses,
				"waited_for_stream", s.Behind, "fills", s.Fills, "dropped", s.Dropped, "refused_shapes", s.Refusals, "unproven", s.Unproven)
		}
		// Fills first, so a miss waits at most one poll for its entry. Both
		// only hand out and take back: the reads run on the workers.
		c.collect(fs)
		c.dispatch(fs)
		bound.Begin()
		got := cs.TryNext(wait)
		bound.End()
		if got {
			batchN++
			batchBytes += len(cs.Current)
			biggest = max(biggest, len(cs.Current))
			// Held to the end of the batch: an update's looked-up document can
			// hold writes later in the same batch. See applyBatch.
			batch = append(batch, append(bson.Raw(nil), cs.Current...))
			// The end of a batch is a position the stream has passed even
			// while it is never empty, which is when the pending marks wait
			// longest for one. See Advance.
			//
			// Under steady writes the batch's token is most often the last
			// event's own, not a high-water mark. Closing a time only on a
			// high-water mark took test/txnpairs from 12,025 hits to 30 in
			// three minutes and made no read more correct: mongod returns a
			// transaction's events in one batch, short of the 16MB cut that
			// Advance already names.
			//
			// Short of that cut is not never. Each update carries its looked-up
			// document, up to maxEventDoc, so a transaction updating 200
			// documents of 100KB fills a batch past 16MB; and the driver resumes
			// on its own after a failover with a fresh aggregate, whose first
			// batch holds 101 events. A batch that may have been cut that way
			// and ends at an event's own token closes nothing: the next event,
			// or the next poll, does.
			//
			// Only a cursor's first batch stops at 101. A getMore stops at
			// 16MB alone, and under steady writes holds more than 101 events
			// as a matter of course: counted against every batch, the rule
			// kept the busiest namespace refused through every round trip.
			if cs.RemainingBatchLength() == 0 {
				tok := cs.ResumeToken()
				first := cs.ID() != batchCursor
				batchCursor = cs.ID()
				cut := cutShort(batchN, batchBytes, first, biggest) && eventToken(tok)
				c.applyBatch(batch, cut, skip, fs)
				batch = batch[:0]
				if at, ok := clusterTimeFromToken(tok); ok && !cut {
					c.Advance(at)
				}
				batchN, batchBytes = 0, 0
			}
			continue
		}
		if ctx.Err() == nil && wait.Err() != nil {
			if cause := context.Cause(wait); cause != nil && !errors.Is(cause, context.Canceled) {
				return cause
			}
		}
		if err := cs.Err(); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// An empty batch's token is a high-water mark, except where the stream
		// has not yet read past where it resumed: then it is the resume point,
		// an event's own token, and that event may be the middle of a commit
		// the batch before was cut in. Closing on it answered the commit half
		// applied, so only a high-water mark closes from here.
		if tok := cs.ResumeToken(); !eventToken(tok) {
			if at, ok := clusterTimeFromToken(tok); ok {
				c.Advance(at)
			}
		}
	}
}

// applyBatch applies one batch of the stream's events, in order.
//
// An update event carries its document as looked up when the server built the
// batch, not as the update left it, and MongoDB says so: the most current
// majority-committed version. Applied as it came, a document updated again
// later in the same batch went into the cache with that later write while the
// cache's position was still the first update. Measured on the box on
// 2026-11-26 with two routers on the blog and the stream on a secondary two
// seconds behind: an article answered with 6,749 views at a position where it
// had 6,716, the 33 views counted in the two seconds the batch spanned.
//
// The lookup reads a majority snapshot no later than the batch's own end, so
// in a batch the server ended on its own every write it can hold is an event of
// that batch. A namespace with a document updated and then changed again in
// the batch is held, as a write of the router's own is, until the stream has
// applied that document's last event: from before the first is applied, so no
// read sees it ahead. A batch the server may have cut short ends before writes
// the lookups may hold, so a namespace it updates is dropped before it is
// applied, and filled again from snapshots read at the stream's position.
func (c *Cache) applyBatch(batch []bson.Raw, cut bool, skip func(ns string) bool, fs *fillState) {
	c.holdLookups(batch, cut, fs)
	for _, ev := range batch {
		c.handle(ev, skip, fs)
	}
}

// holdLookups is applyBatch's hold, taken before any event of the batch is
// applied.
func (c *Cache) holdLookups(batch []bson.Raw, cut bool, fs *fillState) {
	last := map[string]bson.Timestamp{}
	events := map[string]int{}
	updated := map[string]bool{}
	for _, ev := range batch {
		k, ns, at, op, ok := eventDoc(ev)
		if !ok {
			continue
		}
		events[k]++
		last[k] = at
		if op == "update" {
			updated[ns] = true
		}
	}
	if cut {
		for ns := range updated {
			c.DropNS(ns)
			fs.forget(ns)
		}
	} else {
		for _, ev := range batch {
			k, ns, _, op, ok := eventDoc(ev)
			if ok && op == "update" && events[k] > 1 {
				c.NoteWrite(ns, last[k])
			}
		}
	}
}

// eventDoc reads which document an event is about: its namespace and _id as
// one key, the namespace, its time and its operation. ok is false for an event
// about no single document.
func eventDoc(ev bson.Raw) (key, ns string, at bson.Timestamp, op string, ok bool) {
	op, _ = ev.Lookup("operationType").StringValueOK()
	db, _ := ev.Lookup("ns", "db").StringValueOK()
	coll, _ := ev.Lookup("ns", "coll").StringValueOK()
	t, i, tok := ev.Lookup("clusterTime").TimestampOK()
	id, err := ev.LookupErr("documentKey", "_id")
	if db == "" || coll == "" || !tok || err != nil {
		return "", "", bson.Timestamp{}, "", false
	}
	ns = db + "." + coll
	idk, iok := idKey(id)
	if !iok {
		// An _id this cannot key is held by its namespace instead.
		idk = "\x00ns"
	}
	return ns + "\x00" + idk, ns, bson.Timestamp{T: t, I: i}, op, true
}

func (c *Cache) handle(ev bson.Raw, skip func(ns string) bool, fs *fillState) {
	var e struct {
		Op string `bson:"operationType"`
		NS struct {
			DB   string `bson:"db"`
			Coll string `bson:"coll"`
		} `bson:"ns"`
		To struct {
			DB   string `bson:"db"`
			Coll string `bson:"coll"`
		} `bson:"to"`
		Key     bson.Raw       `bson:"documentKey"`
		At      bson.Timestamp `bson:"clusterTime"`
		Full    bson.RawValue  `bson:"fullDocument"`
		Updated []string       `bson:"updated"`
	}
	// A copy first: the event is the cursor's buffer, which it reuses for the
	// next batch, and what is decoded from it below points into it. Kept, those
	// documents would turn into whatever the next events held.
	ev = append(bson.Raw(nil), ev...)
	if err := bson.Unmarshal(ev, &e); err != nil {
		c.Reset()
		return
	}
	// Only a document is a document. An update whose document was deleted
	// before the lookup carries null, and stored as one it reads back as a
	// batch that decodes to nothing.
	//
	// Null and missing are two different answers. Null is a document that is
	// gone. Missing is the pipeline above dropping one over maxEventDoc, which
	// still exists: read as gone, it was taken out of complete entries and a
	// list came back short.
	missing := e.Full.Type == 0
	var full bson.Raw
	if d, ok := e.Full.DocumentOK(); ok {
		full = d
	}
	ns := e.NS.DB + "." + e.NS.Coll
	switch e.Op {
	case "drop", "rename", "invalidate":
		c.DropNS(ns)
		fs.forget(ns)
		if e.To.Coll != "" {
			c.DropNS(e.To.DB + "." + e.To.Coll)
			fs.forget(e.To.DB + "." + e.To.Coll)
		}
		c.saw(e.At)
		return
	case "dropDatabase":
		fs.forget("")
		c.forgetPlain(e.NS.DB + ".")
		c.mu.Lock()
		for _, en := range c.entries {
			if len(en.shape.ns) > len(e.NS.DB) && en.shape.ns[:len(e.NS.DB)+1] == e.NS.DB+"." {
				c.drop(en)
			}
		}
		c.mu.Unlock()
		c.saw(e.At)
		return
	}
	if e.NS.Coll == "" || skip(ns) {
		c.saw(e.At)
		return
	}
	id, err := e.Key.LookupErr("_id")
	if err != nil {
		c.DropNS(ns)
		fs.forget(ns)
		c.saw(e.At)
		return
	}
	ch := Change{NS: ns, Op: e.Op, ID: id, Doc: full, Updated: e.Updated, At: e.At}
	if e.Op != "delete" && missing {
		// Too large to carry: what changed is unknown.
		c.DropNS(ns)
		fs.forget(ns)
		c.saw(e.At)
		return
	}
	fs.keep(ch)
	c.Apply(ch)
}

func (c *Cache) unproven(q Query) {
	c.Unproven.Add(1)
	c.mu.Lock()
	key := q.entryKey()
	delete(c.filling, key)
	if len(c.unprovenAt) >= maxUnproven {
		clear(c.unprovenAt)
	}
	c.unprovenAt[key] = time.Now()
	c.mu.Unlock()
}

func hasEq(q Query, field string) bool {
	for _, p := range q.Eq {
		if p.Field == field {
			return true
		}
	}
	return false
}

func (c *Cache) unpend(q Query) {
	c.mu.Lock()
	delete(c.filling, q.entryKey())
	c.mu.Unlock()
}

func splitNS(ns string) (string, string) {
	for i := 0; i < len(ns); i++ {
		if ns[i] == '.' {
			return ns[:i], ns[i+1:]
		}
	}
	return ns, ""
}

// clusterTimeFromToken reads the cluster time a resume token marks. The same
// decoding as the feeder's; see feeder/resumetoken.go.
func clusterTimeFromToken(tok bson.Raw) (bson.Timestamp, bool) {
	if len(tok) == 0 {
		return bson.Timestamp{}, false
	}
	data, ok := tok.Lookup("_data").StringValueOK()
	if !ok || len(data) < 18 {
		return bson.Timestamp{}, false
	}
	raw, err := hex.DecodeString(data[:18])
	if err != nil || raw[0] != 0x82 {
		return bson.Timestamp{}, false
	}
	return bson.Timestamp{
		T: uint32(raw[1])<<24 | uint32(raw[2])<<16 | uint32(raw[3])<<8 | uint32(raw[4]),
		I: uint32(raw[5])<<24 | uint32(raw[6])<<16 | uint32(raw[7])<<8 | uint32(raw[8]),
	}, true
}

// cutShort reports whether a batch of n events and size bytes may have been
// ended by mongod's limits rather than by running out of events: the 101 of a
// cursor's first batch, or 16MB less room for one more event. An event holds
// its document up to maxEventDoc, but its _id and documentKey both carry the
// document's _id, which nothing bounds, so the room is the larger of that and
// the biggest event the stream has carried.
func cutShort(n, size int, first bool, biggest int) bool {
	room := max(maxEventDoc+(1<<20), biggest)
	return (first && n >= 101) || size+room >= 16<<20
}

// eventToken reports whether a resume token is an event's own rather than a
// high-water mark. Measured on 8.0: the byte after the token's version is
// 0x29 (type 0) for a high-water mark and 0x2C (type 128) for an event. A
// layout this does not know reads as an event, which only means a batch end
// closes nothing and the next event does.
func eventToken(tok bson.Raw) bool {
	data, ok := tok.Lookup("_data").StringValueOK()
	if !ok || len(data) < 24 {
		return true
	}
	b, err := hex.DecodeString(data[18:24])
	if err != nil || b[0] != 0x2B {
		return true
	}
	return b[2] != 0x29
}

// TokenTime is clusterTimeFromToken for the router's own streams.
func TokenTime(tok bson.Raw) (bson.Timestamp, bool) { return clusterTimeFromToken(tok) }
