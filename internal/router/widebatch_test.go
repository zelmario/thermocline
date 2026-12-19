package router

import (
	"io"
	"log/slog"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/zelmario/thermocline/internal/wire"
)

func wideTestConn() *conn {
	r := &Router{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	return &conn{r: r, log: r.log}
}

func wideFind(batchSize int32, extra ...bson.E) bson.D {
	d := bson.D{{Key: "find", Value: "orders"}, {Key: "filter", Value: bson.D{{Key: "status", Value: "pending"}}},
		{Key: "sort", Value: bson.D{{Key: "created_at", Value: -1}}}, {Key: "limit", Value: int32(50)},
		{Key: "batchSize", Value: batchSize}}
	return append(append(d, extra...), bson.E{Key: "$db", Value: "shop"})
}

func wideReply(t *testing.T, n int, id int64) *wire.Message {
	t.Helper()
	batch := bson.A{}
	for i := 0; i < n; i++ {
		batch = append(batch, bson.D{{Key: "_id", Value: i}})
	}
	m, err := wire.NewMsg(99, 7, bson.D{
		{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: batch}, {Key: "id", Value: id}, {Key: "ns", Value: "shop.orders"}}},
		{Key: "ok", Value: 1.0},
		{Key: "operationTime", Value: bson.Timestamp{T: 5, I: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// mark runs what startMergeSpec and the forward do for one find, and returns
// the message the fast tier is sent.
func wideMark(t *testing.T, c *conn, cmd bson.D) (*wire.Message, bool) {
	t.Helper()
	msg, err := wire.NewMsg(7, 0, cmd)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := msg.CommandDoc()
	plan, ok := mergePlanOf(raw)
	if !ok {
		t.Fatalf("not a merge plan: %v", cmd)
	}
	c.noteWide(raw, "shop.orders", plan)
	return c.widenBatch(msg)
}

func TestWideFindAsksForItsLimit(t *testing.T) {
	c := wideTestConn()
	w, ok := wideMark(t, c, wideFind(10))
	if !ok {
		t.Fatal("a batch of 10 under a limit of 50 was not widened")
	}
	raw, _ := w.CommandDoc()
	if n, _ := raw.Lookup("batchSize").AsInt64OK(); n != 50 {
		t.Fatalf("batchSize sent %v, want 50", raw.Lookup("batchSize"))
	}
	if w.Header.RequestID != 7 {
		t.Fatalf("request id %d, want the client's 7", w.Header.RequestID)
	}
	for _, k := range []string{"find", "filter", "sort", "limit", "$db"} {
		if _, err := raw.LookupErr(k); err != nil {
			t.Fatalf("%s lost on the way: %v", k, raw)
		}
	}

	// Not widened: no batch smaller than the limit, or a single batch the
	// client means to end at.
	for name, cmd := range map[string]bson.D{
		"batch equal to the limit": wideFind(50),
		"single batch":             wideFind(10, bson.E{Key: "singleBatch", Value: true}),
	} {
		c := wideTestConn()
		if _, ok := wideMark(t, c, cmd); ok {
			t.Errorf("%s: widened", name)
		}
	}
}

func TestWideAnswerIsCutToTheClientsBatch(t *testing.T) {
	c := wideTestConn()
	if _, ok := wideMark(t, c, wideFind(10)); !ok {
		t.Fatal("not widened")
	}
	reply := wideReply(t, 25, 0)
	c.wide.reply = reply
	out := c.narrowBatch(reply)
	if out == reply {
		t.Fatal("the whole answer went out as one batch")
	}
	rdoc, _ := out.ReplyDoc()
	batch, _ := rawBatch(rdoc.Lookup("cursor", "firstBatch"))
	if len(batch) != 10 {
		t.Fatalf("first batch %d, want 10", len(batch))
	}
	id, _ := rdoc.Lookup("cursor", "id").AsInt64OK()
	ac, ok := c.r.cursors.get(id)
	if id == 0 || !ok || len(ac.rest) != 15 {
		t.Fatalf("cursor %d registered %v, want the other 15 on it", id, ok)
	}
	if first, _ := ac.rest[0].(bson.Raw).LookupErr("_id"); first.Int32() != 10 {
		t.Fatalf("the rest starts at %v, want 10", first)
	}
	if _, err := rdoc.LookupErr("operationTime"); err != nil {
		t.Fatal("operationTime dropped from the reply")
	}
	if out.Header.ResponseTo != 7 {
		t.Fatalf("responseTo %d, want 7", out.Header.ResponseTo)
	}
	if c.wide != nil {
		t.Fatal("still marked after the reply went out")
	}
}

func TestWideAnswerLeftAlone(t *testing.T) {
	for name, tc := range map[string]struct {
		n     int
		id    int64
		other bool
	}{
		"fits the first batch":           {n: 10},
		"cursor left open past 16MB":     {n: 30, id: 5},
		"another message, the archive's": {n: 25, other: true},
	} {
		c := wideTestConn()
		if _, ok := wideMark(t, c, wideFind(10)); !ok {
			t.Fatal("not widened")
		}
		reply := wideReply(t, tc.n, tc.id)
		c.wide.reply = reply
		sent := reply
		if tc.other {
			sent = wideReply(t, tc.n, tc.id)
		}
		if out := c.narrowBatch(sent); out != sent {
			t.Errorf("%s: rewritten", name)
		}
	}
}
