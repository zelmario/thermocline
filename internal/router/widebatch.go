package router

import (
	"context"
	"strconv"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"

	"github.com/zelmario/thermocline/internal/wire"
)

// A find asking for a first batch smaller than its limit leaves the fast
// tier's top N only partly in hand. Drivers send that shape whenever an
// application sets a batch size: plgm's store sends batchSize 10 with every
// find, and its back office report asks for 50. A merged read then had to ask
// the fast tier again for all of it, and kill the cursor the first ask left
// open. On the shop mix that was 17,153 rereads and 18,229 kills for 41,434
// merged reads, about one extra fast tier command in eight.
//
// So a find that may be merged goes to the fast tier asking for its whole
// limit in one batch, which closes the cursor. Everything after that exchange
// reads the client's own command, as if the client had asked for the larger
// batch itself, which mongod and this router already answer. When the fast
// tier's answer is the one handed back, send cuts it to the first batch the
// client asked for and keeps the rest on a cursor of this router's, the way a
// merged answer larger than its first batch is kept.
//
// The limit bounds what is asked for: mergeMaxLimit, 100 documents.

type wideRead struct {
	reqID int32
	cmd   bson.Raw
	ns    string
	plan  mergePlan
	// reply is the fast tier's answer to the widened find.
	reply *wire.Message
}

// noteWide marks the find being handled as one to widen, when its plan has a
// first batch smaller than its limit and the cursor is meant to continue.
func (c *conn) noteWide(cmd bson.Raw, ns string, plan mergePlan) {
	if plan.batchSize < 0 || plan.batchSize >= plan.limit || plan.singleBatch {
		return
	}
	c.wide = &wideRead{cmd: cmd, ns: ns, plan: plan, reqID: -1}
}

// widenBatch is msg asking for its whole limit in its first batch, or false
// when msg is not the find noteWide marked.
func (c *conn) widenBatch(msg *wire.Message) (*wire.Message, bool) {
	w := c.wide
	if w == nil || w.reqID != -1 || msg.Header.OpCode != wire.OpMsg || msg.MoreToCome() {
		c.wide = nil
		return nil, false
	}
	cmd, err := msg.CommandDoc()
	if err != nil || len(msg.Payloads()) > 0 {
		c.wide = nil
		return nil, false
	}
	elems, err := cmd.Elements()
	if err != nil {
		c.wide = nil
		return nil, false
	}
	out := make(bson.D, 0, len(elems))
	for _, e := range elems {
		if e.Key() == "batchSize" {
			out = append(out, bson.E{Key: "batchSize", Value: int32(w.plan.limit)})
			continue
		}
		out = append(out, bson.E{Key: e.Key(), Value: e.Value()})
	}
	wm, err := wire.NewMsg(msg.Header.RequestID, msg.Header.ResponseTo, out)
	if err != nil {
		c.wide = nil
		return nil, false
	}
	w.reqID = msg.Header.RequestID
	c.r.Stats.WideBatches.Add(1)
	return wm, true
}

// narrowBatch is out as the client asked for it: when out is the fast tier's
// answer to a widened find, its first batch cut to the client's batch size and
// the rest on a cursor of this router's. Anything else is out unchanged, and so
// is an answer the fast tier left a cursor open on, which only a batch past
// 16MB does: the client continues that cursor itself, a larger first batch
// than it asked for being one mongod may give too.
func (c *conn) narrowBatch(out *wire.Message) *wire.Message {
	w := c.wide
	if w == nil || w.reply == nil || out != w.reply {
		return out
	}
	c.wide = nil
	rdoc, err := out.ReplyDoc()
	if err != nil || !replyOK(rdoc) {
		return out
	}
	cur, ok := rdoc.Lookup("cursor").DocumentOK()
	if !ok {
		return out
	}
	if id, ok := cur.Lookup("id").AsInt64OK(); !ok || id != 0 {
		return out
	}
	batch, ok := rawBatch(cur.Lookup("firstBatch"))
	n := w.plan.batchSize
	if !ok || len(batch) <= n {
		return out
	}
	rest := make(bson.A, 0, len(batch)-n)
	for _, d := range batch[n:] {
		rest = append(rest, d)
	}
	ns := w.ns
	if s, ok := cur.Lookup("ns").StringValueOK(); ok {
		ns = s
	}
	id := c.r.cursors.add(&archiveCursor{ns: ns, owner: c.owner(w.cmd), rest: rest})
	// The reply keeps everything else the fast tier said, its operationTime
	// and $clusterTime above all, which a causally consistent session reads.
	payload, err := narrowedReply(rdoc, batch[:n], id, ns)
	if err != nil {
		c.r.cursors.drop(context.Background(), id)
		return out
	}
	narrowed := wire.NewMsgRaw(out.Header.RequestID, out.Header.ResponseTo, payload)
	c.r.Stats.NarrowedBatches.Add(1)
	return narrowed
}

// narrowedReply is the fast tier's reply with its cursor's first batch cut to
// first and the cursor named id, every other element copied as it came.
//
// Encoded directly rather than through bson.Marshal of a bson.D, which
// reflected over every element and every document of the batch: measured on
// the shop mix, NewMsg was 5% of the proxy's CPU, a fifth of it here.
func narrowedReply(rdoc bson.Raw, first []bson.Raw, id int64, ns string) (bson.Raw, error) {
	size := len(rdoc) + len(ns) + 64
	for _, d := range first {
		size += len(d) + 8
	}
	elems, err := rdoc.Elements()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 0, size)
	top, buf := bsoncore.AppendDocumentStart(buf)
	for _, e := range elems {
		if e.Key() != "cursor" {
			buf = append(buf, e...)
			continue
		}
		cur, b := bsoncore.AppendDocumentElementStart(buf, "cursor")
		arr, b := bsoncore.AppendArrayElementStart(b, "firstBatch")
		for i, d := range first {
			b = appendIndexedDocument(b, i, d)
		}
		if b, err = bsoncore.AppendArrayEnd(b, arr); err != nil {
			return nil, err
		}
		b = bsoncore.AppendInt64Element(b, "id", id)
		b = bsoncore.AppendStringElement(b, "ns", ns)
		if buf, err = bsoncore.AppendDocumentEnd(b, cur); err != nil {
			return nil, err
		}
	}
	return bsoncore.AppendDocumentEnd(buf, top)
}

// appendIndexedDocument appends d as element i of an array: the type byte, the
// index as a decimal key, and the document as it is, with no string made for
// the key.
func appendIndexedDocument(dst []byte, i int, d []byte) []byte {
	dst = append(dst, byte(bsoncore.TypeEmbeddedDocument))
	dst = strconv.AppendInt(dst, int64(i), 10)
	dst = append(dst, 0)
	return append(dst, d...)
}
