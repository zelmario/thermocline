package router

import (
	"context"
	"time"

	"github.com/zelmario/thermocline/internal/wire"
)

// An update of one archived document by its _id is three trips in a row: the
// statement reaches the fast tier and matches nothing, interceptWrite copies
// the document up, and the statement is sent again. Measured on the Docker rig
// on 2026-12-15, plgm's updates by _id with 5% of them older than the fast
// tier holds: 5,219 such misses in three minutes at 63ms for the copy-up and
// the retry, after the first attempt, and they were the top of the updates'
// p99 of 94ms.
//
// When the _id is below the line under which the namespace's point reads miss
// (see pointline.go), the document is copied up before the statement is sent,
// which then runs once on a fast tier that holds it. That is what
// guardMultiWrite already does for a statement naming many documents, and for
// the same reason: the copy-up comes before the write, so nothing is applied
// twice.
//
// A wrong guess, a document the fast tier already held, costs what copyUp
// costs for one: an ask of the fast tier and a hold against eviction. The line
// is drawn where that happens to at most one read in four.
//
// It changes nothing about what the statement does. The copy-up is the one a
// miss would have made, made earlier, and the unique key guard and every other
// guard below run on a fast tier that already holds the document, as they do
// on the retry. If it fails, the statement goes on as before and a miss is
// still resolved on the way back.

// copyUpAhead copies up the document a single update by _id names, when its
// _id says it is most likely archived.
func (c *conn) copyUpAhead(ctx context.Context, msg *wire.Message, db string) {
	c.copiedAhead = false
	// The copy-up runs with the router's credentials before mongod has judged
	// the update. proxiedGate has already asked the fast tier whether this
	// client may run it, as it does for every guard. See gateproxied.go.
	if msg.MoreToCome() || msg.CountOf("updates") != 1 {
		return
	}
	cmd, err := msg.CommandDoc()
	if err != nil || inTransaction(cmd) {
		return
	}
	coll, ok := stringField(cmd, "update")
	if !ok {
		return
	}
	ns := db + "." + coll
	if !c.r.cfg.Manages(ns) {
		return
	}
	stmt, ok := msg.FirstOf("updates")
	if !ok || statementIsMulti(stmt, "update") {
		return
	}
	if up, ok := stmt.Lookup("upsert").BooleanOK(); ok && up {
		return
	}
	fdoc, ok := stmt.Lookup("q").DocumentOK()
	if !ok || !filterIsOnlyID(fdoc) {
		return
	}
	id, ok := idFromFilter(fdoc)
	if !ok || !c.r.idBelowLine(ns, id) {
		return
	}
	t0 := time.Now()
	found, promoted, err := c.r.copyUpReport(ctx, ns, id, nil)
	if err != nil {
		c.log.Debug("could not copy a document up ahead of its update; the update goes on as before",
			"ns", ns, "err", err)
		return
	}
	c.copiedAhead = true
	c.r.Stats.CopiedUpAhead.Add(1)
	if !found || !promoted {
		c.r.Stats.CopyUpAheadWasted.Add(1)
	}
	c.r.noteIDOutcome(ns, id, promoted)
	c.r.Metrics.RecordStage(stageCopyUpAhead, time.Since(t0))
}

// noteWriteHit records, for a single update by _id that matched on the
// fast tier, a hit on its namespace's line. One the router copied up ahead
// has its outcome recorded already, and matched because of it.
func (c *conn) noteWriteHit(msg *wire.Message, ns string) {
	if c.copiedAhead || msg.CountOf("updates") != 1 {
		return
	}
	stmt, ok := msg.FirstOf("updates")
	if !ok {
		return
	}
	fdoc, ok := stmt.Lookup("q").DocumentOK()
	if !ok || !filterIsOnlyID(fdoc) {
		return
	}
	if id, ok := idFromFilter(fdoc); ok {
		c.r.noteIDOutcome(ns, id, false)
	}
}
