package feeder

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/zelmario/thermocline/internal/checkpoint"
	"github.com/zelmario/thermocline/internal/config"
	"github.com/zelmario/thermocline/internal/health"
	"github.com/zelmario/thermocline/internal/lease"
	"github.com/zelmario/thermocline/internal/meta"
	"github.com/zelmario/thermocline/internal/primarywatch"
)

// markCaughtUp records that the fast tier has nothing left to mirror.
//
// Lag is measured from the last event applied, which only moves when there is
// an event. On a database that goes quiet, nights and weekends included, that
// timestamp stops moving while the clock does not, so lag climbs without bound
// even though the archive is perfectly up to date. The evictor reads that lag,
// fails closed, and stops evicting for good. It looks exactly like a hang.
//
// An empty change stream poll means everything written so far has been applied,
// so the honest lag at that moment is zero.
// The cluster time comes from the poll's own resume token, which is the whole
// point. MongoDB advances that token past an empty batch precisely to say
// "nothing exists up to here", so it states what this function means instead of
// approximating it.
//
// The clock reading it replaces was wrong twice. It claimed a moment it had not
// proved: an empty poll says the server had nothing more to send when it
// answered, not that a write committed a millisecond earlier had been
// delivered. And it was the feeder's clock, published for a router to compare
// against its own, so on separate hosts the barrier was only as sound as the
// skew between them. The shop test saw the consequence once in 358 order
// placements: "placing one order moved c001889 from 18 to 18", a count that
// should have gone up by one and did not.
//
// The wall clock is still recorded alongside it. Lag is reported to humans in
// seconds and it is what a reader from before this understands, but nothing
// that has a cluster time to hand should be comparing against it.
func (f *Feeder) markCaughtUp(tok bson.Raw) {
	f.lastEventAt = time.Now().UTC()
	if ts, ok := clusterTimeFromToken(tok); ok {
		f.noteEventTS(ts)
	}
}

// markBatchEnd is markCaughtUp for a batch that was used up, unless the batch
// may have ended partway through one commit.
//
// A transaction, and on 8.0 a batched write logged as chained applyOps, puts
// every one of its events at one cluster time. A getMore batch can end
// anywhere among them, and the batch's token then carries that shared time:
// claiming it said every event of the commit was in the archive when the rest
// had not been read. A read waiting for the commit's operationTime passed, and
// the archive still held as live documents the unread tail had deleted. handle
// publishes justBefore an event's time for exactly this reason, and this path
// went round it.
//
// So a batch whose last event shares its time with the event before it, or is
// part of a transaction, leaves the position where handle put it. The next
// batch, or the next empty poll, moves it on.
//
// And a batch that ends on the first event of a time, outside a transaction,
// when the oplog entry at that time is an applyOps: a deleteMany is never a
// retryable write, so it carries no lsid, and 8.0 logs it as one applyOps
// whose events all share its time. Ended after the first of them, the run is
// one and the event has no lsid, and the time was claimed with the rest
// unread. Asked of the oplog only in that case, which is one lookup by ts at a
// batch end, so the barrier keeps its claim at the end of every other batch.
func (f *Feeder) markBatchEnd(ctx context.Context, tok bson.Raw) {
	if ts, ok := clusterTimeFromToken(tok); ok && ts == f.lastCT {
		if f.lastInTxn || f.lastCTRun > 1 {
			return
		}
		// Bounded by the fast tier's primary, like the getMore that brought
		// the batch: a primary that hangs would otherwise hold mirroring for
		// as long as it hangs, though the set elected around it in seconds.
		// Given up, the time is not claimed, which costs one poll.
		gctx, bound := f.primary.NewReader(ctx)
		bound.Begin()
		grouped, err := f.groupedAt(gctx, ts)
		bound.Close()
		if err != nil || grouped {
			return
		}
	}
	f.markBatchPosition(tok)
}

// markBatchPosition is what a used-up batch proves: the archive holds
// everything up to its token's cluster time. Not up to now, which is what
// markCaughtUp says for an empty poll.
//
// A batch end used to take markCaughtUp's clock reading. That is the same
// instant in steady state, when the batch ends a moment after its last event
// was written, and a different one when the feeder is working through a
// backlog: every batch end said mirroring was current. Measured on staging, a
// feeder 1,198 seconds behind in cluster time published 0.37 seconds of lag,
// the number the alert rules watch and the evictor's max_feeder_lag judges.
// The wall time now moves only as far as the token's time, and the events
// handled before it, which noteEventTime keeps the later of.
func (f *Feeder) markBatchPosition(tok bson.Raw) {
	ts, ok := clusterTimeFromToken(tok)
	if !ok {
		return
	}
	f.noteEventTime(time.Unix(int64(ts.T), 0).UTC())
	f.noteEventTS(ts)
}

// groupedAt reports whether the fast tier's oplog entry at ts is an applyOps,
// several events at one time. Without a fast tier client to ask, as in a unit
// test, it says no.
func (f *Feeder) groupedAt(ctx context.Context, ts bson.Timestamp) (bool, error) {
	if f.hot == nil {
		return false, nil
	}
	var entry struct {
		Op string   `bson:"op"`
		O  bson.Raw `bson:"o"`
	}
	// From the primary, whose oplog has every entry the stream delivered: a
	// secondary behind it, through a hot.uri read preference, answered "not
	// there" for a time the stream had already returned. Not there is read as
	// grouped, which costs one poll, max_await; read as alone it claimed the
	// time with a batched delete's tail unread.
	oplog := f.hot.Database("local").Collection("oplog.rs",
		options.Collection().SetReadPreference(readpref.Primary()))
	err := oplog.FindOne(ctx, bson.D{{Key: "ts", Value: ts}},
		options.FindOne().SetProjection(bson.D{{Key: "op", Value: 1}, {Key: "o.applyOps", Value: 1}})).Decode(&entry)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if entry.Op != "c" {
		return false, nil
	}
	_, lerr := entry.O.LookupErr("applyOps")
	return lerr == nil, nil
}

// noteEventTS records how far mirroring has got as a cluster time, and never
// lets that go backwards.
//
// Backwards is possible and is not a paradox: a resume token from an empty poll
// is taken before the batch that follows it is applied, and the two are
// published on different cadences. Mirroring reaching a moment is a claim that
// can only ever be strengthened.
func (f *Feeder) noteEventTS(ts bson.Timestamp) {
	if checkpoint.PackTS(ts) > checkpoint.PackTS(f.lastEventTS) {
		f.lastEventTS = ts
	}
}

// noteEventTime records how far mirroring has got, and never lets that go
// backwards.
//
// An event carries a cluster time, which is a BSON timestamp: one second of
// wall-clock resolution and an increment that only orders events inside that
// second. Converting it to an instant therefore rounds down by up to a second.
// Assigning that straight to lastEventAt made the position lurch backwards
// every time an event arrived, undoing a markCaughtUp that had just recorded
// the true instant, and a fallback read waiting on the position paid for it.
//
// Keeping the later of the two is not a stretched claim. markCaughtUp fires
// when the change stream is empty, so everything written up to that instant is
// already in the archive. An event that arrives afterwards was written
// afterwards, so mirroring it cannot make an earlier statement false.
func (f *Feeder) noteEventTime(ct time.Time) {
	if ct.After(f.lastEventAt) {
		f.lastEventAt = ct
	}
}

// flushAndCheckpoint writes buffered work and saves the resume position, but
// only saves as often as configured. Mirroring is idempotent, so repeating a
// few seconds of work after a restart is cheaper than a checkpoint write per
// event.
func (f *Feeder) flushAndCheckpoint(ctx context.Context) error {
	if err := f.flush(ctx); err != nil {
		return err
	}

	// Everything after the flush asks the archive too, so it is bounded by the
	// archive's primary the same way the flush is. Measured on the box on
	// 2026-11-29 with the archive's primary frozen for 60 seconds under the
	// shop: in 3 of 6 freezes the flush was not what hung, the position
	// publication after it was, and the feeder stood still for the whole 60
	// seconds instead of the 12 the set took to elect around it. A goroutine
	// dump 25 seconds into a freeze had it in checkpoint.(*Positions).Save.
	//
	// What is given up here is a hint, a lease renewal or a checkpoint, and
	// the next flush reaches the new primary. Only a checkpoint save that did
	// not land ends the stream, as it did before.
	ctx, bound := f.coldPrimary.NewReader(ctx)
	defer bound.Close()
	bound.Begin()

	// Renewed here because this is the one place both the busy path and the
	// idle one pass through, and losing it has to stop mirroring rather than be
	// noticed at the next restart. See internal/lease.
	if time.Since(f.heldAt) >= lease.Renew {
		if err := f.hold.Keep(ctx); err != nil {
			if errors.Is(err, lease.ErrLost) {
				f.log.Error("another feeder has taken over, stopping",
					"id", f.cfg.ID, "err", err,
					"effect", "two feeders on one namespace read every delete twice, and an "+
						"eviction is announced once: the second reads a real eviction as the "+
						"application's own delete and tombstones the archive's copy",
					"action", "run one feeder per id; if this one was meant to be the survivor, "+
						"stop the other and start this again")
				return err
			}
			// Anything else is the archive being unreachable, which the writes
			// above would have failed on first. Worth a line, not worth
			// stopping for.
			f.log.Warn("could not renew the feeder lease", "err", err)
		} else {
			f.heldAt = time.Now()
		}
	}

	// The position goes out first and on its own schedule. Everything buffered
	// is now in the archive, which is exactly what a fallback read is waiting
	// to hear, and making it wait for the checkpoint's slower cadence is what
	// used to turn a two millisecond archive read into a one second one.
	f.publishPosition(ctx)

	if len(f.lastToken) == 0 {
		return nil
	}
	if time.Since(f.lastSaved) < f.cfg.CheckpointEvery {
		return nil
	}
	ckSkew, ckSkewKnown := f.clockSkew(ctx)
	// Finished once started, whatever happens to ctx. Its outcome decides what
	// the notices spent since the last save are: covered by this checkpoint and
	// owed a write-off, or left for the replay. A stop that cancelled it after
	// it reached mongod returned an error for a save that had landed, so they
	// were neither: the restart resumed past their deletes and nothing wrote
	// them off. The same stop one step later is what settleOwed is for.
	//
	// Except by the primary it went to: a save waiting on a member the set has
	// replaced is given up, and asked about below on the new one.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), owedGrace)
	stopBound := context.AfterFunc(ctx, func() {
		if bound.Replaced() {
			cancel()
		}
	})
	err := f.cp.Save(sctx, f.cfg.ID, f.lastToken, f.lastEventAt, ckSkew, ckSkewKnown,
		f.lastTokenNS, f.lastTokenTS)
	stopBound()
	cancel()
	if err != nil && bound.Replaced() {
		err = fmt.Errorf("%w: %v", primarywatch.ErrReplaced, err)
	}
	if err != nil {
		// And a save that timed out may have landed too, so it is asked
		// rather than assumed. Holding this token means it is saved.
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), owedGrace)
		tok, _, lerr := f.cp.Load(rctx, f.cfg.ID)
		rcancel()
		if lerr != nil || !bytes.Equal(tok, f.lastToken) {
			return err
		}
		f.log.Warn("the checkpoint was saved though saving it reported an error", "err", err)
	}
	f.lastSaved = time.Now()
	f.reportRate()
	f.publishCounters(ctx)
	f.logSummary()

	// Only now are the eviction announcements this run has used written off.
	//
	// The comment above says mirroring is idempotent, so repeating a few
	// seconds of work after a restart is cheap. That is what the whole
	// checkpoint cadence rests on, and an announcement spent on apply breaks
	// it: the events come round again, there is nothing left to say those
	// deletes were evictions, and the replay tombstones every one of them. The
	// window is one checkpoint interval, and an eviction sweep runs
	// continuously, so it is not a small one.
	//
	// Tied to the checkpoint instead, a crash before the save leaves the
	// announcements standing and the replay classifies them correctly. A crash
	// after it means those events are not replayed at all.
	//
	// From here on these deletes will not be replayed, so writing them off is
	// owed whatever happens to ctx. A SIGTERM between the save and the write-off
	// cancelled it, and the notices then stood for the hour a notice lives with
	// nothing left to spend them: see settleOwed for what one costs.
	f.owedNotices = mergeNotices(f.owedNotices, f.spentNotices)
	f.spentNotices = nil
	f.collectWriteOff(false)
	f.writeOffOwed(ctx)
	return nil
}

// writeOffOwed writes off the owed notices beside mirroring rather than in its
// way, unless a write-off is already running, in which case they wait for the
// next checkpoint.
//
// It used to run here, in line, and mirroring stood still for it: after a sweep
// of 200,000, about 34,000 notices a checkpoint and 2.5 seconds each time, with
// every read that fell through to the archive waiting on the published
// position meanwhile. Nothing about it needs mirroring to wait. The notices it
// takes stay counted as owed until it reports, and ReadEvictionNotices takes
// off only the positions a notice does not record yet, so a delete classified
// meanwhile is judged the same whether the write-off has landed or not.
func (f *Feeder) writeOffOwed(ctx context.Context) {
	if len(f.owedNotices) == 0 || f.writeOffDone != nil {
		return
	}
	batch := f.owedNotices
	f.owedNotices = nil
	f.writingOff = batch
	done := make(chan error, 1)
	f.writeOffDone = done
	go func() {
		octx, cancel := context.WithTimeout(context.WithoutCancel(ctx), owedGrace)
		defer cancel()
		// Recorded first, so there is no moment at which an eviction is
		// neither announced nor recorded. See meta.Evicted. A failure costs
		// only a replay from before this point, which is rare, so it warns.
		if f.cfg.EvictionRecord > 0 && f.hot != nil {
			if err := meta.RecordEvictions(octx, f.hot, batch); err != nil {
				f.log.Warn("could not record evictions on the fast tier", "err", err,
					"note", "an archive restored from a backup older than this cannot tell these "+
						"evictions from deletes when the feeder replays them")
			}
		}
		done <- meta.SpendEvictionNotices(octx, f.cold, batch)
	}()
}

// collectWriteOff takes the result of a write-off running beside mirroring, if
// there is one and it has finished, or waits for it when wait is set. A failed
// one goes back to owed and is tried again at the next checkpoint.
func (f *Feeder) collectWriteOff(wait bool) {
	if f.writeOffDone == nil {
		return
	}
	var err error
	if wait {
		err = <-f.writeOffDone
	} else {
		select {
		case err = <-f.writeOffDone:
		default:
			return
		}
	}
	if err != nil {
		f.log.Warn("could not spend eviction notices", "err", err,
			"effect", "tried again at the next checkpoint and when the feeder stops")
		f.owedNotices = mergeNotices(f.owedNotices, f.writingOff)
	}
	f.writingOff = nil
	f.writeOffDone = nil
}

// owedNow is every position spent and not yet known to be written off: owed,
// and taken by a write-off that has not reported.
func (f *Feeder) owedNow() map[string][]bson.Timestamp {
	if len(f.writingOff) == 0 {
		return f.owedNotices
	}
	all := mergeNotices(nil, f.writingOff)
	return mergeNotices(all, f.owedNotices)
}

// owedGrace bounds writing off notices a saved checkpoint covers, once the
// feeder is stopping.
const owedGrace = 30 * time.Second

// settleOwed makes one last attempt, as the feeder stops, at writing off
// notices a saved checkpoint covers.
//
// Nothing else will. Those deletes are behind the checkpoint, so a restart does
// not replay them, and a notice left with a count no delete will take down
// reads the application's next delete of that document, within the hour, as an
// eviction: the archive keeps it live and the router answers a document the
// application deleted. Measured for the evictor's side of the same channel on
// 2026-10-16.
//
// Only the owed ones. Notices spent since the last save belong to deletes the
// restart will replay, and writing those off now would leave the replay with
// nothing to recognise them by.
func (f *Feeder) settleOwed(ctx context.Context) {
	f.collectWriteOff(true)
	if len(f.owedNotices) == 0 {
		return
	}
	octx, cancel := context.WithTimeout(context.WithoutCancel(ctx), owedGrace)
	defer cancel()
	if err := meta.SpendEvictionNotices(octx, f.cold, f.owedNotices); err != nil {
		f.log.Error("stopping with eviction notices not written off", "err", err,
			"documents", len(f.owedNotices),
			"effect", "for the hour a notice lives, an application delete of one of these "+
				"documents after it is copied back up is read as an eviction, and the archive keeps it")
		return
	}
	f.owedNotices = nil
}

// mergeNotices adds b's spent positions to a's, document by document.
func mergeNotices(a, b map[string][]bson.Timestamp) map[string][]bson.Timestamp {
	if len(b) == 0 {
		return a
	}
	if a == nil {
		a = make(map[string][]bson.Timestamp, len(b))
	}
	for id, at := range b {
		a[id] = append(a[id], at...)
	}
	return a
}

// flush applies every buffered operation to the cold tier, bounded by the
// archive's primary: a flush still waiting on a member the archive's driver has
// seen replaced is given up, and the stream reopens from the checkpoint, which
// mirroring being idempotent makes safe. A primary that hangs answers nothing
// and closes nothing. Measured on the box on 2026-11-29 with the archive's
// primary frozen for 60 seconds: the set elected a new one 12 seconds in, which
// took writes at 22, and the feeder published nothing for the whole 60, so
// reads the router sent to the archive meanwhile were refused as not fresh.
// Seven such freezes under the shop cost the two applications 833 errors before
// this and 249 after it, with the feeder back 2 seconds after the new primary
// took writes.
//
// The error says the primary was replaced rather than that a context was
// cancelled, which the feeder would read as being told to stop.
func (f *Feeder) flush(ctx context.Context) (err error) {
	bctx, bound := f.coldPrimary.NewReader(ctx)
	defer bound.Close()
	bound.Begin()
	defer func() {
		if err != nil && bound.Replaced() {
			err = fmt.Errorf("%w: %v", primarywatch.ErrReplaced, err)
		}
	}()
	return f.flushBuffered(bctx)
}

// flushBuffered is flush without the bound.
//
// Writes are ordered on purpose. An insert followed by a delete of the same
// document can land in one batch, and an unordered bulk write is free to apply
// them the wrong way round.
func (f *Feeder) flushBuffered(ctx context.Context) error {
	retries := f.dueRetries(ctx)
	if len(f.pending) == 0 && len(retries) == 0 {
		return nil
	}
	// Three questions to the archive before a single document is written, and
	// they are asked once per flush rather than once per event. See reportRate:
	// this is where the split says the time is going. About the stream's
	// events only: a flush of refused documents alone has nothing to ask.
	prefetched := f.prefetch(ctx, append(append([]pendingOp(nil), f.pending...), retries...))
	defer prefetched()
	askedFrom := time.Now()
	f.echoes = f.echoes[:0]
	if len(f.pending) > 0 {
		if err := f.resolveDeletes(ctx); err != nil {
			return err
		}
		if dropped, err := f.suppressSessionEchoes(ctx); err != nil {
			return err
		} else if dropped > 0 {
			f.log.Debug("suppressed inserts made in this system's sessions", "count", dropped)
		}
		if dropped, err := f.suppressWarmEchoes(ctx); err != nil {
			return err
		} else if dropped > 0 {
			f.log.Debug("suppressed warmed documents", "count", dropped)
		}
		if dropped, err := f.suppressPromotionEchoes(ctx); err != nil {
			return err
		} else if dropped > 0 {
			f.log.Debug("suppressed promoted documents", "count", dropped)
		}
	}
	f.pace.asking += time.Since(askedFrom)

	now := time.Now().UTC()
	byNS := make(map[string][]mongo.WriteModel)
	// opsByNS mirrors byNS position for position, so a write error's index can
	// be turned back into the document it was about.
	opsByNS := make(map[string][]pendingOp)
	var order []string

	// At the end, after every event this flush holds, so whatever gives their
	// values up lands before them.
	ops := append(append([]pendingOp(nil), f.pending...), retries...)
	for _, op := range ops {
		var model mongo.WriteModel
		switch op.kind {
		case actionUpsert:
			f.warnReservedField(op)
			// See meta.ReplaceModel for the field names a plain replace refuses.
			model = meta.ReplaceModel(op.key, op.doc)
		case actionTombstone:
			// The first tombstone in a namespace is also when its expiry index
			// is settled, so retention costs nothing on a namespace nothing
			// deletes from. See settleTombstoneTTL.
			f.settleTombstoneTTL(ctx, op.ns)
			f.indexTombstones(ctx, op.ns)
			// No upsert. If the archive never received this document there is
			// nothing to mark, and inventing an empty tombstone would be worse
			// than doing nothing.
			model = mongo.NewUpdateOneModel().
				SetFilter(op.key).
				SetUpdate(meta.Tombstone(now))
		default:
			continue
		}
		if _, seen := byNS[op.ns]; !seen {
			order = append(order, op.ns)
		}
		byNS[op.ns] = append(byNS[op.ns], model)
		opsByNS[op.ns] = append(opsByNS[op.ns], op)
	}

	// The documents the application deleted, so their residency records can go
	// with them. See dropResidency.
	var deleted []string
	for _, op := range f.pending {
		if op.kind == actionTombstone {
			deleted = append(deleted, meta.DocID(op.ns, op.id))
		}
	}

	// The lease is renewed after a flush, and this flush has spent time asking
	// the archive before writing. A process paused longer than lease.Stale in
	// there, a VM pause or a long collection, has been replaced by its standby,
	// whose newer writes these would land after: a replacement over a
	// tombstone the standby wrote leaves a deleted document live in the
	// archive. So the lease is asked again before writing once a renewal is
	// due, and a lost one writes nothing. A pause inside the write itself is
	// what lease.Fence, in the flush's own transaction, is for.
	if f.hold != nil && time.Since(f.heldAt) >= lease.Renew {
		if err := f.hold.Keep(ctx); errors.Is(err, lease.ErrLost) {
			f.log.Error("another feeder took over while this one was flushing, so the flush is not written",
				"id", f.cfg.ID, "err", err)
			return err
		} else if err == nil {
			f.heldAt = time.Now()
		}
	}
	prefetched()
	bulkFrom := time.Now()
	defer func() { f.pace.bulk += time.Since(bulkFrom) }()
	results, err := f.writeFlush(ctx, order, byNS, opsByNS, now)
	if err != nil {
		return err
	}
	for _, ns := range order {
		res := results[ns]
		f.log.Debug("mirrored",
			"ns", ns,
			"upserted", res.UpsertedCount,
			"modified", res.ModifiedCount,
			"matched", res.MatchedCount)
		for _, op := range opsByNS[ns] {
			switch {
			case op.retry:
			case op.kind == actionUpsert:
				f.counters.mirrored++
			case op.kind == actionTombstone:
				f.counters.tombstoned++
			}
		}
	}

	// The batch is in the archive, so the announcements it claimed are now this
	// run's to spend. They are not written down yet: that waits for the
	// checkpoint covering these events. See flushAndCheckpoint.
	if len(f.claimedInBatch) > 0 {
		if f.spentNotices == nil {
			f.spentNotices = map[string][]bson.Timestamp{}
		}
		for id, at := range f.claimedInBatch {
			f.spentNotices[id] = append(f.spentNotices[id], at...)
		}
		f.claimedInBatch = nil
	}

	f.dropResidency(ctx, deleted)
	f.undoResurrections(ctx, f.lastPositions())

	f.pending = f.pending[:0]
	f.pendingSince = time.Time{}
	return nil
}

// dropResidency removes the holds for documents the application has deleted.
//
// A residency record says a document was copied up and should stay on the fast
// tier for a while. When the application deletes the document the record
// describes nothing, and what it still does is worse than nothing: the router
// reads these records to decide whether an insert it sees on the fast tier is
// one of its own copy-ups, and a record left behind makes it hide the
// application's next insert of that _id.
//
// Measured. A document is copied up from the archive, the application deletes it
// and the client's change stream delivers the delete, and the application
// inserts it again two seconds later. The insert lands, the document is there,
// and the stream delivers **nothing at all**: an application's own write missing
// from its own change stream. The record's own comment already says what should
// happen, that only the one insert the promotion causes is suppressed and a
// later genuine one is not.
//
// Here rather than in the router, because the feeder sees every delete whichever
// way it arrived, including one applied straight to the fast tier. Only the
// application's: an eviction removes the document too, and the evictor spends
// those holds itself as it goes.
//
// What is left is a race the width of one flush. An application that deletes and
// re-inserts faster than the feeder gets through a batch can still have the
// insert hidden, which is the same window the eviction side accepts, and it is
// bounded by checkpoint_every rather than by the thirty second window it
// replaces.
//
// Best effort. Failing to remove a hold must not stop mirroring: the cost is one
// suppressed insert, and stopping the feeder costs every namespace behind it.
func (f *Feeder) dropResidency(ctx context.Context, ids []string) {
	if len(ids) == 0 {
		return
	}
	// Ended, not deleted, and the difference is a wrong answer.
	//
	// The record is two things at once: a hold saying the document should stay
	// on the fast tier, and the only evidence that the insert the copy-up caused
	// was a promotion rather than somebody writing a document. Deleting it takes
	// the hold away, which is right, and the evidence with it, which is not: a
	// consumer that has not caught up has yet to read that insert, and the
	// router decides whether to hide it when it hands it over.
	//
	// Measured. A document only the archive held, read once through the router
	// so it was copied up, deleted by the application two seconds later, and the
	// stream drained after that: the client was shown **insert then delete** for
	// a document it never inserted. The fuzzer found it first, as four extra
	// inserts in eighty operations.
	//
	// So the end is recorded and the hold released. An insert event at or before
	// that instant is the promotion's own; one after it is the application
	// writing that _id again, which is what deleting the record was for. The row
	// goes on its own TTL as it always did.
	res, err := f.cold.Database(meta.DB).Collection(meta.Residency).UpdateMany(ctx,
		bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}},
		meta.HoldIsOver(time.Now().UTC()))
	if err != nil {
		f.log.Warn("could not end the residency holds for documents the application deleted",
			"documents", len(ids), "err", err,
			"effect", "a client's change stream may not be shown its own insert if one of these "+
				"_ids is written again within thirty seconds",
			"note", "the holds expire on their own TTL, so this corrects itself")
		return
	}
	if res.ModifiedCount > 0 {
		f.log.Debug("ended residency holds for deleted documents", "count", res.ModifiedCount)
	}
}

// resolveDeletes decides, in one round trip, which buffered deletes were
// evictions and which came from the application.
func (f *Feeder) resolveDeletes(ctx context.Context) error {
	var ids []string
	var slots []int
	for i, op := range f.pending {
		if op.kind != actionDeletePending {
			continue
		}
		ids = append(ids, meta.DocID(op.ns, op.id))
		slots = append(slots, i)
	}
	if len(ids) == 0 {
		return nil
	}

	// Read the announcements with their counts, then spend them in event order.
	//
	// Nothing but this consumes one. A copy-up used to delete the notice on the
	// grounds that a document back in the fast tier is not leaving it, which is
	// true of the next eviction and false of the one already in flight: the
	// feeder then found no notice for a delete it had not applied yet and
	// tombstoned a document nothing deleted. See meta.AnnounceEviction.
	//
	// A count rather than a flag, because a document can be evicted, warmed back
	// up and evicted again inside one batch, and the second delete is as
	// announced as the first.
	// The owed ones are taken off there, against what the archive records, so
	// a spend that landed without its reply is not counted twice.
	announced, notes, err := meta.ReadEvictionNoticesIn(ctx, f.cold, ids, f.owedNow())
	if err != nil {
		return err
	}

	// What is left to claim: what the archive still records, minus what this
	// process has already claimed and not yet written down. Both halves are
	// needed. Without the first, a replay after a restart finds nothing and
	// tombstones a real eviction. Without the second, two deletes of one
	// document inside a checkpoint window both spend the same announcement, and
	// the second of them is the application's.
	// Claims for this batch are staged separately and only merged once it is
	// applied, so an attempt that fails part way leaves nothing behind. The
	// halt policy returns from the middle of the loop below, and a write can
	// fail after it.
	f.claimedInBatch = map[string][]bson.Timestamp{}
	avail := make(map[string]int, len(announced))
	for id, n := range announced {
		avail[id] = n - len(f.spentNotices[id])
	}

	// Asked before the announcements, not after them. A delete the record
	// names at its exact position is an eviction whose announcement was spent
	// long ago, which only a replay from an older checkpoint meets; letting it
	// claim an announcement still pending would take the one belonging to a
	// later eviction of the same document, and that one would then be
	// tombstoned. See meta.Evicted.
	var recorded map[meta.EvictedKey]bool
	keys := make([]meta.EvictedKey, len(slots))
	if f.cfg.EvictionRecord > 0 && f.hot != nil {
		for n, slot := range slots {
			keys[n] = meta.EvictedKey{Doc: ids[n], At: f.pending[slot].at}
		}
		if recorded, err = meta.WereEvictions(ctx, f.hot, keys); err != nil {
			return err
		}
	}

	// The positions this process has already claimed an announcement for, and
	// not yet written off or still writing off. A stream reopened from the
	// saved checkpoint inside this process reads those deletes again, and each
	// one is the eviction it was the first time. Asked before the announcement
	// for the reason the record is: the claim from the first pass is still
	// counted against the announcement, so the replay finds none left, and it
	// used to read the eviction as the application's delete and tombstone the
	// archive's only copy. Measured on the box on 2026-11-29 with the fast
	// tier's primary frozen under the shop: 16 evicted orders tombstoned in one
	// reopen, every one of them a live order the shop then could not find.
	claimed := func(id string, at bson.Timestamp) bool {
		return slices.Contains(f.spentNotices[id], at) || slices.Contains(f.owedNotices[id], at) ||
			slices.Contains(f.writingOff[id], at)
	}

	var unannounced int
	// Which namespaces the unannounced ones were in, because that is the only
	// question worth asking about them. See recheckKindOnUnannounced.
	unannouncedIn := map[string]bool{}
	for n, slot := range slots {
		missed := f.lookupMissed[ids[n]]
		delete(f.lookupMissed, ids[n])
		if claimed(ids[n], f.pending[slot].at) {
			f.pending[slot].kind = classifyDelete(true, f.cfg.UnannouncedDeletes)
			continue
		}
		if recorded[keys[n]] {
			f.pending[slot].kind = classifyDelete(true, f.cfg.UnannouncedDeletes)
			f.counters.replayedEvictions++
			if missed {
				// Evicted with the archive holding its newest version, and
				// changed since the position this replay began at. That
				// version was in the archive this replay is repairing, which
				// is the thing that was restored, and the fast tier gave it
				// up: the archive holds an older one, and nothing holds
				// the one the application last wrote.
				f.counters.replayedStale++
				f.log.Error("a document evicted during the replayed window comes back older than the application left it",
					"ns", f.pending[slot].ns, "doc", ids[n],
					"meaning", "it was changed and then evicted after the position this feeder replays from, "+
						"usually the checkpoint of a restored archive backup; the archive holds the version "+
						"from before that change and no tier holds the newer one",
					"action", "rewrite this document from the application's own records")
			}
			continue
		}
		// And only a delete the announcement was for: the evictor's own, in
		// its session, when the notice names one. An application's delete of
		// the same document between the announcement and the evictor's delete
		// is the application's. See meta.EvictionNotice.Accepts.
		ok := avail[ids[n]] > 0 && notes[ids[n]].Accepts(f.pending[slot].session, f.pending[slot].uid)
		if ok {
			avail[ids[n]]--
			// The position of the delete this announcement answers for, so the
			// router can recognise that one delete and not every later delete
			// of the same document.
			f.claimedInBatch[ids[n]] = append(f.claimedInBatch[ids[n]], f.pending[slot].at)
		}
		act := classifyDelete(ok, f.cfg.UnannouncedDeletes)
		if !ok {
			unannounced++
			unannouncedIn[f.pending[slot].ns] = true
		}
		if act == actionHalt {
			op := f.pending[slot]
			return fmt.Errorf("%w: %s %s: set feeder.unannounced_deletes to tombstone or ignore to continue",
				ErrUnannouncedDelete, op.ns, meta.DocID(op.ns, op.id))
		}
		f.pending[slot].kind = act
	}

	if unannounced > 0 {
		f.log.Info("deletes not announced by the evictor",
			"count", unannounced,
			"policy", string(f.cfg.UnannouncedDeletes),
			"note", "treated as application deletes unless policy says otherwise")
		if err := f.recheckKindOnUnannounced(ctx, unannouncedIn); err != nil {
			return err
		}
	}
	return nil
}

// recheckKindOnUnannounced asks again whether a namespace has become a kind
// this feeder must not mirror, when it has just read deletes nothing announced.
//
// checkNamespaceKind runs once per namespace, the first time an event for it
// arrives, and only forgets on a drop. That is right for a collection created
// capped, which is the case it was written for. It leaves one door: a
// collection already being mirrored that is converted afterwards. The router
// refuses convertToCapped on a tiered collection, so it takes somebody running
// it straight at the fast tier's mongod, which is what an operator or a
// migration does.
//
// Measured on 2026-09-14, twenty mirrored documents and then convertToCapped
// with size 4096 applied directly to the fast tier: mongod accepted it, the
// feeder went on running, and filling past the cap left the archive with sixty
// tombstones and two of the original twenty still live. The history the archive
// exists to keep, discarded, with nothing said anywhere.
//
// Asked here rather than on a timer because unannounced deletes are the only
// way this does damage and they are its only symptom: a capped collection
// rolling produces nothing else, and a TTL or clustered expiry is the same
// shape. Rate limited per namespace, because an application deleting its own
// documents is ordinary and produces them too.
func (f *Feeder) recheckKindOnUnannounced(ctx context.Context, in map[string]bool) error {
	if f.hot == nil || len(in) == 0 {
		return nil
	}
	if f.kindRechecked == nil {
		f.kindRechecked = map[string]time.Time{}
	}
	now := time.Now()
	for ns := range in {
		if at, seen := f.kindRechecked[ns]; seen && now.Sub(at) < kindRecheckEvery {
			continue
		}
		f.kindRechecked[ns] = now
		// checkNamespaceKind memoises its answer, and the whole point here is
		// to ask again.
		f.forgetNamespaceKind(ns)
		if err := f.checkNamespaceKind(ctx, ns); err != nil {
			return err
		}
	}
	return nil
}

// Lag reports how far behind the fast tier the last applied event was. It is
// the number to alert on: eviction safety, recovery, and how much data a lost
// fast tier would take with it all hang off this one value.
func (f *Feeder) Lag() time.Duration {
	if f.lastEventAt.IsZero() {
		return 0
	}
	return time.Since(f.lastEventAt)
}

// splitNS divides "db.collection" at the first dot. Collection names may
// contain dots, database names may not.
func splitNS(ns string) (db, coll string) {
	db, coll, _ = strings.Cut(ns, ".")
	return db, coll
}

func (f *Feeder) namespaceDescription() string {
	if len(f.cfg.Namespaces) == 0 {
		return "all except system and " + meta.DB
	}
	return strings.Join(f.cfg.Namespaces, ", ")
}

// compile-time guard that the policy constants stay in sync with classify.
var _ = []config.UnannouncedDeletes{config.Tombstone, config.Ignore, config.Halt}

// skewRemeasure is how often the feeder rereads the archive's clock. Clocks
// drift slowly and a daemon that watched them closely would be paying a round
// trip several times a second to learn nothing.
const skewRemeasure = time.Minute

// clockSkew reports how far this feeder's clock is ahead of the archive's.
//
// It is published with the position so that a router can put the feeder's
// instant and its own into one frame before comparing them. Both daemons talk
// to the archive, so the archive's clock is the reference neither of them has to
// trust the other about.
//
// A failed reading is not an error here. The previous one stands until it can be
// taken again, and a feeder that has never managed one publishes no skew at all,
// which readers understand as "compare the raw instants, as everything did
// before this existed".
func (f *Feeder) clockSkew(ctx context.Context) (time.Duration, bool) {
	if f.skewKnown && time.Since(f.skewAt) < skewRemeasure {
		return f.skew, true
	}
	if !f.skewKnown && time.Since(f.skewAt) < time.Second {
		// A cluster that refuses the reading should not be asked on every
		// publication, which at the default cadence is fifty times a second.
		return 0, false
	}
	skew, err := health.Skew(ctx, f.cold)
	f.skewAt = time.Now()
	if err != nil {
		f.log.Debug("could not read the archive's clock", "err", err)
		return f.skew, f.skewKnown
	}
	if f.skewKnown && health.AbsDuration(skew-f.skew) > health.SkewWarn {
		f.log.Warn("this host's clock moved against the archive's",
			"was", f.skew.Round(time.Millisecond).String(),
			"now", skew.Round(time.Millisecond).String(),
			"effect", "reads that fall through to the archive judge mirroring against this")
	}
	// Said out loud once, the way the evictor says its own. A clock that
	// disagrees disagrees on every publication, and at the default cadence that
	// is fifty log lines a second.
	f.clockOnce.Do(func() {
		if health.AbsDuration(skew) <= health.SkewWarn {
			f.log.Debug("clocks agree with the archive", "skew", skew.Round(time.Millisecond).String())
			return
		}
		f.log.Warn("this clock and the archive's do not agree",
			"skew", skew.Round(time.Millisecond).String(),
			"note", "mirroring lag is measured from an instant stamped here, and so is the wait "+
				"before a read falls through to the archive. Both are corrected for this "+
				"difference, and the correction is only as good as the reading",
			"action", "run NTP on every host that runs a cline daemon")
	})
	f.skew, f.skewKnown = skew, true
	return skew, true
}

// archiveNow is this instant on the archive's clock, as well as this process
// can say, for comparing against something the archive or another daemon
// stamped. It falls back to this host's own when no reading has been managed,
// which is what everything did before there was one.
func (f *Feeder) archiveNow(ctx context.Context) time.Time {
	now := time.Now().UTC()
	if skew, ok := f.clockSkew(ctx); ok {
		return now.Add(-skew)
	}
	return now
}

// publishPosition tells everyone else how far mirroring has got.
//
// A failure here is logged at debug and otherwise ignored. The position is a
// hint that makes fallback reads fast; losing one costs the next such read a
// wait it would have had anyway, and stopping mirroring over it would be
// absurd.
func (f *Feeder) publishPosition(ctx context.Context) {
	if f.cfg.PositionEvery <= 0 || (f.lastEventAt.IsZero() && f.lastEventTS.T == 0) {
		return
	}
	if time.Since(f.lastPublished) < f.cfg.PositionEvery {
		return
	}
	skew, known := f.clockSkew(ctx)
	if err := f.pos.Save(ctx, f.cfg.ID, f.lastEventAt, f.lastEventTS, f.cfg.PositionEvery, skew, known); err != nil {
		f.log.Debug("could not publish the mirroring position", "err", err)
		return
	}
	f.lastPublished = time.Now()
	f.lastBeat.Store(f.lastPublished.UnixNano())
}

// positionBeat is how often keepPositionAlive renews a position the mirroring
// loop has not published for that long. A quarter of the two seconds after
// which a reader calls the feeder stopped (checkpoint.staleAfter's floor).
const positionBeat = 500 * time.Millisecond

// keepPositionAlive renews the published position while the mirroring loop is
// busy elsewhere, so a slow flush is not read as a stopped feeder.
//
// The loop publishes after each flush. Measured on 2026-12-07 with the archive
// at its 3,000 IOPS cap under the Percona load generator, flushes ran past the
// two seconds after which a router calls the feeder stopped, and a router with
// no live position cannot clear a point read with its oplog check: 8,820 point
// reads waited out the barrier for that alone, and most of the 11,935 refused
// were among them. The position those reads were refused on was true all along:
// everything up to it was in the archive, which is all it ever claims.
//
// A beat renews savedAt and nothing else (Positions.Beat), so it cannot move the
// position backwards past a publication made at the same moment.
func (f *Feeder) keepPositionAlive(ctx context.Context) {
	if f.pos == nil || f.cfg.PositionEvery <= 0 {
		return
	}
	t := time.NewTicker(positionBeat)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		last := f.lastBeat.Load()
		if last == 0 || time.Since(time.Unix(0, last)) < positionBeat {
			continue
		}
		bctx, cancel := context.WithTimeout(ctx, positionBeat)
		err := f.pos.Beat(bctx, f.cfg.ID)
		cancel()
		if err != nil {
			f.log.Debug("could not renew the mirroring position", "err", err)
			continue
		}
		f.lastBeat.Store(time.Now().UnixNano())
	}
}

// bsonObjectTooLarge is what MongoDB answers when an update would push a
// document past the 16 MB limit. Measured against PSMDB 8.0: code 10334,
// "Resulting document after update is larger than 16777216".
const bsonObjectTooLarge = 10334

// duplicateKey is what MongoDB answers when a write violates a unique index.
// On the mirroring path it means the archive holds another live document with
// this value, so no retry of this document can ever succeed.
const duplicateKey = 11000

// userWritesBlocked is what the archive answers every write with while an
// operator has turned write blocking on, which MongoDB added in 6.0 and which
// migration tooling uses. It is not a statement about the document, which is
// what makes it different from every other refusal handled here: nothing about
// the batch can be repaired, and the next attempt succeeds the moment the block
// is lifted.
const userWritesBlocked = 371

// writesBlocked reports whether an error is the archive refusing every write
// because an operator has blocked them.
func writesBlocked(err error) bool {
	var bwe mongo.BulkWriteException
	if errors.As(err, &bwe) {
		for _, we := range bwe.WriteErrors {
			if we.Code == userWritesBlocked {
				return true
			}
		}
		if bwe.WriteConcernError != nil && bwe.WriteConcernError.Code == userWritesBlocked {
			return true
		}
	}
	var ce mongo.CommandError
	if errors.As(err, &ce) && ce.Code == userWritesBlocked {
		return true
	}
	return false
}

// writeBatch mirrors one namespace's batch, repairing the one failure it can
// repair rather than retrying it for ever.
//
// Document validation is bypassed here, and that is not a shortcut. A validator
// is a rule about what the application may write, and the fast tier applied it
// when the application wrote. What arrives here is a copy of a document that
// already exists, plus the tombstone this project adds to record a deletion,
// and a schema was never written with that field in mind.
//
// Measured on a tiered collection whose validator was an ordinary $jsonSchema
// with additionalProperties: false. The first delete of a document in it made
// the archive refuse the tombstone, the batch never succeeded, and the feeder
// reopened its change stream on the same event fifteen times in a few seconds.
// Mirroring stopped for every namespace behind it: a write to another
// collection made afterwards never reached the archive at all. One ordinary
// delete, and the archive stops receiving anything.
//
// A document already at the limit has no room for the tombstone field, so
// marking it deleted fails. Left alone that is two failures at once: the
// archive keeps a live copy of a document the application deleted, and a later
// read hands it back; and the batch never succeeds, so the feeder reopens its
// change stream on the same event again and again and *all* mirroring stops.
// Measured before this: thirteen identical reopens, and a 16 MB document the
// application had deleted came back through the router in full.
//
// So the body is dropped to make room for the mark. That loses the archive's
// audit copy of one document, which is worth much less than never returning a
// deleted one, and it is said out loud rather than inferred.
//
// The second is a document the archive's unique index refuses, which happens
// when the fast tier accepted a value the archive already holds. Measured on an
// adoption: 85 identical reopens in 85 seconds, and an order written through
// the router afterwards never reached the archive at all. No retry can succeed,
// because the value is taken by another live archive document, so the document
// is left out of the batch and named. It stays on the fast tier and the evictor
// will not remove it, since a document the archive does not hold is never
// evicted, so the cost is an archive that is missing one document until the
// duplicate is resolved. That is worth far less than all mirroring stopping.
func (f *Feeder) writeBatch(ctx context.Context, ns string, models []mongo.WriteModel,
	ops []pendingOp, now time.Time) (*mongo.BulkWriteResult, error) {

	db, coll := splitNS(ns)
	c := f.cold.Database(db).Collection(coll)

	// Ordered, so MongoDB stops at the first failure and reports its index.
	// One repair per pass therefore makes progress; the bound is the batch
	// itself, so a failure this does not understand still surfaces.
	for attempt := 0; attempt <= len(models); attempt++ {
		res, err := c.BulkWrite(ctx, models,
			options.BulkWrite().SetOrdered(true).SetBypassDocumentValidation(true))
		if err == nil {
			// A write landing is the only honest sign that a block has been
			// lifted: the reopen loop logs a resume on every attempt, including
			// the ones that are about to fail again.
			if f.saidWritesBlocked {
				f.saidWritesBlocked = false
				f.log.Info("the archive is taking writes again, mirroring has resumed",
					"ns", ns)
			}
			f.noteInsertsOverExisting(ns, ops, res)
			f.clearUnmirrored(ctx, ns, ops)
			return res, nil
		}
		if i, dup, ok := refusedByUniqueIndex(err, ops); ok {
			f.refuse(ctx, ns, dup, ops[i].retry, now)
			models = append(models[:i:i], models[i+1:]...)
			ops = append(ops[:i:i], ops[i+1:]...)
			if len(models) == 0 {
				return &mongo.BulkWriteResult{}, nil
			}
			continue
		}
		op, ok := oversizedTombstone(err, ops)
		if !ok {
			return nil, err
		}
		f.log.Warn("an archived document is too large to mark deleted, dropping its body",
			"ns", ns,
			"id", op.id.String(),
			"reason", "the document is at the 16MB limit and the tombstone field does not fit",
			"effect", "the archive keeps the deletion but not the document it stood for",
			"why", "leaving it unmarked would return a deleted document to a later read, and stop all mirroring")
		if _, rerr := c.ReplaceOne(ctx, op.key, meta.MinimalTombstone(op.id, now),
			options.Replace().SetBypassDocumentValidation(true)); rerr != nil {
			return nil, fmt.Errorf("replace oversized tombstone: %w", rerr)
		}
	}
	return nil, fmt.Errorf("mirroring %s made no progress", ns)
}

// clearUnmirrored forgets the rows for documents this batch did get into the
// archive.
//
// Nobody runs a command here after resolving a duplicate, so a row only an
// operator could clear would stand for ever and go on refusing reads of a
// namespace that is whole again. The write that finally lands is the event that
// makes the row untrue, so that is what clears it.
//
// It costs nothing in the ordinary case: the set of namespaces with such rows
// is empty, and this asks only about the ones in it.
// refuse records a document the archive's unique index will not take, which
// no retry can fix. See writeBatch.
func (f *Feeder) refuse(ctx context.Context, ns string, dup refusedDoc, again bool, now time.Time) {
	if again {
		// Already recorded and already said; the retry found it the same.
		f.log.Debug("a refused document is still refused", "ns", ns, "id", dup.id.String(), "err", dup.msg)
		return
	}
	f.log.Error("the archive refuses a document the fast tier accepted, leaving it unmirrored",
		"ns", ns,
		"id", dup.id.String(),
		"err", dup.msg,
		"reason", "another live document in the archive already holds this unique value",
		"effect", "the archive does not hold this document, and the evictor will not remove it "+
			"from the fast tier; every read of this namespace that falls through to the "+
			"archive is refused while this stands, because answering would leave the "+
			"document out, and a lookup by _id still finds it on the fast tier",
		"action", "none while mirroring is behind: the document is offered to the archive again every minute "+
			"with its present image, which clears a clash the fast tier's own later writes clear. One that "+
			"stands is a value only the archive holds: resolve that duplicate; cline preflight lists every "+
			"document in this state, with the index and the colliding key",
		"why", "retrying it in this flush cannot succeed, and retrying it for ever stops mirroring every namespace behind it")
	f.counters.unmirrorable++
	// Recorded where a reader can see it, not only in this log.
	//
	// The archive being a superset of the fast tier is what makes a
	// fall-through read correct, and this document is the one state in
	// which it is not. A router reading this row refuses the reads that
	// would be short by it, rather than answering them short with ok:1.
	// A failure to write the row is logged and nothing more: mirroring
	// every other namespace is worth more than this record, and the
	// next write of the same document tries again.
	f.noteUnmirrored(ns)
	if rerr := meta.RecordUnmirrored(ctx, f.cold, ns, dup.id, dup.msg, now); rerr != nil {
		f.log.Error("could not record the document the archive refuses",
			"ns", ns, "id", dup.id.String(), "err", rerr,
			"effect", "a read that falls through to the archive is short by this document "+
				"and nothing will refuse it")
	}
}

func (f *Feeder) clearUnmirrored(ctx context.Context, ns string, ops []pendingOp) {
	if !f.hasUnmirrored(ns) {
		return
	}
	ids := make([]bson.RawValue, 0, len(ops))
	for _, op := range ops {
		ids = append(ids, op.id)
	}
	// The count decides, not this batch's success. A refusal takes the document
	// out of the batch and retries the rest, so the write that lands is usually
	// one the refused document is no longer in: forgetting the namespace on the
	// strength of it left the row standing and the reads refused for ever after
	// the duplicate was resolved. Measured, on the first version of this.
	left, err := meta.ClearUnmirroredMany(ctx, f.cold, ns, ids)
	if err != nil {
		f.log.Warn("could not clear the record of a document the archive refused",
			"ns", ns, "err", err,
			"effect", "reads of this namespace stay refused until it is cleared")
		return
	}
	if left == 0 {
		f.forgetUnmirrored(ns)
		f.log.Info("the archive now holds every document of this namespace again",
			"ns", ns, "effect", "reads of it are no longer refused")
	}
}

// refusedByUniqueIndex reports whether a bulk write failed because the archive's
// unique index refuses one of its documents, and which one.
//
// It returns the position in the batch, because the answer is to leave that
// document out rather than to repair it: the value belongs to another live
// document in the archive and nothing the feeder can do here changes that.
func refusedByUniqueIndex(err error, ops []pendingOp) (int, refusedDoc, bool) {
	var bwe mongo.BulkWriteException
	if !errors.As(err, &bwe) {
		return 0, refusedDoc{}, false
	}
	for _, we := range bwe.WriteErrors {
		if we.Code != duplicateKey {
			continue
		}
		if we.Index < 0 || we.Index >= len(ops) {
			continue
		}
		return we.Index, refusedDoc{id: ops[we.Index].id, msg: we.Message}, true
	}
	return 0, refusedDoc{}, false
}

// refusedDoc is one document the archive would not take, and why.
type refusedDoc struct {
	id  bson.RawValue
	msg string
}

// oversizedTombstone reports whether a bulk write failed because a tombstone
// did not fit, and which document it was about.
func oversizedTombstone(err error, ops []pendingOp) (pendingOp, bool) {
	var bwe mongo.BulkWriteException
	if !errors.As(err, &bwe) {
		return pendingOp{}, false
	}
	for _, we := range bwe.WriteErrors {
		if we.Code != bsonObjectTooLarge {
			continue
		}
		if we.Index < 0 || we.Index >= len(ops) {
			continue
		}
		if op := ops[we.Index]; op.kind == actionTombstone {
			return op, true
		}
	}
	return pendingOp{}, false
}

// warnReservedField reports an application writing Thermocline's own field.
//
// A document on the fast tier carrying _tcDeletedAt is mirrored faithfully, and
// the archive's copy then looks exactly like a document the application
// deleted. Reads answered by the fast tier still return it and reads that fall
// through do not, so the collection appears to lose documents only when it is
// read past the fast tier's reach. The README calls this a name to avoid; this
// is what turns it from a name to avoid into something an operator is told
// about.
//
// Once per namespace per feeder run. The alternative to warning is refusing,
// and refusing would stop mirroring the collection, which is a larger failure
// than the one being reported.
func (f *Feeder) warnReservedField(op pendingOp) {
	if len(op.doc) == 0 || f.warnedReserved[op.ns] {
		return
	}
	field := ""
	if _, err := op.doc.LookupErr(meta.TombstoneField); err == nil {
		field = meta.TombstoneField
	} else if _, err := op.doc.LookupErr(meta.BodyDroppedField); err == nil {
		field = meta.BodyDroppedField
	}
	if field == "" {
		return
	}
	if f.warnedReserved == nil {
		f.warnedReserved = map[string]bool{}
	}
	f.warnedReserved[op.ns] = true
	f.log.Warn("a document carries a field name Thermocline reserves",
		"ns", op.ns,
		"field", field,
		"effect", "the archive's copy of this document is indistinguishable from one the application deleted, "+
			"so a read the fast tier cannot answer will not return it",
		"action", "rename the field; mirroring continues either way, and this is reported once per collection")
}

// noteInsertsOverExisting counts events that arrived as an insert on the fast
// tier for an _id the archive already held.
//
// Through the router this cannot happen. An insert for an _id the archive holds
// is refused as a duplicate key, which is what one cluster would do, and that
// refusal is what stops a write destroying an archived document. So every one of
// these is an insert that did not come through the router.
//
// Measuring before deciding what to say about it. docs/limitations.md says this
// shape "occurs benignly when a feeder replays events after a restart", and a
// warning that fires in ordinary operation is a line nobody reads. The count is
// here so the claim can be checked against a running deployment rather than
// argued about.
func (f *Feeder) noteInsertsOverExisting(ns string, ops []pendingOp, res *mongo.BulkWriteResult) {
	if res == nil {
		return
	}
	var n int
	for i, op := range ops {
		if !op.wasInsert {
			continue
		}
		if _, upserted := res.UpsertedIDs[int64(i)]; upserted {
			continue
		}
		n++
	}
	if n == 0 {
		return
	}
	f.counters.insertsOverExisting += int64(n)
	f.log.Debug("mirrored an insert onto a document the archive already held",
		"ns", ns, "count", n, "total", f.counters.insertsOverExisting)
}

// publishCounters tells the archive what this feeder has done, so the router can
// export it.
//
// On the checkpoint's cadence rather than the position's. The position is
// written far more often because a fallback read waits on it; nothing waits on
// this, and one more upsert per position write would be paid on the hot path for
// a number nobody reads that fast.
//
// The evictor and the warmer have published this way since the daemon metrics
// went in, and the feeder had not, which left the one daemon whose failures stop
// a document reaching the archive reporting them to a log line and nothing else.
// A daemon's counters reaching only a log is precisely what that work was for.
func (f *Feeder) publishCounters(ctx context.Context) {
	counters := map[string]int64{
		"mirrored":              f.counters.mirrored,
		"tombstoned":            f.counters.tombstoned,
		"unmirrorable":          f.counters.unmirrorable,
		"inserts_over_existing": f.counters.insertsOverExisting,
		"resurrections_undone":  f.counters.resurrectionsUndone,
		"replayed_evictions":    f.counters.replayedEvictions,
		"replayed_stale":        f.counters.replayedStale,
	}
	if err := meta.PublishDaemonReport(ctx, f.cold, "feeder:"+f.cfg.ID, false, counters, nil); err != nil {
		f.log.Debug("could not publish feeder statistics", "err", err)
	}
}
