// Package evictor removes documents from the fast tier once the archive holds
// them.
//
// It is the only supported way to remove data from the fast tier, and it earns
// that by announcing every document before deleting it. The feeder reads those
// announcements to tell an eviction apart from an application delete, which is
// what keeps the archive complete without also resurrecting deleted records.
//
// Nothing is removed unless the archive is confirmed to hold that specific
// document, and nothing is removed at all while mirroring is behind.
package evictor

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/zelmario/thermocline/internal/config"
	"github.com/zelmario/thermocline/internal/health"
	"github.com/zelmario/thermocline/internal/indexprobe"
	"github.com/zelmario/thermocline/internal/lease"
	"github.com/zelmario/thermocline/internal/meta"
	"github.com/zelmario/thermocline/internal/watermark"
)

// Evictor removes eligible documents from one fast tier.
type Evictor struct {
	hot    *mongo.Client
	cold   *mongo.Client
	cfg    config.EvictorConfig
	check  *health.Checker
	log    *slog.Logger
	dryRun bool

	// maxHealthWait bounds how long a paused sweep waits for the cluster to
	// recover. Zero waits indefinitely, which is what a long-running daemon
	// should do. A one-shot run sets it so the command actually returns.
	maxHealthWait time.Duration

	// total accumulates across sweeps, because a counter that resets every pass
	// tells an alert nothing.
	total Stats

	marks   *watermark.Store
	limiter *limiter
	// beforeDelete runs between a step's announcement and its delete, and
	// afterDelete between the delete and the question of what it left, for a
	// test to put an application write or a copy-up in those moments. Nil
	// outside tests.
	beforeDelete, afterDelete func()
	// hold is what keeps two sweeps from overlapping, and heldAt paces its
	// renewal. See RunOnce and keepLease.
	hold   *lease.Lease
	heldAt time.Time
	// reconciled says the announcements a predecessor left have been looked
	// at, which happens once per process. See takeBackOrphans.
	reconciled bool

	// unagedSeen records which namespaces have already been counted for
	// documents the rule cannot age, so the scan that costs happens once per
	// process rather than once per sweep. See warnAboutUnaged.
	// clockOnce keeps the comparison with the archive's clock to one per run:
	// it is a property of the machines, not of a sweep.
	clockOnce sync.Once

	unagedMu   sync.Mutex
	unagedSeen map[string]bool

	// skew is how far this clock is from the archive's, as last measured. It is
	// published rather than only logged, because it is the difference that loses
	// documents: see checkClock.
	skewMu    sync.Mutex
	skew      time.Duration
	skewKnown bool

	// ceilings is each rule's _id ceiling as this sweep raised it. Nothing
	// above it is removed. See raiseIDCeilings.
	ceilings map[string]watermark.IDCeiling
}

// lastSkew reports the most recent clock comparison with the archive.
func (e *Evictor) lastSkew() (time.Duration, bool) {
	e.skewMu.Lock()
	defer e.skewMu.Unlock()
	return e.skew, e.skewKnown
}

// keepLease renews this sweep's claim, at most as often as the lease asks for.
//
// A failure that is not the lease being gone is left alone: the archive being
// unreachable stops the sweep at its next write anyway, and stopping here would
// report it as somebody else sweeping, which it is not.
func (e *Evictor) keepLease(ctx context.Context) error {
	if e.dryRun || time.Since(e.heldAt) < lease.Renew {
		return nil
	}
	if err := e.hold.Keep(ctx); err != nil {
		if errors.Is(err, lease.ErrLost) {
			e.log.Warn("another sweep took over, stopping this one", "err", err)
			return err
		}
		e.log.Debug("could not renew the evictor lease", "err", err)
		return nil
	}
	e.heldAt = time.Now()
	return nil
}

// archiveNow is this instant on the archive's clock, as well as this process
// can say. It falls back to its own when no comparison has been managed, which
// is what everything did before there was one.
func (e *Evictor) archiveNow() time.Time {
	now := time.Now().UTC()
	if skew, ok := e.lastSkew(); ok {
		return now.Add(-skew)
	}
	return now
}

// SetMaxHealthWait bounds how long RunOnce waits for an unhealthy cluster
// before giving up. Zero, the default, waits indefinitely.
func (e *Evictor) SetMaxHealthWait(d time.Duration) { e.maxHealthWait = d }

// publish records what this evictor has done so far, so it can be alerted on.
//
// Cumulative rather than per pass, because that is what a counter means. The
// interesting alert is not any of these numbers, it is the time since the last
// pass: an evictor that has stopped, or is failing closed on mirroring lag,
// looks exactly like a healthy one from outside until somebody notices it has
// not run.
func (e *Evictor) publish(ctx context.Context, s Stats) {
	e.total.Scanned += s.Scanned
	e.total.Evicted += s.Evicted
	e.total.Held += s.Held
	e.total.Unconfirmed += s.Unconfirmed
	e.total.Backoffs += s.Backoffs
	counters := map[string]int64{
		"scanned":     int64(e.total.Scanned),
		"evicted":     int64(e.total.Evicted),
		"held":        int64(e.total.Held),
		"unconfirmed": int64(e.total.Unconfirmed),
		"backoffs":    int64(e.total.Backoffs),
	}
	var gauges map[string]float64
	if skew, ok := e.lastSkew(); ok {
		// Published every pass, because a clock drifts while a daemon runs and
		// the log said this once at startup and never again.
		gauges = map[string]float64{"clock_skew_seconds": skew.Seconds()}
	}
	if err := meta.PublishDaemonReport(ctx, e.cold, "evictor", s.DryRun, counters, gauges); err != nil {
		e.log.Warn("could not publish evictor statistics", "err", err)
	}
}

// Stats reports one run. On a dry run, Evicted counts what would have been
// removed.
type Stats struct {
	Scanned     int
	Evicted     int
	Held        int
	Unconfirmed int
	Backoffs    int
	// AboveCeiling counts candidates left in place because their _id is above
	// the sweep's _id ceiling. See raiseIDCeilings.
	AboveCeiling int
	DryRun       bool
	// Paused says the sweep stopped part way because an operator paused
	// eviction while it ran.
	Paused bool
}

// LogArgs returns the sweep summary as slog key-value pairs. The evicted count
// is labelled differently on a dry run, because "evicted=40" in a log somebody
// greps six months from now should not describe documents that are still there.
func (s Stats) LogArgs() []any {
	removed := "evicted"
	if s.DryRun {
		removed = "would_evict"
	}
	return []any{
		"scanned", s.Scanned,
		removed, s.Evicted,
		"held", s.Held,
		"unconfirmed", s.Unconfirmed,
		"backoffs", s.Backoffs,
	}
}

// New builds an Evictor. It does not contact either cluster.
func New(hot, cold *mongo.Client, cfg config.EvictorConfig, dryRun bool, log *slog.Logger) *Evictor {
	return &Evictor{
		hot:     hot,
		cold:    cold,
		cfg:     cfg,
		check:   health.New(hot, cold, cfg.FeederID),
		log:     log,
		dryRun:  dryRun,
		marks:   watermark.New(cold),
		limiter: newLimiter(cfg.Rate),
		hold:    lease.New(cold, "evictor", cfg.FeederID),
	}
}

// RunOnce walks every rule once and returns when there is nothing left to
// remove at the current boundary.
//
// One sweep at a time across the whole deployment, which the lease is what
// enforces. Two sweeps overlapping announce the same eviction twice and delete
// it once, so a count is left standing on the notice, and the next delete of
// that _id -- the application's own, whenever it comes -- is read as the
// eviction that never happened: the archive keeps a live copy of a document its
// owner deleted. The shape that arranges it is ordinary, an operator running
// cline evict --once while the daemon is up.
//
// A pass rather than a process, because that is the thing that must not
// overlap. Two evictors taking turns are two ordinary sweeps.
//
// A dry run takes nothing. It announces nothing and removes nothing, so it
// cannot do the damage, and making it wait for a daemon's pass would make the
// one command an operator reaches for when they want to understand the system
// the one command that will not answer.
func (e *Evictor) RunOnce(ctx context.Context) (Stats, error) {
	if !e.dryRun {
		if err := e.hold.Take(ctx); err != nil {
			return Stats{DryRun: e.dryRun}, err
		}
		e.heldAt = time.Now()
		defer func() {
			if err := e.hold.Release(context.WithoutCancel(ctx)); err != nil {
				e.log.Debug("could not release the evictor lease", "err", err)
			}
		}()
	}

	// An operator hold comes first, before any candidate is even looked at.
	// See meta.EvictionPausedMarker for the case it exists for: an archive that
	// has been restored can hold an older version of a document, which the
	// per-document check confirms as present, and the fast tier's newer copy is
	// then removed.
	if rec, paused, err := meta.EvictionPaused(ctx, e.cold); err != nil {
		e.log.Warn("could not read the eviction hold, not evicting", "err", err)
		return Stats{DryRun: e.dryRun}, nil
	} else if paused {
		e.log.Warn("eviction is paused by an operator, removing nothing",
			"since", rec.Since, "reason", rec.Reason,
			"remedy", "cline resume --config <file> when the archive is trustworthy again")
		s := Stats{DryRun: e.dryRun}
		e.publish(ctx, s)
		return s, nil
	}

	e.checkClock(ctx)
	if !e.dryRun && !e.reconciled {
		e.reconciled = true
		e.takeBackOrphans(ctx)
	}

	total := Stats{DryRun: e.dryRun}
	if e.dryRun {
		e.log.Info("dry run, nothing will be removed")
	}

	// Fixed here, so the boundary a claim is narrowed to is the same one the
	// sweep then evicts against. Computing it again inside the rule would move
	// it forward by however long the wait took, and evict a slice the claim was
	// never narrowed past.
	boundaries := make(map[string]time.Time, len(e.cfg.Rules))
	for _, rule := range e.cfg.Rules {
		boundaries[rule.NS] = cutoff(time.Now(), rule.OlderThan.D())
	}

	// Every claim narrowed first, then one wait, then the removals.
	//
	// The wait is what lets readers holding a cached claim re-read it before
	// anything it covered is removed, and it has to come after the raise. Doing
	// it inside each rule means paying it once per rule: a deployment tiering
	// twenty namespaces would spend two minutes of every sweep waiting, and an
	// evictor on a one minute cycle would never keep up. Raising them all first
	// makes one wait serve all of them, because by the time the first removal
	// happens every claim has been narrowed and the window has passed.
	if err := e.narrowClaims(ctx, boundaries); err != nil {
		return total, err
	}

	for _, rule := range e.cfg.Rules {
		s, err := e.runRule(ctx, rule, boundaries[rule.NS])
		total.Scanned += s.Scanned
		total.Evicted += s.Evicted
		total.Held += s.Held
		total.Unconfirmed += s.Unconfirmed
		total.Backoffs += s.Backoffs
		if err != nil {
			return total, err
		}
		if s.Paused {
			break
		}
	}
	e.publish(ctx, total)
	return total, nil
}

// Run walks every rule repeatedly, pausing between sweeps.
func (e *Evictor) Run(ctx context.Context, every time.Duration) error {
	for {
		stats, err := e.RunOnce(ctx)
		var held *lease.ErrHeld
		switch {
		case errors.As(err, &held), errors.Is(err, lease.ErrLost):
			// Somebody else is sweeping. Skipping is right where stopping is
			// not: the other sweep is doing this one's work, and a daemon that
			// exits because an operator ran a sweep by hand is a fast tier that
			// fills up. ErrLost is the same thing found part way through a
			// sweep rather than at the start of one.
			e.log.Warn("another sweep is running, skipping this one", "err", err)
		case err != nil && !errors.Is(err, context.Canceled):
			return err
		}
		e.log.Info("sweep complete", stats.LogArgs()...)

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(every):
		}
	}
}

func (e *Evictor) runRule(ctx context.Context, rule config.EvictionRule, boundary time.Time) (Stats, error) {
	// Every way out of a sweep waits for the delete still running behind it.
	// The lease is held until this returns, and cline pause takes the lease to
	// know no sweep is in progress, so a delete outliving the sweep would be
	// one the operator was told had stopped.
	ctx, stopBeat := e.heartbeat(ctx)
	defer stopBeat()
	var behind removal
	stats, err := e.sweepRule(ctx, rule, boundary, &behind)
	n, werr := behind.wait()
	stats.Evicted += n
	if err == nil {
		err = werr
	}
	if cause := context.Cause(ctx); errors.Is(cause, lease.ErrLost) {
		err = cause
	}
	return stats, err
}

// heartbeat keeps the lease renewed for as long as a sweep runs, whatever the
// sweep is doing, and cancels it if somebody else takes the lease.
//
// keepLease renews between batches, and one batch can take longer than the
// lease outlives a holder: a scan, the archive comparison and every 64MB step
// of evictBehind, each waiting on the delete before it, against a slow archive
// or with large documents. A second evictor, such as cline evictor --once run
// beside the daemon, then took the lease, and takeBackOrphans found the running
// sweep's announcements with no delete in the oplog yet, its very next step,
// and withdrew them. The delete went ahead unannounced, the feeder read it as
// the application's, and the archive's copies were tombstoned.
func (e *Evictor) heartbeat(ctx context.Context) (context.Context, func()) {
	if e.dryRun || e.hold == nil {
		return ctx, func() {}
	}
	beat, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(lease.Renew)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-beat.Done():
				return
			case <-t.C:
				if err := e.hold.Keep(beat); errors.Is(err, lease.ErrLost) {
					e.log.Warn("another sweep took over, stopping this one", "err", err)
					cancel(err)
					return
				}
			}
		}
	}()
	return beat, func() { close(done); cancel(nil) }
}

func (e *Evictor) sweepRule(ctx context.Context, rule config.EvictionRule, boundary time.Time, behind *removal) (Stats, error) {
	var stats Stats
	var after bson.RawValue
	db, coll := splitNS(rule.NS)
	hotColl := e.hot.Database(db).Collection(coll)

	// The same rule the warmer refuses, for the same reason. With no date_field
	// the age comes from the timestamp inside an ObjectId _id, and MongoDB
	// brackets range predicates by type, so against any other _id type the
	// candidate query matches nothing. The evictor then sweeps for ever,
	// reports success every time and tiers nothing at all.
	if rule.UsesObjectIDTime() {
		wrong, err := meta.IDsAreNotObjectIDs(ctx, e.cold, db, coll)
		if err != nil {
			return stats, err
		}
		if wrong {
			e.log.Error("not evicting a namespace this rule cannot address",
				"ns", rule.NS,
				"reason", "the rule takes each document's age from the timestamp inside its _id, and this "+
					"collection's _id values are not ObjectIds",
				"effect", "the range this rule asks for matches no document, so this namespace is never tiered "+
					"and the fast tier grows without bound",
				"action", "set date_field on this rule to the field that carries the document's date")
			return stats, nil
		}
	}
	e.warnAboutUnaged(ctx, rule, hotColl)

	e.log.Info("evicting",
		"ns", rule.NS,
		"older_than", rule.OlderThan.String(),
		"cutoff", boundary.Format(time.RFC3339),
		"selector", selectorName(rule))

	for {
		if err := ctx.Err(); err != nil {
			return stats, err
		}

		// The lease is renewed here rather than only taken at the start of the
		// sweep, for the reason the health check below is taken here: a sweep
		// can run for hours, and one that is not renewed looks abandoned after
		// thirty seconds. A second evictor would then take it and the two would
		// announce the same eviction twice, which is what the lease is for.
		//
		// Losing it ends the sweep rather than the daemon. Somebody else is
		// doing this work now, and the next pass will find out whether they
		// still are.
		if err := e.keepLease(ctx); err != nil {
			return stats, err
		}

		// Health gates every batch, not every sweep. A sweep can run for hours
		// and the cluster's condition changes underneath it.
		//
		// The delete behind this batch is the evictor's own load, not the
		// cluster's condition. Measured with the default write ticket limit:
		// the check found it holding the tickets and paused twice in one sweep
		// of 200,000, five seconds each. So a failing check first lets it
		// finish and looks again.
		settle := func() error {
			n, err := behind.wait()
			stats.Evicted += n
			return err
		}
		if backedOff, err := e.waitForHealth(ctx, settle); err != nil {
			return stats, err
		} else if backedOff {
			stats.Backoffs++
		}

		filter, err := candidateFilter(rule, boundary, after)
		if err != nil {
			return stats, err
		}
		age, err := candidateFilter(rule, boundary, bson.RawValue{})
		if err != nil {
			return stats, err
		}

		cands, err := e.scan(ctx, hotColl, rule.NS, filter)
		if err != nil {
			return stats, err
		}
		if len(cands) == 0 {
			return stats, nil
		}
		stats.Scanned += len(cands)
		after = cands[len(cands)-1].id

		out, err := e.classify(ctx, rule.NS, cands)
		if err != nil {
			return stats, err
		}
		stats.Held += out.held
		stats.Unconfirmed += out.unconfirmed

		if out.unconfirmed > 0 {
			// Not fatal: the feeder may simply not have caught up with these
			// particular documents. They are reconsidered next sweep.
			e.log.Warn("documents not in the archive, leaving them in place",
				"ns", rule.NS, "count", out.unconfirmed)
		}

		// Asked again before every batch, not only when the sweep began. An
		// operator pauses eviction to restore the archive, and a sweep already
		// running went on removing documents it had confirmed against the
		// archive that was about to be replaced. See runPause, which waits for
		// a sweep in progress to reach this check.
		if rec, paused, perr := meta.EvictionPaused(ctx, e.cold); perr != nil || paused {
			if perr != nil {
				e.log.Warn("could not read the eviction hold, stopping this sweep", "err", perr)
			} else {
				e.log.Warn("eviction was paused during this sweep, stopping it",
					"ns", rule.NS, "since", rec.Since, "reason", rec.Reason)
			}
			stats.Paused = true
			return stats, nil
		}
		if !e.dryRun {
			ceiling, ok := e.ceilings[rule.NS]
			if !ok {
				return stats, fmt.Errorf("evict %s: no _id ceiling was raised for this sweep, nothing evicted", rule.NS)
			}
			below, above := underCeiling(ceiling, out.evict)
			if above > 0 {
				e.log.Info("documents above the _id ceiling left for the next sweep",
					"ns", rule.NS, "count", above)
			}
			stats.AboveCeiling += above
			out.evict = below
		}
		if len(out.evict) > 0 {
			removed, err := e.evictBehind(ctx, rule.NS, hotColl, out.evict, age, behind)
			if err != nil {
				return stats, err
			}
			// What was removed, not what was offered: a document changed since it
			// was mirrored is offered and stays, and counting it here reported
			// twenty evicted by a sweep that had removed nothing.
			stats.Evicted += removed
			e.limiter.spend(ctx, len(out.evict))
		}

		if len(cands) < e.cfg.BatchSize {
			return stats, nil
		}
	}
}

// scan reads one batch of candidates in _id order so the sweep is resumable and
// cannot revisit the same documents.
func (e *Evictor) scan(ctx context.Context, coll *mongo.Collection, ns string, filter bson.D) ([]candidate, error) {
	cur, err := coll.Find(ctx, filter,
		options.Find().
			SetSort(bson.D{{Key: "_id", Value: 1}}).
			SetLimit(int64(e.cfg.BatchSize)).
			SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("scan %s: %w", ns, err)
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()

	var cands []candidate
	for cur.Next(ctx) {
		id, err := cur.Current.LookupErr("_id")
		if err != nil {
			return nil, fmt.Errorf("scan %s: document without _id", ns)
		}
		// Copy: cur.Current is reused on the next iteration.
		raw := bson.RawValue{Type: id.Type, Value: append([]byte(nil), id.Value...)}
		cands = append(cands, candidate{id: raw, docID: meta.DocID(ns, raw)})
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("scan %s: %w", ns, err)
	}
	return cands, nil
}

// classify applies the residency hold and the archive confirmation, in two
// round trips for the whole batch.
//
// Only what the hold leaves is confirmed. The confirmation reads each document
// on the archive, which its _id index does not cover, so it is a disk read per
// candidate on the cluster Thermocline is there to relieve. Measured on
// staging, a sweep of a fast tier whose old documents reads had copied up:
// 174,408 candidates, every one held, the archive's disk at its 3,000 reads/s
// limit for the 3 minutes of the sweep and at 1,600 once it ended.
func (e *Evictor) classify(ctx context.Context, ns string, cands []candidate) (outcome, error) {
	docIDs := make([]string, len(cands))
	for i, c := range cands {
		docIDs[i] = c.docID
	}

	held, err := e.residencyHolds(ctx, docIDs)
	if err != nil {
		return outcome{}, err
	}
	var free []candidate
	var ids []bson.RawValue
	for _, c := range cands {
		if !held[c.docID] {
			free = append(free, c)
			ids = append(ids, c.id)
		}
	}
	archived := map[string]bool{}
	if len(free) > 0 {
		if archived, err = e.archived(ctx, ns, free, ids); err != nil {
			return outcome{}, err
		}
	}
	return partition(cands, held, archived), nil
}

// residencyHolds returns the documents whose stay in the fast tier has not
// expired. Age makes a document a candidate; recent use overrides it.
//
// Asked in the archive's frame, because that is the frame the hold was written
// in. A router or warmer promotes a document and stamps the hold from the
// archive's own clock; this process may be on a third machine, and its own
// clock is what would otherwise decide whether that hold has passed. Ahead by
// more than the hold and every hold reads as expired, so a document fetched a
// moment ago is evicted and the next read fetches it again, which is the whole
// thing residency exists to stop. The reading is taken against the archive
// every pass already, for the announcements.
func (e *Evictor) residencyHolds(ctx context.Context, docIDs []string) (map[string]bool, error) {
	cur, err := e.cold.Database(meta.DB).Collection(meta.Residency).Find(ctx, bson.D{
		{Key: "_id", Value: bson.D{{Key: "$in", Value: docIDs}}},
		{Key: "hotUntil", Value: bson.D{{Key: "$gt", Value: e.archiveNow()}}},
	}, options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("read residency: %w", err)
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()

	held := make(map[string]bool)
	for cur.Next(ctx) {
		var rec struct {
			ID string `bson:"_id"`
		}
		if err := cur.Decode(&rec); err != nil {
			return nil, fmt.Errorf("decode residency: %w", err)
		}
		held[rec.ID] = true
	}
	return held, cur.Err()
}

// archived returns the documents the cold tier actually holds, live. This is
// the check that makes eviction safe, so it queries the archive directly rather
// than trusting any bookkeeping.
//
// Live is the word that matters. A tombstoned copy is a record that the
// application deleted this document, not a copy of it: reads filter it out, so
// counting it here would confirm the archive holds something no read will ever
// return.
//
// That state is reachable and costs the document. An application deletes a
// record, which tombstones the archive's copy, and then writes the same _id
// again, which is ordinary for a natural key or a reprocessed record. Until the
// feeder mirrors the second write the fast tier holds the only live copy and
// the archive holds a tombstone. Measured without this filter: one sweep and
// the document was on neither tier, and the router answered GONE for a document
// the application had just written.
func (e *Evictor) archived(ctx context.Context, ns string, cands []candidate, ids []bson.RawValue) (map[string]bool, error) {
	db, coll := splitNS(ns)
	cur, err := e.cold.Database(db).Collection(coll).Find(ctx,
		bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}, meta.NotArchivedDeleted()},
		options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("confirm archive copies for %s: %w", ns, err)
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()

	present := make(map[string]bool, len(cands))
	for cur.Next(ctx) {
		id, err := cur.Current.LookupErr("_id")
		if err != nil {
			continue
		}
		present[meta.DocID(ns, id)] = true
	}
	return present, cur.Err()
}

// evict announces the batch, then removes it.
//
// The order is the contract. The announcement is acknowledged by the cold tier
// before the delete reaches the fast tier, so by the time the feeder observes
// the delete the notice is already there to explain it. Reverse the two and
// every eviction looks like an application delete.
func (e *Evictor) evict(ctx context.Context, ns string, hotColl *mongo.Collection, docs []candidate) (int, error) {
	if e.dryRun {
		e.log.Info("would evict", "ns", ns, "count", len(docs))
		return 0, nil
	}
	var behind removal
	removed, err := e.evictBehind(ctx, ns, hotColl, docs, nil, &behind)
	n, werr := behind.wait()
	removed += n
	if err == nil {
		err = werr
	}
	return removed, err
}

// removal is one step's delete from the fast tier, running while the next
// step is confirmed and announced.
//
// Measured on the staging pair, 200,000 documents in one sweep: 41.4s, of
// which the deletes on the fast tier were 25.6s and the announcements on the
// archive 11.1s, one after the other. They are two replica sets, and nothing
// orders one step's delete against the next step's announcement: the steps are
// disjoint ranges of _id, and the order that matters, announce before delete,
// is per document and kept inside each step.
//
// One step deep, no more. The next step's delete starts only once this one
// has finished, so the feeder sees the deletes in sweep order as before, and
// at most two steps' documents are held at once.
type removal struct {
	done    chan struct{}
	removed int
	err     error
}

func (r *removal) start(f func() (int, error)) {
	r.done = make(chan struct{})
	go func() {
		defer close(r.done)
		r.removed, r.err = f()
	}()
}

// wait returns what the delete behind removed, and nothing when none is
// running.
func (r *removal) wait() (int, error) {
	if r.done == nil {
		return 0, nil
	}
	<-r.done
	n, err := r.removed, r.err
	*r = removal{}
	return n, err
}

// evictBehind confirms and announces each step, then leaves its delete running
// in behind and returns. What it reports removed is what the deletes it waited
// for removed; the caller waits for the last one.
//
// age is the rule's own predicate, asked again of each document as it is
// confirmed. See presentOnFastTier.
func (e *Evictor) evictBehind(ctx context.Context, ns string, hotColl *mongo.Collection, docs []candidate,
	age bson.D, behind *removal) (int, error) {
	chunks, err := e.bySize(ctx, hotColl, docs)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, chunk := range chunks {
		step, endStep := stepContext(ctx)
		present, err := e.prepareChunk(ctx, step, ns, hotColl, chunk, age)
		if err != nil {
			endStep()
			return removed, err
		}
		n, werr := behind.wait()
		removed += n
		if werr != nil {
			endStep()
			// The sweep stops here, so this step's delete is never sent and
			// its announcements would stand for documents still on the fast
			// tier. A standing one turns an application delete within the hour
			// into an eviction, and the archive keeps what the application
			// deleted. Unlike the short delete removeChunk leaves alone, nothing of this
			// step was removed, so taking all of them back is exact.
			if len(present) > 0 {
				if err := e.withdraw(context.WithoutCancel(ctx), present); err != nil {
					e.log.Warn("could not withdraw announcements for documents not evicted",
						"ns", ns, "count", len(present), "err", err)
				}
				endSession(ctx, present)
			}
			return removed, werr
		}
		if len(present) == 0 {
			endStep()
			continue
		}
		behind.start(func() (int, error) {
			defer endStep()
			return e.removeChunk(step, ns, hotColl, present)
		})
	}
	return removed, nil
}

// stepGrace bounds how long a step goes on once the sweep has been told to
// stop. See stepContext.
const stepGrace = 30 * time.Second

// stepContext is the context a step runs on from its announcement to its
// delete: not cancelled when the sweep is, and bounded by stepGrace.
//
// An announcement promises the feeder a delete, and the feeder spends one per
// delete it applies. A SIGTERM cancelled the step wherever it was, so a step
// cut off after announcing never deleted, and its announcements stood for an
// hour with nothing coming to spend them. The next sweep announced the same
// documents again on top. Measured on the staging pair, twelve SIGTERMs one to
// four seconds into a sweep of 200,000: 3,000 such announcements on c38e576,
// 4,000 with the delete running behind. Then one of those documents read
// through the router, which copied it up, and deleted by the application: the
// feeder spent the stale announcement on that delete, the archive kept the
// document live and the router went on answering it.
//
// So a step that has announced finishes, and the sweep stops between steps.
// Everything before the announcement still stops at once, because nothing has
// been promised yet. The bound is for a tier that stops answering: the step
// then fails as it would have without a signal. A systemd stop waits 90
// seconds by default, which this fits inside.
//
// What this cannot cover is a process that dies without being asked to,
// SIGKILL or the OOM killer, where no code runs at all.
func stepContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), stepGrace)
}

// evictChunkBytes bounds how much document data one step of an eviction holds.
// See bySize.
const evictChunkBytes = 64 << 20

// bySize splits a batch into steps of at most evictChunkBytes of document
// data, by asking the fast tier for each candidate's size first.
//
// Eviction compares every candidate whole on both tiers, since 0be762a, and a
// batch is up to batch_size documents: at the default 500 and near the 16MB
// limit that is gigabytes from each tier held at once. The sizes cost one
// indexed query that returns two small fields a document. A candidate the fast
// tier no longer holds is dropped here, as presentOnFastTier would drop it.
func (e *Evictor) bySize(ctx context.Context, hotColl *mongo.Collection, docs []candidate) ([][]candidate, error) {
	if len(docs) == 0 {
		return nil, nil
	}
	ids := make([]bson.RawValue, len(docs))
	for i, d := range docs {
		ids[i] = d.id
	}
	cur, err := hotColl.Find(ctx,
		bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}},
		options.Find().SetProjection(bson.D{
			{Key: "_id", Value: 1},
			{Key: "s", Value: bson.D{{Key: "$bsonSize", Value: "$$ROOT"}}},
		}))
	if err != nil {
		return nil, fmt.Errorf("size the batch before evicting: %w", err)
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	ns := e.nsOf(docs)
	size := make(map[string]int64, len(docs))
	for cur.Next(ctx) {
		id, derr := cur.Current.LookupErr("_id")
		if derr != nil {
			continue
		}
		raw := bson.RawValue{Type: id.Type, Value: append([]byte(nil), id.Value...)}
		var n int64
		if v, lerr := cur.Current.LookupErr("s"); lerr == nil {
			if i, ok := v.AsInt64OK(); ok {
				n = i
			}
		}
		size[meta.DocID(ns, raw)] = n
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("size the batch before evicting: %w", err)
	}
	var chunks [][]candidate
	var step []candidate
	var held int64
	for _, d := range docs {
		n, ok := size[d.docID]
		if !ok {
			continue
		}
		if len(step) > 0 && held+n > evictChunkBytes {
			chunks = append(chunks, step)
			step, held = nil, 0
		}
		step = append(step, d)
		held += n
	}
	if len(step) > 0 {
		chunks = append(chunks, step)
	}
	return chunks, nil
}

// prepareChunk is the first half of one step of evict: confirm and announce.
// It returns the documents announced and still free to remove, for
// removeChunk.
//
// The checks before the announcement run on ctx and the announcement onwards on
// step. See stepContext.
func (e *Evictor) prepareChunk(ctx, step context.Context, ns string, hotColl *mongo.Collection, docs []candidate,
	age bson.D) ([]candidate, error) {

	// Announce only what is actually there, so the announcements and the
	// deletes cover the same documents.
	//
	// Without this the two sets drift: something can remove a candidate between
	// the scan and here, and the delete then reports fewer removals than were
	// announced. The first attempt at handling that took the surplus back from
	// an arbitrary prefix of the batch, because a bulk delete does not say which
	// id it missed. That withdrew announcements belonging to documents it had
	// just evicted, and the feeder tombstoned them: 141 documents lost across
	// two collections on the pilot, by the fix meant to stop exactly that.
	present, err := e.presentOnFastTier(ctx, hotColl, docs, age)
	if err != nil {
		return nil, err
	}
	if len(present) == 0 {
		return nil, nil
	}
	current, err := e.currentInArchive(ctx, ns, present)
	if err != nil {
		return nil, err
	}
	if changed := len(present) - len(current); changed > 0 {
		e.log.Info("not evicting documents changed since they were mirrored",
			"ns", ns, "count", changed,
			"reason", "the archive does not yet hold the version the fast tier does",
			"effect", "they stay on the fast tier until a later sweep finds the archive caught up")
	}
	present = current
	if len(present) == 0 {
		return nil, nil
	}
	if err := e.announce(step, present); err != nil {
		// Some of it may have landed: the announcement is several writes in
		// parallel under the step's deadline, and an archive that stalls past
		// it takes some and not others. The sweep stops here and nothing is
		// deleted, so whatever landed stood for an hour over documents still on
		// the fast tier, and the application's next delete of one of them was
		// read as an eviction: the archive kept it, and the router served it
		// back. Taken back by this step's name, which touches only what this
		// step raised.
		e.withdrawUndeleted(step, ns, present)
		return nil, err
	}
	// And holds asked again, after announcing, for the other half of a
	// handshake with the router. A router about to let mongod answer an insert
	// of an _id both tiers hold writes a hold on that document and then looks
	// for this announcement; this writes the announcement and then looks for
	// the hold. Whichever is second sees the first, so an eviction and that
	// insert cannot both go ahead. Without it the router could read the fast
	// tier's copy, this could delete it, and mongod would then accept the
	// insert and the feeder mirror it over the archived document. See
	// router.archivedIDClashesNow.
	kept, err := e.dropHeldAfterAnnouncing(step, ns, present)
	if err != nil {
		// Announced and then stopped before anything was deleted, the same as
		// an announce that failed above, and taken back the same way.
		e.withdrawUndeleted(step, ns, present)
		endSession(step, present)
		return nil, err
	}
	if len(kept) == 0 {
		// Nothing left to delete, so the step's session is not needed.
		endSession(step, present)
	}
	return kept, nil
}

// stillHeld returns the candidates whose _id the fast tier still holds. Only
// for after a delete of them has finished, when that is exactly the set it did
// not remove. A read that fails returns none, which leaves announcements
// standing rather than taking one back that a delete answers for.
func (e *Evictor) stillHeld(ctx context.Context, ns string, hotColl *mongo.Collection, docs []candidate) []candidate {
	ids := make([]bson.RawValue, len(docs))
	for i, d := range docs {
		ids[i] = d.id
	}
	cur, err := hotColl.Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}},
		options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	have := map[string]bool{}
	for cur.Next(ctx) {
		if v, lerr := cur.Current.LookupErr("_id"); lerr == nil {
			have[meta.DocID(ns, v)] = true
		}
	}
	if cur.Err() != nil {
		return nil
	}
	var left []candidate
	for _, d := range docs {
		if have[d.docID] {
			left = append(left, d)
		}
	}
	return left
}

// withdrawUndeleted takes back the announcements of a step that stops before
// deleting docs, on a context of its own: the step's may be what ran out.
func (e *Evictor) withdrawUndeleted(step context.Context, ns string, docs []candidate) {
	wctx, cancel := context.WithTimeout(context.WithoutCancel(step), stepGrace)
	defer cancel()
	if werr := e.withdraw(wctx, docs); werr != nil {
		e.log.Warn("could not withdraw announcements for documents not evicted",
			"ns", ns, "count", len(docs), "err", werr,
			"effect", "an application delete of one of these within the hour may be read as an eviction")
	}
}

// removeChunk is the second half: delete what prepareChunk announced, and end
// the holds it was chosen under.
func (e *Evictor) removeChunk(ctx context.Context, ns string, hotColl *mongo.Collection, present []candidate) (int, error) {

	ids := make([]bson.RawValue, len(present))
	docIDs := make([]string, len(present))
	for i, d := range present {
		ids[i] = d.id
		docIDs[i] = d.docID
	}
	// Each delete insists on the exact document the archive was compared
	// against, so one changed in the moment since then is left alone rather
	// than removed with only its older version archived. $literal because the
	// document is the application's and a string in it starting with $ would
	// otherwise be read as a field path.
	//
	// Under the simple collation, whatever the collection's default. $eq in
	// $expr compares strings by the collection's collation, so in one created
	// with {locale: "en", strength: 2} a document the application had changed
	// from "bob" to "Bob" still equalled the "bob" that was archived, and the
	// newer version was deleted with only the older one kept. Measured on a
	// plain mongod: that filter deletes the changed document under the
	// collection's collation and leaves it under the simple one.
	models := make([]mongo.WriteModel, len(present))
	for i, d := range present {
		filter := bson.D{
			{Key: "_id", Value: d.id},
			{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$$ROOT", bson.D{{Key: "$literal", Value: d.doc}}}}}},
		}
		models[i] = mongo.NewDeleteOneModel().SetFilter(filter).SetCollation(simpleCollation)
	}
	if e.beforeDelete != nil {
		e.beforeDelete()
	}
	var res *mongo.BulkWriteResult
	var err error
	// What the delete left, asked inside its transaction when there is one.
	// See the comment where it is used.
	var left []candidate
	// In a transaction of the step's own session, so the delete events carry
	// it and the feeder can tell them from an application's delete of the
	// same document. See meta.EvictionNotice.Accepts.
	//
	// Never without one. announce opens it for every chunk that reaches
	// here, and a delete outside it would spend no notice: the feeder reads
	// it as the application's delete and tombstones the archive's copy, the
	// only one left. Refused instead, and the step's announcements taken back,
	// since nothing of it was removed.
	sess := present[0].session
	if sess == nil {
		e.withdrawUndeleted(ctx, ns, present)
		return 0, fmt.Errorf("delete from fast tier %s: the step has no session to delete in, nothing evicted", ns)
	}
	defer endSession(ctx, present)
	held := func(sc context.Context, docs []candidate) []candidate {
		return e.stillHeld(sc, ns, hotColl, docs)
	}
	res, left, err = deleteInSession(ctx, sess, hotColl, models, present, held)
	if err != nil {
		return 0, fmt.Errorf("delete from fast tier %s: %w", ns, err)
	}
	if e.afterDelete != nil {
		e.afterDelete()
	}
	e.log.Debug("evicted", "ns", ns, "deleted", res.DeletedCount)
	if int(res.DeletedCount) < len(present) {
		// Still possible, in the moment between the check above and this
		// delete: a document the application changed, which the delete left
		// alone, or one something else removed first.
		//
		// The changed one keeps its announcement and no delete of ours is
		// coming for it, so the application's next delete of it within the
		// hour was read as an eviction and the archive kept the older version
		// live. That used to be left standing because nothing here could say
		// which document it was, and taking back the wrong announcement loses a
		// document from both tiers. Both have an answer now. The delete has
		// finished, so what the fast tier still holds is exactly what it did
		// not take; and the withdrawal carries this step's name, so it takes
		// back only this step's announcement and never another eviction's.
		//
		// One something else removed stays announced, and that used to be the
		// cost the moment between the check and the delete had: its delete was
		// read as this eviction, the archive kept the document, and the next
		// write copied it back up, a deleted document alive again. Measured
		// with test/tierstress: "announced=41 deleted=40" at the second the
		// application deleted the 41st. The notice now names this step's
		// session, which the delete above is made in, so a delete outside it
		// does not spend it. See meta.EvictionNotice.Accepts.
		//
		// Asked inside the delete's transaction, which sees its own deletes
		// and nothing committed after it began. Asked after the commit, a
		// copy-up that put one of the deleted documents back in between was
		// counted as a document the delete left, and that document's
		// announcement was taken back although the delete it answers for had
		// landed. The feeder then read the eviction as the application's
		// delete and tombstoned the archive's copy, and the copy-up's insert
		// was repaired with a delete that reached a change stream consumer as
		// an order cancelled that nobody cancelled. Measured on the Docker test
		// box on 2026-12-01: "announced=200 deleted=199 changed_since=2", the
		// feeder's "deletes not announced by the evictor count=1" 20ms later,
		// and the consumer's phantom 200ms after that.
		if len(left) > 0 {
			if werr := e.withdraw(ctx, left); werr != nil {
				e.log.Warn("could not withdraw announcements for documents not evicted",
					"ns", ns, "count", len(left), "err", werr,
					"effect", "an application delete of one of these within the hour may be read as an eviction")
			}
		}
		e.log.Info("fewer documents to evict than were there a moment ago",
			"ns", ns, "announced", len(present), "deleted", res.DeletedCount, "changed_since", len(left),
			"note", "a document changed since it was compared stays on the fast tier and its announcement is taken back")
	}

	// The hold is over once the document has left the fast tier, and the record
	// is ended rather than deleted. That is the whole difference between a
	// change stream that is right and one that is not.
	//
	// Deleting it took away the evidence that this document's copy-up inserts
	// were promotions. A consumer reading its stream later still has those
	// inserts ahead of it, and the router decides what to hide when it hands
	// them over: with the record gone, or recreated by a later copy-up whose
	// promotedAt is newer than the insert being read, the copy-up arrives as an
	// application insert. Measured with the fuzzer, seed 90801: four of them in
	// one round, every promotedAt one to two seconds after the event it was
	// judging.
	//
	// Ending it releases the hold exactly as deleting did -- residencyHolds
	// wants hotUntil in the future, and this puts it in the past -- and the row
	// then goes on its own expiry, which outlives the hold by NoticeTTL. The
	// same thing the feeder's dropResidency does for a document the application
	// deleted, and the third and last instance of one pattern: the evidence a
	// change stream reader needs was being destroyed the moment nothing else
	// needed it.
	//
	// "In the past" is decided by whoever reads it, so the instant comes from
	// the archive rather than from here. See meta.HoldIsOver.
	//
	// What is left is a bound rather than a guarantee: a consumer more than a
	// TTL pass behind reads the insert with no record to recognise it by. That
	// is the bound the row already had once the application deleted a document,
	// and it is a minute where it used to be nothing at all.
	//
	// Only the holds that have lapsed, because those are the ones this batch
	// was chosen under. The holds were checked when the batch was scanned, and
	// a router can copy one of these documents up, or refresh a lapsed hold,
	// between that check and here. Its hold is then running, and it is not this
	// eviction's to end: ending it says the document left the fast tier before
	// the router's copy-up put it back, so the copy-up's own insert reads as the
	// application writing that _id again.
	//
	// Measured on 2026-09-25 with two applications behind two routers: a hold
	// placed at 27.754, this delete at 27.794 and this update at 27.822, the
	// other router's copy-up at 27.833, and both applications' change streams
	// shown two seeded orders as orders just placed.
	//
	// A running hold left open is what the router's copy-up needed. The
	// document has gone and will be copied up again, which costs a read, and
	// its insert falls inside the promotion that record describes.
	//
	// Judged on the archive's clock, which is the one hotUntil was written in.
	//
	// Failing here is untidy rather than dangerous, so it only warns.
	if _, err := e.cold.Database(meta.DB).Collection(meta.Residency).UpdateMany(ctx,
		bson.D{
			{Key: "_id", Value: bson.D{{Key: "$in", Value: docIDs}}},
			{Key: "$or", Value: bson.A{
				bson.D{{Key: "hotUntil", Value: bson.D{{Key: "$exists", Value: false}}}},
				bson.D{{Key: "$expr", Value: bson.D{{Key: "$lte", Value: bson.A{"$hotUntil", "$$NOW"}}}}},
			}},
		},
		meta.HoldIsOver(time.Now().UTC())); err != nil {
		e.log.Warn("could not end the residency records of evicted documents", "ns", ns, "err", err)
	}
	return int(res.DeletedCount), nil
}

// presentOnFastTier narrows a batch to the documents the fast tier still holds.
//
// One indexed lookup by _id, so that what is announced and what is deleted are
// the same set. See evict for what happens when they are not.
//
// And only those still old enough. The scan read the age, kept the _id, and
// nothing after it asked again: everything from here on works by _id and by
// the document's bytes. A document whose date the application moved to now
// between the scan and this read was read in its new version, matched its
// mirrored copy byte for byte, and was removed, dated inside the range the
// claim says the fast tier holds in full. Reads bounded in that range then
// answered without it. age is the scan's predicate without its paging, and the
// delete compares against what this read returned, so a document that moves
// after this is left alone by the delete.
func (e *Evictor) presentOnFastTier(ctx context.Context, hotColl *mongo.Collection, docs []candidate,
	age bson.D) ([]candidate, error) {
	ids := make([]bson.RawValue, len(docs))
	for i, d := range docs {
		ids[i] = d.id
	}
	// Whole documents, not only the _id: what the fast tier holds is what the
	// archive's copy has to equal. See currentInArchive.
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
	if len(age) > 0 {
		filter = bson.D{{Key: "$and", Value: bson.A{filter, age}}}
	}
	cur, err := hotColl.Find(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("check the fast tier before evicting: %w", err)
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()

	here := make(map[string]bson.Raw, len(docs))
	for cur.Next(ctx) {
		id, derr := cur.Current.LookupErr("_id")
		if derr != nil {
			continue
		}
		raw := bson.RawValue{Type: id.Type, Value: append([]byte(nil), id.Value...)}
		here[meta.DocID(e.nsOf(docs), raw)] = bson.Raw(append([]byte(nil), cur.Current...))
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("check the fast tier before evicting: %w", err)
	}

	out := docs[:0:0]
	for _, d := range docs {
		if doc, ok := here[d.docID]; ok {
			d.doc = doc
			out = append(out, d)
		}
	}
	return out, nil
}

// currentInArchive narrows a batch to the documents whose archived copy is the
// one the fast tier holds now, byte for byte.
//
// Confirming the archive holds a document by _id was not enough. A document
// updated a moment ago has an older version in the archive until the feeder
// mirrors the update, and evicting it then removed the only copy of the new
// version: the feeder's lookup for the update event came back empty, it
// skipped the event on the grounds that a delete was coming, and the delete
// that came was the announced eviction. Measured on 2026-09-25 with the feeder
// held back: twenty old documents each updated once through the router, one
// sweep, and afterwards the router answered the old value for all twenty.
// Twenty acknowledged writes, lost.
//
// Byte for byte because the archive's copy is the fast tier's document
// replaced verbatim, so equal bytes are the same version, and anything else is
// a version this eviction cannot prove the archive has. Those stay, and a
// later sweep takes them once mirroring has caught up.
func (e *Evictor) currentInArchive(ctx context.Context, ns string, docs []candidate) ([]candidate, error) {
	db, coll := splitNS(ns)
	ids := make([]bson.RawValue, len(docs))
	for i, d := range docs {
		ids[i] = d.id
	}
	cur, err := e.cold.Database(db).Collection(coll).Find(ctx,
		bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}, meta.NotArchivedDeleted()})
	if err != nil {
		return nil, fmt.Errorf("read the archive's copies before evicting: %w", err)
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	archived := make(map[string]bson.Raw, len(docs))
	for cur.Next(ctx) {
		id, derr := cur.Current.LookupErr("_id")
		if derr != nil {
			continue
		}
		raw := bson.RawValue{Type: id.Type, Value: append([]byte(nil), id.Value...)}
		archived[meta.DocID(ns, raw)] = bson.Raw(append([]byte(nil), cur.Current...))
	}
	if err := cur.Err(); err != nil {
		return nil, fmt.Errorf("read the archive's copies before evicting: %w", err)
	}
	out := docs[:0:0]
	for _, d := range docs {
		if a, ok := archived[d.docID]; ok && bytes.Equal(a, d.doc) {
			out = append(out, d)
		}
	}
	return out, nil
}

// nsOf reads the namespace back off a batch, which every candidate carries
// inside its docID.
func (e *Evictor) nsOf(docs []candidate) string {
	if len(docs) == 0 {
		return ""
	}
	ns, _, _ := strings.Cut(docs[0].docID, "|")
	return ns
}

// announce names the step on every candidate before announcing them, so the
// step can take back what it raised whatever happens to the write.
//
// And opens the session the step's delete is made in, named on each notice,
// so the feeder spends them only on that delete. See meta.EvictionNotice.Accepts.
func (e *Evictor) announce(ctx context.Context, docs []candidate) error {
	by := e.stepPrefix() + bson.NewObjectID().Hex()
	sess, err := e.hot.StartSession()
	if err != nil {
		return fmt.Errorf("start the step's session: %w", err)
	}
	session := meta.SessionHex(sess.ID())
	// And its uid, which a client cannot choose as it can the id: without it
	// an application's delete under the same id in the announcement window
	// spent the notice. "" when mongod would not say, and the notice is then
	// matched by id. See meta.EvictionNotice.Accepts.
	uid := meta.SessionUID(ctx, e.hot, sess)
	docIDs := make([]string, len(docs))
	for i := range docs {
		docs[i].announcedAs = by
		docs[i].session = sess
		docIDs[i] = docs[i].docID
	}
	if err := meta.AnnounceEvictionIn(ctx, e.cold, docIDs, by, session, uid); err != nil {
		endSession(ctx, docs)
		return err
	}
	return nil
}

// deleteInSession runs a step's deletes in transactions of its session,
// halving any the fast tier's cache cannot hold, as the feeder does with a
// flush. A chunk of large documents refused whole on every sweep would
// otherwise stop eviction there; every half is still in the step's session,
// so its deletes still spend the step's announcements.
func deleteInSession(ctx context.Context, sess *mongo.Session, coll *mongo.Collection, models []mongo.WriteModel,
	docs []candidate, held func(context.Context, []candidate) []candidate) (*mongo.BulkWriteResult, []candidate, error) {
	var res *mongo.BulkWriteResult
	var left []candidate
	_, err := sess.WithTransaction(ctx, func(sc context.Context) (any, error) {
		r, berr := coll.BulkWrite(sc, models, options.BulkWrite().SetOrdered(false))
		res, left = r, nil
		if berr == nil && r != nil && int(r.DeletedCount) < len(models) {
			left = held(sc, docs)
		}
		return nil, berr
	})
	if err == nil || len(models) < 2 || !strings.Contains(err.Error(), "TransactionTooLargeForCache") {
		return res, left, err
	}
	half := len(models) / 2
	a, la, err := deleteInSession(ctx, sess, coll, models[:half], docs[:half], held)
	if err != nil {
		return nil, nil, err
	}
	b, lb, err := deleteInSession(ctx, sess, coll, models[half:], docs[half:], held)
	if err != nil {
		return nil, nil, err
	}
	return &mongo.BulkWriteResult{DeletedCount: a.DeletedCount + b.DeletedCount}, append(la, lb...), nil
}

// endSession ends the step's session, which every candidate of it shares.
func endSession(ctx context.Context, docs []candidate) {
	if len(docs) > 0 && docs[0].session != nil {
		docs[0].session.EndSession(context.WithoutCancel(ctx))
	}
}

// stepPrefix starts the name of every step this evictor announces under. The
// lease allows one evictor per feeder id, so a name with this prefix that is
// still pending when this process starts was announced by one that has died.
func (e *Evictor) stepPrefix() string {
	return "evict:" + e.cfg.FeederID + ":"
}

// endAbandonedSteps ends, on the fast tier, the sessions a predecessor's
// steps announced their deletes in.
//
// A step deletes in a transaction of its own session, and a process killed
// inside one leaves it open: mongod ends it only at
// transactionLifetimeLimitSeconds, sixty by default, and checks for that
// periodically. Until then the documents it was deleting stay write-locked,
// and the application's own update of one waits. Measured on the box: an
// update of a document a killed client was deleting in a transaction
// returned after 76.6 seconds. Ended here, the delete is gone at once, and
// the oplog that takeBackOrphans then reads is the whole answer: an open
// transaction wrote nothing there yet and now never will.
//
// Best effort. A session this process cannot end is left to mongod's limit,
// which is what happened before.
func (e *Evictor) endAbandonedSteps(ctx context.Context, recs []meta.EvictionNotice) {
	seen := map[string]bool{}
	var lsids bson.A
	for _, r := range recs {
		for _, h := range r.Sessions {
			if h == "" || seen[h] {
				continue
			}
			seen[h] = true
			data, err := hex.DecodeString(h)
			if err != nil || len(data) != 16 {
				continue
			}
			lsids = append(lsids, bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: data}}})
		}
	}
	if len(lsids) == 0 {
		return
	}
	if err := e.hot.Database("admin").RunCommand(ctx, bson.D{{Key: "killSessions", Value: lsids}}).Err(); err != nil {
		e.log.Warn("could not end the sessions a previous evictor's steps were deleting in",
			"sessions", len(lsids), "err", err,
			"effect", "a delete it left open holds its documents until mongod's transactionLifetimeLimitSeconds")
		return
	}
	e.log.Info("ended the sessions a previous evictor's steps were deleting in", "sessions", len(lsids))
}

// takeBackOrphans withdraws announcements a predecessor made and never
// deleted, as this evictor starts.
//
// A step announces and then deletes, and an evictor stopped with SIGTERM
// finishes the step first. SIGKILL, the OOM killer and a lost host run no code,
// and left up to two steps announced: a thousand notices at the default batch
// size, each standing for the hour a notice lives over a document still on the
// fast tier. The application's next delete of one of them was read as an
// eviction, and the archive kept a document the application deleted. Written
// down as a limitation until the step names made it possible to tell which.
//
// Still on the fast tier is not the test, because a document evicted and then
// copied back up before this ran is there too, and its eviction's delete is the
// one the announcement answers: taking it back would turn that delete into a
// tombstone over a document gone from the fast tier. The oplog is the test. A
// document with no delete in it since the step that announced it was not
// evicted by that step, and nothing will spend the announcement. When the oplog
// no longer reaches back to the step, nothing is taken back: that is the old
// behaviour, and the notice expires within the hour.
func (e *Evictor) takeBackOrphans(ctx context.Context) {
	prefix := e.stepPrefix()
	recs, err := meta.PendingAnnouncedBy(ctx, e.cold, prefix)
	if err != nil {
		e.log.Warn("could not look for announcements a previous evictor left", "err", err)
		return
	}
	if len(recs) == 0 {
		return
	}
	e.endAbandonedSteps(ctx, recs)
	type mine struct {
		docID string
		id    bson.RawValue
		names []string
		since time.Time
	}
	byNS := map[string][]mine{}
	for _, r := range recs {
		ns, id, ok := meta.ParseDocID(r.ID)
		if !ok {
			continue
		}
		// The notice's at is the archive's own clock, set when it was last
		// announced. The step's ObjectID is the predecessor's host clock, which
		// may run minutes ahead; the earlier of the two starts the window. See
		// deletedSince.
		m := mine{docID: r.ID, id: id, since: r.At}
		for _, b := range r.By {
			if !strings.HasPrefix(b, prefix) {
				continue
			}
			oid, err := bson.ObjectIDFromHex(strings.TrimPrefix(b, prefix))
			if err != nil {
				continue
			}
			m.names = append(m.names, b)
			if at := oid.Timestamp(); m.since.IsZero() || at.Before(m.since) {
				m.since = at
			}
		}
		if len(m.names) > 0 {
			byNS[ns] = append(byNS[ns], m)
		}
	}
	taken := 0
	for ns, docs := range byNS {
		since := docs[0].since
		ids := make(bson.A, 0, len(docs))
		for _, d := range docs {
			ids = append(ids, d.id)
			if d.since.Before(since) {
				since = d.since
			}
		}
		deleted, reaches, err := e.deletedSince(ctx, ns, ids, since)
		if err != nil || !reaches {
			e.log.Warn("left announcements a previous evictor made standing",
				"ns", ns, "documents", len(docs), "err", err, "oplog_reaches", reaches,
				"effect", "for the hour a notice lives, an application delete of one of these "+
					"documents may be read as an eviction")
			continue
		}
		for _, d := range docs {
			if deleted[meta.DocID(ns, d.id)] {
				continue
			}
			for _, name := range d.names {
				if werr := meta.WithdrawEviction(ctx, e.cold, []string{d.docID}, name); werr != nil {
					e.log.Warn("could not withdraw an announcement a previous evictor left",
						"ns", ns, "err", werr)
					continue
				}
				taken++
			}
		}
	}
	if taken > 0 {
		e.log.Warn("took back announcements a previous evictor made and never deleted",
			"count", taken,
			"meaning", "the evictor before this one stopped without finishing its steps, "+
				"which SIGKILL, the OOM killer or a lost host does")
	}
}

// archiveFromFastTier is how far apart the archive's and the fast tier's
// clocks read, as an absolute value, give or take the round trips. An hour
// when either cannot be read: the window is only widened by it, and a wider
// window costs a longer oplog scan, where a narrower one loses a document.
func (e *Evictor) archiveFromFastTier(ctx context.Context) time.Duration {
	clock := func(c *mongo.Client) (time.Time, bool) {
		var h struct {
			LocalTime time.Time `bson:"localTime"`
		}
		if c == nil || c.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&h) != nil ||
			h.LocalTime.IsZero() {
			return time.Time{}, false
		}
		return h.LocalTime, true
	}
	hot, hok := clock(e.hot)
	cold, cok := clock(e.cold)
	if !hok || !cok {
		return time.Hour
	}
	d := cold.Sub(hot)
	if d < 0 {
		d = -d
	}
	return d
}

// deletedSince reports which of ids the fast tier's oplog shows deleted from ns
// since a moment, and whether the oplog reaches back that far at all. A delete
// may be its own entry or one operation of an applyOps, which is how 8.0 logs
// a batch of them.
func (e *Evictor) deletedSince(ctx context.Context, ns string, ids bson.A, since time.Time) (map[string]bool, bool, error) {
	oplog := e.hot.Database("local").Collection("oplog.rs")
	var first struct {
		Wall time.Time `bson:"wall"`
	}
	if err := oplog.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{Key: "$natural", Value: 1}})).Decode(&first); err != nil {
		return nil, false, err
	}
	// since is the earlier of the archive's clock, on the notice, and the
	// predecessor's, on its step, so neither one running late moves it past the
	// delete. The oplog's wall is the fast tier primary's clock, so the margin
	// is a minute and how far the archive's clock is from the fast tier's,
	// measured here on both servers. It used to add this process's skew against
	// the archive, which is a third clock: a predecessor on a host three minutes
	// ahead stamped a step after its own delete, the window began after it, the
	// delete was not found, and the notice was withdrawn before the feeder spent
	// it, which then tombstoned the archive's copy of an evicted document.
	margin := time.Minute + e.archiveFromFastTier(ctx)
	from := since.Add(-margin)
	if first.Wall.After(from) {
		return nil, false, nil
	}
	ts := bson.Timestamp{T: uint32(from.Unix())}
	cur, err := oplog.Find(ctx, bson.D{
		{Key: "ts", Value: bson.D{{Key: "$gte", Value: ts}}},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "op", Value: "d"}, {Key: "ns", Value: ns}, {Key: "o._id", Value: bson.D{{Key: "$in", Value: ids}}}},
			bson.D{{Key: "op", Value: "c"}, {Key: "o.applyOps", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
				{Key: "op", Value: "d"}, {Key: "ns", Value: ns}, {Key: "o._id", Value: bson.D{{Key: "$in", Value: ids}}},
			}}}}},
		}},
	})
	if err != nil {
		return nil, true, err
	}
	defer func() { _ = cur.Close(context.WithoutCancel(ctx)) }()
	deleted := map[string]bool{}
	note := func(op bson.Raw) {
		if v, err := op.LookupErr("o", "_id"); err == nil {
			deleted[meta.DocID(ns, v)] = true
		}
	}
	for cur.Next(ctx) {
		if opType, _ := cur.Current.Lookup("op").StringValueOK(); opType == "d" {
			note(cur.Current)
			continue
		}
		arr, ok := cur.Current.Lookup("o", "applyOps").ArrayOK()
		if !ok {
			continue
		}
		vals, _ := arr.Values()
		for _, v := range vals {
			if doc, ok := v.DocumentOK(); ok {
				if t, _ := doc.Lookup("op").StringValueOK(); t == "d" {
					if n, _ := doc.Lookup("ns").StringValueOK(); n == ns {
						note(doc)
					}
				}
			}
		}
	}
	return deleted, true, cur.Err()
}

// withdraw takes back the announcements docs were evicted under, one write per
// step that announced them.
func (e *Evictor) withdraw(ctx context.Context, docs []candidate) error {
	bySteps := map[string][]string{}
	for _, d := range docs {
		bySteps[d.announcedAs] = append(bySteps[d.announcedAs], d.docID)
	}
	for by, docIDs := range bySteps {
		if by == "" {
			continue
		}
		if err := meta.WithdrawEviction(ctx, e.cold, docIDs, by); err != nil {
			return err
		}
	}
	return nil
}

// ErrUnhealthy is returned when the cluster did not become fit for eviction
// within the allowed wait.
var ErrUnhealthy = errors.New("cluster not healthy enough to evict")

// waitForHealth blocks until every signal is inside its limit. It reports
// whether it had to wait at all.
//
// A dry run never blocks. It changes nothing, so refusing to report what would
// happen because the oplog is short would make the flag useless exactly when an
// operator is trying to understand the system.
//
// settle, when there is one, runs once, the first time the check fails, and
// the check is taken again before anything counts as waiting. It is for load
// this process put on the cluster itself.
func (e *Evictor) waitForHealth(ctx context.Context, settle func() error) (bool, error) {
	const pollEvery = 5 * time.Second
	const remindEvery = time.Minute

	if e.dryRun {
		reading := e.check.Sample(ctx)
		if verdict := health.Evaluate(reading, e.cfg.Backoff, e.cfg.MaxFeederLag.D()); !verdict.OK {
			e.log.Warn("eviction would be paused right now, continuing anyway because this is a dry run",
				"reason", verdict.Reason, "unavailable", reading.Missing)
		}
		return false, nil
	}

	var (
		waited     bool
		start      = time.Now()
		lastNotice time.Time
	)
	for {
		// The sweep is still this process's while it waits, so the claim on it
		// is kept up. A pause for mirroring lag lasts as long as mirroring
		// takes to catch up, which is far longer than the lease outlives a
		// holder, and a second evictor picking the work up while this one sits
		// here waiting for the same cluster would help nobody.
		if err := e.keepLease(ctx); err != nil {
			return waited, err
		}

		reading := e.check.Sample(ctx)
		verdict := health.Evaluate(reading, e.cfg.Backoff, e.cfg.MaxFeederLag.D())
		if !verdict.OK && settle != nil {
			err := settle()
			settle = nil
			if err != nil {
				return waited, err
			}
			continue
		}
		if verdict.OK {
			if waited {
				e.log.Info("resuming eviction", "paused_for", time.Since(start).Round(time.Second))
			}
			return waited, nil
		}

		// Repeat the reason periodically. A pause that logs once and then goes
		// quiet is indistinguishable from a hang, which is how an operator ends
		// up killing a daemon that was doing exactly the right thing.
		if !waited || time.Since(lastNotice) >= remindEvery {
			e.log.Warn("eviction paused",
				"reason", verdict.Reason,
				"waiting_for", time.Since(start).Round(time.Second),
				"unavailable", reading.Missing)
			lastNotice = time.Now()
		}
		waited = true

		if e.maxHealthWait > 0 && time.Since(start) >= e.maxHealthWait {
			return waited, fmt.Errorf("%w after %s: %s",
				ErrUnhealthy, time.Since(start).Round(time.Second), verdict.Reason)
		}

		select {
		case <-ctx.Done():
			return waited, ctx.Err()
		case <-time.After(pollEvery):
		}
	}
}

func splitNS(ns string) (db, coll string) {
	db, coll, _ = strings.Cut(ns, ".")
	return db, coll
}

func selectorName(rule config.EvictionRule) string {
	if rule.UsesObjectIDTime() {
		return "_id timestamp"
	}
	return rule.DateField
}

// warnAboutUnaged says so when the fast tier holds documents this rule can
// never remove.
//
// The whole-namespace version of this is refused above: a rule with no
// date_field against non-ObjectId _ids matches nothing at all. The partial
// version is quieter and reads as success. MongoDB brackets a range predicate
// by type, so a cutoff on a date selects only documents whose field holds a
// date, and one whose field is missing, null or a string is invisible to every
// sweep. Measured on a fast tier of three documents, one properly dated and two
// not: "sweep complete, scanned 1, evicted 1", and the two that cannot be aged
// stayed where they were with nothing mentioning them.
//
// That is a fast tier that grows without bound while every sweep reports
// success, which is the same failure the check above exists to prevent, one
// field along.
//
// Counted once per rule per process rather than per sweep. The predicate cannot
// use an index, so it is a scan, and a scan on the fast tier every few seconds
// would cost more than the warning is worth. Once at startup matches the check
// above it, and a number that changes is a restart away from being seen.
func (e *Evictor) warnAboutUnaged(ctx context.Context, rule config.EvictionRule, hotColl *mongo.Collection) {
	if rule.UsesObjectIDTime() {
		return
	}
	e.unagedMu.Lock()
	if e.unagedSeen == nil {
		e.unagedSeen = map[string]bool{}
	}
	seen := e.unagedSeen[rule.NS]
	e.unagedSeen[rule.NS] = true
	e.unagedMu.Unlock()
	if seen {
		return
	}

	// Through an index leading with the field when there is one, as a list of
	// every type but a date: $type is answered from index bounds, so the count
	// reads the keys it counts and nothing else, where the $not form below
	// reads every document. Measured on staging: the two counts here read 27
	// million documents of a 13.3 million document fast tier at every start,
	// on the tier the router was serving from. A missing field is indexed as
	// null, so its branch reads only those keys too.
	never, idx := indexprobe.NeverArray(ctx, hotColl, rule.DateField)
	unaged := bson.D{{Key: rule.DateField, Value: bson.D{
		{Key: "$not", Value: bson.D{{Key: "$type", Value: "date"}}},
	}}}
	count := options.Count()
	if idx != nil {
		unaged = bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: rule.DateField, Value: bson.D{{Key: "$exists", Value: false}}}},
			bson.D{{Key: rule.DateField, Value: bson.D{{Key: "$type", Value: notDate}}}},
		}}}
		count.SetHint(idx)
	}
	n, err := hotColl.CountDocuments(ctx, unaged, count)
	if err == nil && n > 0 {
		e.log.Warn("the fast tier holds documents this rule can never remove",
			"ns", rule.NS, "not_dated_by_"+rule.DateField, n,
			"reason", "a cutoff on a date selects only documents whose field holds a date, because "+
				"MongoDB brackets a range predicate by type; one whose "+rule.DateField+" is missing, "+
				"null or a string is invisible to every sweep",
			"effect", "these stay on the fast tier however old they are, so it grows by that much and "+
				"every sweep goes on reporting success",
			"action", "give them a date in "+rule.DateField+", or remove them by hand once the archive "+
				"is confirmed to hold them")
	}

	// And the ones bracketing lets through, which are excluded on purpose. See
	// candidateFilter: a document whose age field is an array is older than the
	// cutoff and newer than it at once, because a range predicate on an array
	// matches when any element does. Removing one leaves a short answer inside
	// the range the claim promises.
	//
	// Reported separately from the count above, because the reason and the
	// action are different: those cannot be selected at all, and these could be
	// and must not be.
	//
	// An index on the field that is not multikey proves there is none, with
	// no count at all.
	if never {
		return
	}
	na, aerr := hotColl.CountDocuments(ctx, bson.D{{Key: rule.DateField, Value: bson.D{
		{Key: "$type", Value: "array"},
	}}})
	if aerr != nil || na == 0 {
		return
	}
	e.log.Warn("the fast tier holds documents this rule will not remove, because their age is an array",
		"ns", rule.NS, "array_"+rule.DateField, na,
		"reason", "a range predicate on an array matches when any element matches, so a document "+
			"holding [old, new] in "+rule.DateField+" is older than the cutoff and newer than it "+
			"at the same time",
		"effect", "removing one would leave a read bounded inside the completeness claim short by "+
			"that document, with no error on it, so these stay where they are and the fast tier "+
			"grows by that much",
		"action", "give each document one date in "+rule.DateField+", or age this namespace by a "+
			"field that holds one")
}

// notDate is every BSON type but a date and an array, for warnAboutUnaged's
// count through an index: an array is counted on its own, and a missing field
// is asked for beside it, since $type null does not match one.
var notDate = bson.A{
	"double", "string", "object", "binData", "undefined", "objectId", "bool",
	"null", "regex", "dbPointer", "javascript", "symbol", "int", "timestamp",
	"long", "decimal", "minKey", "maxKey",
}

// settleClaim waits long enough for every reader holding the previous claim to
// have re-read it. See watermark.ClaimCacheTTL.
//
// The margin is a second, because the two clocks involved are different
// machines' and the TTL is measured from when a reader fetched rather than from
// when this wrote.
func (e *Evictor) settleClaim(ctx context.Context) error {
	if e.dryRun {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(watermark.ClaimCacheTTL + time.Second):
		return nil
	}
}

// narrowClaims raises every rule's completeness watermark to the boundary this
// sweep will evict against, and then waits for readers to have seen it.
//
// Before removing anything, and in that order. A claim says the fast tier holds
// everything newer than an instant; the documents about to be removed are older
// than that instant, so the claim has to stop covering them first. Doing it this
// way round also means an interrupted sweep leaves a claim that understates what
// is there and never one that overstates it, which is the direction that cannot
// produce a wrong answer.
//
// The wait afterwards is the other half, and the reason it is here rather than
// inside each rule. A router caches the claim, so for ClaimCacheTTL after the
// raise its copy is the older and wider one, and removing in that window means
// it answers from a fast tier that no longer holds what it believes. Waiting
// once for the whole sweep serves every rule, because by the time the first
// removal happens every claim has already been narrowed.
func (e *Evictor) narrowClaims(ctx context.Context, boundaries map[string]time.Time) error {
	if e.dryRun {
		return nil
	}
	raisedAny := false
	for _, rule := range e.cfg.Rules {
		boundary, ok := boundaries[rule.NS]
		if !ok {
			continue
		}
		raised, err := e.marks.RaiseTo(ctx, rule.NS, boundary, rule.DateField)
		if err != nil {
			return err
		}
		if raised {
			raisedAny = true
			e.log.Info("completeness watermark raised to the eviction boundary",
				"ns", rule.NS, "complete_from", boundary.Format(time.RFC3339))
		}
	}
	// The _id ceiling, in the same pass and under the same wait: raising it
	// narrows what a router may skip, as raising the watermark narrows what
	// it may answer from. See watermark.IDCeiling.
	ceilings, raisedCeiling, err := e.raiseIDCeilings(ctx)
	if err != nil {
		return err
	}
	e.ceilings = ceilings
	if !raisedAny && !raisedCeiling {
		return nil
	}
	return e.settleClaim(ctx)
}

// raiseIDCeilings raises every rule's _id ceiling to the largest _id either
// tier holds, and returns the ceilings as stored, which this sweep removes
// nothing above.
//
// Both tiers. The archive's, for the _ids it was adopted with. The fast
// tier's, for everything this sweep could remove: a document is removed only
// once the archive holds it, and every document the archive holds and the
// fast tier never did is below the archive's largest.
//
// Read before the sweep and not again, so a document written during the sweep
// can lie above, if its age makes it a candidate at once. That one is left
// for the next sweep, whose ceiling covers it. See sweepRule.
func (e *Evictor) raiseIDCeilings(ctx context.Context) (map[string]watermark.IDCeiling, bool, error) {
	out := make(map[string]watermark.IDCeiling, len(e.cfg.Rules))
	raisedAny := false
	for _, rule := range e.cfg.Rules {
		db, coll := splitNS(rule.NS)
		hotNum, hotOID, err := watermark.LargestIDs(ctx, e.hot.Database(db).Collection(coll))
		if err != nil {
			return nil, false, fmt.Errorf("read the largest _ids of the fast tier's %s: %w", rule.NS, err)
		}
		coldNum, coldOID, err := watermark.LargestIDs(ctx, e.cold.Database(db).Collection(coll))
		if err != nil {
			return nil, false, fmt.Errorf("read the largest _ids of the archive's %s: %w", rule.NS, err)
		}
		c, raised, err := e.marks.RaiseIDCeiling(ctx, rule.NS, hotNum, hotOID, coldNum, coldOID)
		if err != nil {
			return nil, false, err
		}
		out[rule.NS] = c
		if raised {
			raisedAny = true
			e.log.Debug("_id ceiling raised", "ns", rule.NS)
		}
	}
	return out, raisedAny, nil
}

// checkClock says how far this machine's clock is from the archive's, once.
//
// It used to be the one that destroyed data. An eviction announcement was
// stamped here and expired by the archive's TTL monitor, so a clock running
// behind had its announcements expiring early, and far enough behind they were
// gone before the feeder read the delete they explained: the feeder took that
// delete for the application's own, the archive tombstoned its copy, and the
// document was gone from both tiers. The archive stamps those rows now, as it
// writes them, so the clock that starts the hour is the clock that ends it and
// this one does not come into it.
//
// What is left is real and smaller. Every eviction rule's cutoff is worked out
// here, against the dates in the application's own documents, so a clock that
// is out by an hour evicts an hour's worth of the wrong documents: the window
// shifts rather than breaking. Nothing else here judges another daemon's
// instant by this clock any more.
//
// Reported rather than refused. A clock can be corrected while this runs, and a
// sweep that stops because of one is a fast tier that fills up instead.
func (e *Evictor) checkClock(ctx context.Context) {
	skew, err := health.Skew(ctx, e.cold)
	if err != nil {
		e.log.Debug("could not compare this clock with the archive's", "err", err)
		return
	}
	e.skewMu.Lock()
	e.skew, e.skewKnown = skew, true
	e.skewMu.Unlock()

	// Measured every pass and published every pass; said out loud once, because
	// a clock that disagrees disagrees on every sweep and the log is not where
	// an alert should live.
	e.clockOnce.Do(func() {
		if health.AbsDuration(skew) <= health.SkewWarn {
			e.log.Debug("clocks agree with the archive", "skew", skew.Round(time.Millisecond).String())
			return
		}
		e.log.Warn("this clock and the archive's do not agree",
			"skew", skew.Round(time.Millisecond).String(),
			"note", "every eviction cutoff is worked out here, against the dates in your own "+
				"documents, so the window this sweep uses is out by about this much",
			"action", "run NTP on every host that runs a cline daemon")
	})
}

// simpleCollation is byte-wise string comparison, for the checks that must see
// a change of case as a change.
var simpleCollation = &options.Collation{Locale: "simple"}

// dropHeldAfterAnnouncing takes out of a just-announced batch the documents a
// hold was placed on since the batch was chosen, and takes their announcements
// back. Taking one back is right here, unlike after a delete, because these are
// never deleted: the announcement is withdrawn for exactly the documents left
// alone.
func (e *Evictor) dropHeldAfterAnnouncing(ctx context.Context, ns string, present []candidate) ([]candidate, error) {
	docIDs := make([]string, len(present))
	for i, d := range present {
		docIDs[i] = d.docID
	}
	held, err := e.residencyHolds(ctx, docIDs)
	if err != nil {
		return nil, err
	}
	if len(held) == 0 {
		return present, nil
	}
	keep := present[:0:0]
	var back []candidate
	for _, d := range present {
		if held[d.docID] {
			back = append(back, d)
			continue
		}
		keep = append(keep, d)
	}
	if err := e.withdraw(ctx, back); err != nil {
		return nil, fmt.Errorf("withdraw announcements for documents held since: %w", err)
	}
	e.log.Info("not evicting documents a hold was placed on while the batch was announced",
		"ns", ns, "count", len(back))
	return keep, nil
}
