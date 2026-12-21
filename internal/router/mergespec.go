package router

import (
	"context"
	"hash"
	"hash/fnv"
	"strings"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/zelmario/thermocline/internal/checkpoint"
	"github.com/zelmario/thermocline/internal/livecache"
	"github.com/zelmario/thermocline/internal/wire"
)

// A merged read (see mergedread.go) asked the fast tier, and only once its
// answer was in did it ask the archive. Both are needed whenever the fast tier
// cannot prove it holds the whole answer, which on an adopted cluster is most
// of "my orders". On a namespace where most sorted reads end up merged, the
// archive is asked as the command arrives, the same way a point read is in
// pointspec.go, and for the same reasons the answer does not change:
//
//   - The feeder's position is read before the archive is asked, so the
//     archive's answer holds everything mirrored up to it.
//   - The oplog window ends at this router's cluster time after the fast
//     tier's reply. It is checked in two parts, up to the time the command
//     arrived, beside both reads, and the rest once the reply is in. The
//     second part is what catches a document the archive returned that was
//     evicted, updated or deleted after the archive was asked: any of those is
//     an entry in it, and the read takes the ordinary path.
//   - The ordinary path asks the fast tier first, so a document it did not
//     hold had left it before the archive was asked, and an eviction leaves
//     only what the archive already holds. Asked ahead, the archive may be
//     read before a document is mirrored, and the fast tier after it is
//     evicted: in neither half. An eviction is a delete in the window, so any
//     delete of the namespace in it, of whatever _id, sends the read to the
//     ordinary path, even when the archive returned nothing.
//
// The merge itself, and every condition on it, is mergedFind's: this only
// supplies the archive's half sooner.

// mergeScoreLimit bounds the score, as specScoreLimit does for point reads.
const mergeScoreLimit = 8

// mergeScore is how the recent sorted reads of one shape went: down one for
// each that arrived, up two for each that went on to be merged, so a shape
// whose reads are mostly merged climbs and one whose fast tier mostly answers
// alone falls.
//
// By shape and not by namespace. One collection carries reads of both kinds:
// on the store mix, "this customer's orders" reaches past the fast tier and is
// merged, and "the newest pending orders" is answered by the fast tier alone,
// proven newest first. One score for both kept it above zero, so the archive
// was asked ahead for every one of them. Measured on the Docker test server,
// 32 clients for 90 seconds: 28,805 archive reads asked ahead and 17,184 used,
// 11,600 thrown away. That is archive work, on the tier a deployment like this
// is short of.
func (r *Router) mergeScore(key mergeShapeKey) *atomic.Int32 {
	if v, ok := r.mergeSpecScores.Load(key); ok {
		return v.(*atomic.Int32)
	}
	// Bounded: a client sending endless distinct shapes would otherwise grow
	// this for ever. Past the bound a new shape shares its namespace's score,
	// which is what every shape did before.
	if r.mergeShapes.Load() >= maxMergeShapes {
		key = mergeShapeKey{ns: key.ns}
		if v, ok := r.mergeSpecScores.Load(key); ok {
			return v.(*atomic.Int32)
		}
	}
	v, loaded := r.mergeSpecScores.LoadOrStore(key, new(atomic.Int32))
	if !loaded {
		r.mergeShapes.Add(1)
	}
	return v.(*atomic.Int32)
}

// maxMergeShapes bounds the shapes scored separately, per router.
const maxMergeShapes = 10_000

// mergeShapeKey names the shape of a sorted read: its namespace, the fields
// and operators of its filter and its sort, without a single value.
type mergeShapeKey struct {
	ns    string
	shape uint64
}

// mergeShapeOf hashes a find's filter structure and sort. Values are left out,
// so one customer's orders and another's are the same shape. An equality's
// type is left out as well: it changes nothing about which tier answers.
func mergeShapeOf(ns string, cmd bson.Raw) mergeShapeKey {
	h := fnv.New64a()
	if f, ok := cmd.Lookup("filter").DocumentOK(); ok {
		hashFilterShape(h, f, 0)
	}
	h.Write([]byte{0})
	if srt, ok := cmd.Lookup("sort").DocumentOK(); ok {
		h.Write(srt)
	}
	return mergeShapeKey{ns: ns, shape: h.Sum64()}
}

// hashFilterShape writes a filter's keys, and the keys of every operator
// document under them, to h.
func hashFilterShape(h hash.Hash64, d bson.Raw, depth int) {
	elems, err := d.Elements()
	if err != nil || depth > 8 {
		return
	}
	for _, e := range elems {
		h.Write([]byte(e.Key()))
		h.Write([]byte{1})
		v := e.Value()
		switch v.Type {
		case bson.TypeEmbeddedDocument:
			sub := v.Document()
			// An operator document says how the field is matched, and that
			// is shape. A literal document is a value.
			if first, ferr := sub.IndexErr(0); ferr == nil && strings.HasPrefix(first.Key(), "$") {
				hashFilterShape(h, sub, depth+1)
			}
		case bson.TypeArray:
			// $and, $or, $nor: each clause is a filter of its own.
			if strings.HasPrefix(e.Key(), "$") {
				vals, _ := v.Array().Values()
				for _, c := range vals {
					if cd, ok := c.DocumentOK(); ok {
						hashFilterShape(h, cd, depth+1)
					}
					h.Write([]byte{2})
				}
			}
		}
		h.Write([]byte{3})
	}
}

func (r *Router) noteMerge(key mergeShapeKey, delta int32) {
	s := r.mergeScore(key)
	for {
		old := s.Load()
		next := old + delta
		if next > mergeScoreLimit {
			next = mergeScoreLimit
		}
		if next < -mergeScoreLimit {
			next = -mergeScoreLimit
		}
		if next == old || s.CompareAndSwap(old, next) {
			return
		}
	}
}

// mergeSpec is the archive's half of a merged read, asked ahead.
type mergeSpec struct {
	ns    string
	reqID int32
	from  bson.Timestamp
	early bson.Timestamp
	tc0   *tailCheck
	done  chan mergeSpecResult
}

type mergeSpecResult struct {
	docs []bson.Raw
	err  error
}

// mergeSpecDeadline bounds an archive read started ahead of a merged find.
const mergeSpecDeadline = 30 * time.Second

func (c *conn) startMergeSpec(ctx context.Context, cmd bson.Raw, db, ns string, reqID int32) {
	plan, ok := mergePlanOf(cmd)
	if !ok || inTransaction(cmd) {
		return
	}
	if _, viaView, tiered := c.r.tieredBase(ctx, ns); !tiered || viaView || c.r.isViewNS(ctx, ns, viaView, tiered) {
		return
	}
	c.noteWide(cmd, ns, plan)
	key := mergeShapeOf(ns, cmd)
	worth := c.r.mergeScore(key).Load() > 0
	c.r.noteMerge(key, -1)
	if !worth || c.r.notSupersetCached(ns) != 0 {
		return
	}
	if _, has := c.r.defaultCollation(ctx, ns); has {
		return
	}
	got := c.r.recentPosition(ctx)
	if !got.known || got.ts.IsZero() {
		return
	}
	rewritten, _, err := rewriteForArchive(cmd, nil, nil, false)
	if err != nil {
		return
	}
	spec := &mergeSpec{ns: ns, reqID: reqID, from: got.ts,
		early: checkpoint.UnpackTS(c.r.seenOpTime.Load()), done: make(chan mergeSpecResult, 1)}
	if checkpoint.PackTS(spec.early) > checkpoint.PackTS(spec.from) {
		spec.tc0 = c.r.startTailCheck(context.WithoutCancel(ctx), ns, spec.from, spec.early)
	}
	c.r.Stats.MergesSpeculated.Add(1)
	go func() {
		// Detached from the command, which may finish first, and bounded, or
		// a slow archive kept a goroutine and a connection per abandoned read.
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mergeSpecDeadline)
		defer cancel()
		var res mergeSpecResult
		cur, err := c.r.cold.Database(db).RunCommandCursor(actx, rewritten)
		if err == nil {
			res.docs = make([]bson.Raw, 0, plan.limit)
			for len(res.docs) < plan.limit && cur.Next(actx) {
				res.docs = append(res.docs, append(bson.Raw(nil), cur.Current...))
			}
			err = cur.Err()
			_ = cur.Close(actx)
		}
		res.err = err
		spec.done <- res
	}()
	c.mspec = spec
}

// takeMergeSpec is the archive's half of mergedFind from the read asked ahead,
// with the oplog check of the whole window done. ok false means there is none
// for this read, and mergedFind asks the archive itself; refused means the
// window could not be cleared and the read takes the ordinary path.
//
// Only the archive's documents the merge keeps are asked about in the oplog,
// and of those, only the ones the fast tier's answer does not hold too. The
// check is there because an archived copy can be older than the document: an
// update since the feeder's position can have moved it out of the answer, or
// changed what it says. A document updated since is in the fast tier, which
// is where the update was made, and the fast tier's answer is its top N read
// after the window this checks. If the document as it is now belongs in the
// merged answer, it is in the fast tier's top N, and the merge takes that copy
// and drops the archive's. If it does not belong, the archive's copy matters
// only if the merge keeps it, and that is the copy still asked about.
//
// On the Docker test server's store mix the archive, which holds recent orders
// too, returned the ones the store was updating, and 32% of these reads went
// back to the wait for an update of a document the merge did not use. fast is
// the fast tier's first batch and partial says it is not the whole top N:
// then only the documents it holds are left out, held says which, by the key
// mergeSorted dedupes by, and finishMerge checks them against its second read
// of the fast tier.
func (c *conn) takeMergeSpec(ctx context.Context, ns string, msg *wire.Message, fast []bson.Raw, partial bool, plan mergePlan) (archived []bson.Raw, guard mergeGuard, ok, refused bool, why string) {
	var held map[string]bool
	spec := c.mspec
	c.mspec = nil
	if spec == nil || spec.ns != ns || spec.reqID != msg.Header.RequestID {
		return nil, mergeGuard{}, false, false, ""
	}
	until := checkpoint.UnpackTS(c.r.seenOpTime.Load())
	if until.IsZero() {
		return nil, mergeGuard{}, true, true, "no cluster time seen yet"
	}
	behind := checkpoint.PackTS(until) > checkpoint.PackTS(spec.from)
	if behind && !c.r.windowCheckable(ctx, spec.from, until) {
		return nil, mergeGuard{}, true, true, "the feeder is further behind than the oplog is read for"
	}
	lateFrom := spec.from
	if checkpoint.PackTS(spec.early) > checkpoint.PackTS(lateFrom) {
		lateFrom = spec.early
	}
	var tc1 *tailCheck
	late := checkpoint.PackTS(until) > checkpoint.PackTS(lateFrom)
	if late {
		tc1 = c.r.startTailCheck(ctx, ns, lateFrom, until)
	}
	ta := time.Now()
	res := <-spec.done
	c.r.Metrics.RecordStage(stageMergeArchive, time.Since(ta))
	if res.err != nil {
		return nil, mergeGuard{}, true, true, "the archive read failed: " + res.err.Error()
	}
	if behind {
		inFast := make(map[string]bool, len(fast))
		for _, d := range fast {
			if id, err := d.LookupErr("_id"); err == nil {
				inFast[mergeKey(id)] = true
			}
		}
		// asked is what the oplog is asked about of docs: what the merge
		// keeps of them, when fast is the fast tier's whole top N, and
		// everything otherwise, less what the fast tier's answer holds.
		asked := func(docs []bson.Raw) (ids bson.A, left int, why string) {
			kept := map[string]bool(nil)
			if !partial {
				merged, ok := mergeSorted(fast, docs, plan)
				if !ok {
					return nil, 0, "the sort values are not of one bracket"
				}
				kept = make(map[string]bool, len(merged))
				for _, m := range merged {
					if id, err := m.(bson.Raw).LookupErr("_id"); err == nil {
						kept[mergeKey(id)] = true
					}
				}
			}
			held = nil
			ids = make(bson.A, 0, len(docs))
			for _, d := range docs {
				id, err := d.LookupErr("_id")
				if err != nil {
					return nil, 0, "an archived document has no _id"
				}
				k := mergeKey(id)
				switch {
				case inFast[k]:
					if partial {
						if held == nil {
							held = map[string]bool{}
						}
						held[k] = true
					}
					left++
					continue
				case kept != nil && !kept[k]:
					left++
					continue
				}
				ids = append(ids, id)
			}
			return ids, left, ""
		}
		ids, left, why := asked(res.docs)
		if why != "" {
			return nil, mergeGuard{}, true, true, why
		}
		// Any delete in the window counts, not only of what the archive
		// returned. See the comment at the top.
		if checkpoint.PackTS(spec.early) > checkpoint.PackTS(spec.from) {
			if touched, err := c.r.oplogTouchedWith(ctx, spec.tc0, ns, spec.from, spec.early, ids, true); err != nil || touched {
				docs, dropped := c.dropUpdated(ns, spec.from, spec.early, res.docs, err)
				if docs == nil {
					c.r.Stats.MergeFallbacks.Add(1)
					return nil, mergeGuard{}, true, true, "something the archive returned, or a document it did not hold yet, changed since the feeder's position"
				}
				c.r.Stats.MergeArchivedDropped.Add(int64(dropped))
				// The archive returned its whole limit, so what it did not
				// return sorts after its last. See finishMerge.
				if len(res.docs) >= plan.limit {
					guard.last = res.docs[len(res.docs)-1]
				}
				res.docs = docs
				if ids, left, why = asked(res.docs); why != "" {
					return nil, mergeGuard{}, true, true, why
				}
			}
		}
		if left > 0 {
			c.r.Stats.MergeIDsUnchecked.Add(int64(left))
		}
		if late {
			if touched, err := c.r.oplogTouchedWith(ctx, tc1, ns, lateFrom, until, ids, true); err != nil || touched {
				c.r.Stats.MergeFallbacks.Add(1)
				return nil, mergeGuard{}, true, true, "something the archive returned, or a document it did not hold yet, changed since the feeder's position"
			}
		}
	}
	c.r.Stats.MergesSpecUsed.Add(1)
	guard.held = held
	return res.docs, guard, true, false, ""
}

// dropUpdated is the archive's answer less the documents updated in the fast
// tier in (from, early]. nil means the tracker cannot say which those are, and
// the read takes the ordinary path.
//
// An update in the window was made in the fast tier, so the document was there
// before the command arrived: a write the router had seen the time of was
// placed before it, and an update needs its document. The fast tier's answer,
// read after, has it as it is now, in its top N if it belongs there, and the
// archive's copy is only an older version of it. Dropping that copy leaves the
// archive's answer short by as many, which finishMerge checks once the fast
// tier's top N is in hand: see mergeGuard.
//
// On the Docker test server's store mix, "newest pending orders" was sent
// back on nearly every read, the store changing the status of the orders it
// had just taken. Only an update counts: a delete in the window, of anything,
// a command that could hide one, or an update after early, which could hide
// one inside, leaves the read to the ordinary path.
func (c *conn) dropUpdated(ns string, from, early bson.Timestamp, archived []bson.Raw, err error) ([]bson.Raw, int) {
	if err != nil || len(archived) == 0 {
		return nil, 0
	}
	vals := make([]bson.RawValue, 0, len(archived))
	for _, d := range archived {
		id, err := d.LookupErr("_id")
		if err != nil {
			return nil, 0
		}
		vals = append(vals, id)
	}
	updated, ok := c.r.touches.updatedIn(ns, from, early, vals)
	if !ok || len(updated) == 0 {
		return nil, 0
	}
	docs := make([]bson.Raw, 0, len(archived))
	for i, d := range archived {
		if !updated[idKey(vals[i])] {
			docs = append(docs, d)
		}
	}
	return docs, len(archived) - len(docs)
}

// mergeGuard is what finishMerge checks of a merged read asked ahead once the
// fast tier's whole top N is in hand. held are the documents the oplog was not
// asked about because the first batch held them, which the second read has to
// hold too. last is set when copies were dropped from an archive answer that
// filled its limit: everything the archive did not return sorts after last or
// level with it, so the merged answer has to fill the limit and end strictly
// before it, or it may be missing one of those.
type mergeGuard struct {
	held map[string]bool
	last bson.Raw
}

// sortsBefore says whether a sorts strictly before b under plan's sort.
func sortsBefore(a, b bson.Raw, plan mergePlan) (before, ok bool) {
	for _, k := range plan.sort {
		va, err := a.LookupErr(k.field)
		if err != nil {
			return false, false
		}
		vb, err := b.LookupErr(k.field)
		if err != nil {
			return false, false
		}
		if livecache.SortBracket(va) == "" || livecache.SortBracket(va) != livecache.SortBracket(vb) {
			return false, false
		}
		n := livecache.CompareSame(va, vb)
		if n == 0 {
			continue
		}
		if k.desc {
			return n > 0, true
		}
		return n < 0, true
	}
	return false, true
}
