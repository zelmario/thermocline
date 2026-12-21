package router

import (
	"context"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/zelmario/thermocline/internal/checkpoint"
	"github.com/zelmario/thermocline/internal/livecache"
	"github.com/zelmario/thermocline/internal/wire"
)

// A read the fast tier cannot prove complete went to the archive whole, after
// waiting for mirroring to pass every write this router had seen. On a cold
// start that is nearly every customer's "my orders": the fast tier holds only
// what was written since adoption, so it can seldom prove it has a customer's
// ten newest. Measured on the 200 million order adoption of 2026-10-22: 632,067
// archive reads, a mean wait of 37.8 ms, and my orders at 27.9 ms against
// 10.3 ms on the old cluster alone.
//
// The wait protects one thing: an archived copy that is not current yet. And
// the oplog says which those are. Every write lands on the fast tier, an update
// of an archived document copying it up first, so a document no oplog entry has
// touched since the feeder's published position has an archived copy that is
// current. The answer is then the fast tier's answer and the archive's merged:
// the fast tier is authoritative for what it holds, the archive for the rest.
//
// So the archive is asked at once, and the fast tier's oplog is asked whether
// any document the archive returned was inserted, updated or deleted since that
// position, or whether a command (a transaction's applyOps, DDL) ran there. Any
// of those, and the read waits as before. None, and the two answers are merged
// and sorted the way MongoDB sorts them.
//
// The merge needs the top N of each side to give the top N of both, which holds
// because a document in the overall top N is in the top N of whichever side
// holds it, and a document on both sides is the same untouched document. It is
// attempted only where that reasoning is complete: a find with a limit, no
// skip, no collation or hint, a projection that keeps _id and the sort keys,
// and sort values of one type bracket. Anything else takes the ordinary path.
//
// A find with a limit and no sort merges as well. Measured on the box at 256
// plgm workers, the archive held to 1,000 IOPS: 12,119 reads of a week a year
// back, limit 20 and no sort, waited 904ms each for mirroring, a third of all
// the time clients spent in the router, while the feeder kept up.

// mergeMaxLimit bounds the reads merged, so both answers fit one batch.
const mergeMaxLimit = 100

// mergeCmdKeys are the fields a mergeable find may carry. Anything else, hint,
// collation, min, max, let, tailable and every field a later server adds, takes
// the ordinary path.
var mergeCmdKeys = map[string]bool{
	"find": true, "filter": true, "sort": true, "projection": true, "limit": true, "skip": true,
	"batchSize": true, "singleBatch": true, "$db": true, "lsid": true, "$clusterTime": true,
	"comment": true, "maxTimeMS": true, "readConcern": true, "$readPreference": true,
}

type mergePlan struct {
	limit int
	sort  []mergeSortKey
	// batchSize is the first batch the client asked for, -1 when it did not;
	// singleBatch closes the cursor after it.
	batchSize   int
	singleBatch bool
}

type mergeSortKey struct {
	field string
	desc  bool
}

// mergePlanOf reads what the merge needs off a find, or says it cannot.
func mergePlanOf(cmd bson.Raw) (mergePlan, bool) {
	var p mergePlan
	elems, err := cmd.Elements()
	if err != nil {
		return p, false
	}
	var proj bson.Raw
	p.batchSize = -1
	for _, e := range elems {
		k, v := e.Key(), e.Value()
		if !mergeCmdKeys[k] {
			return p, false
		}
		switch k {
		case "limit":
			n, ok := positiveInt(v)
			if !ok {
				return p, false
			}
			p.limit = n
		case "skip":
			if n, ok := intOf(v); !ok || n != 0 {
				return p, false
			}
		case "batchSize":
			n, ok := intOf(v)
			if !ok || n < 0 {
				return p, false
			}
			p.batchSize = n
		case "singleBatch":
			b, ok := v.BooleanOK()
			if !ok {
				return p, false
			}
			p.singleBatch = b
		case "readConcern":
			if !mergeReadConcern(v) {
				return p, false
			}
		case "$readPreference":
			if mode, ok := readPrefModeOf(v); !ok || (mode != "primary" && mode != "primaryPreferred") {
				return p, false
			}
		case "sort":
			d, ok := v.DocumentOK()
			if !ok {
				return p, false
			}
			se, err := d.Elements()
			if err != nil || len(se) == 0 {
				return p, false
			}
			for _, s := range se {
				n, ok := intOf(s.Value())
				if !ok || (n != 1 && n != -1) || !plainField(s.Key()) {
					return p, false
				}
				p.sort = append(p.sort, mergeSortKey{field: s.Key(), desc: n < 0})
			}
		case "projection":
			d, ok := v.DocumentOK()
			if !ok {
				return p, false
			}
			proj = d
		}
	}
	// No sort is a merge too, and a simpler one: MongoDB promises no order
	// for it, so any limit documents that match are its answer, and the two
	// sides' current matches cut to the limit are such a set. mergeSorted
	// keeps them in the order it was given them, the fast tier's first.
	if p.limit == 0 || p.limit > mergeMaxLimit {
		return p, false
	}
	return p, keepsSortKeys(proj, p.sort)
}

// keepsSortKeys reports whether a projection leaves _id and every sort key in
// the documents, which the merge compares and deduplicates by. Only plain
// inclusions or exclusions of top-level fields are read; anything else, an
// operator, a nested path, an expression, says no.
func keepsSortKeys(proj bson.Raw, keys []mergeSortKey) bool {
	if len(proj) == 0 {
		return true
	}
	elems, err := proj.Elements()
	if err != nil {
		return false
	}
	include := map[string]bool{}
	exclude := map[string]bool{}
	for _, e := range elems {
		if !plainField(e.Key()) {
			return false
		}
		on, ok := truthOf(e.Value())
		if !ok {
			return false
		}
		if on {
			include[e.Key()] = true
		} else {
			exclude[e.Key()] = true
		}
	}
	if exclude["_id"] {
		return false
	}
	delete(include, "_id")
	if len(include) > 0 {
		if len(exclude) > 0 {
			return false
		}
		for _, k := range keys {
			if !include[k.field] {
				return false
			}
		}
		return true
	}
	for _, k := range keys {
		if exclude[k.field] {
			return false
		}
	}
	return true
}

func plainField(f string) bool {
	if f == "" || f[0] == '$' {
		return false
	}
	for i := 0; i < len(f); i++ {
		if f[i] == '.' {
			return false
		}
	}
	return true
}

func truthOf(v bson.RawValue) (bool, bool) {
	if b, ok := v.BooleanOK(); ok {
		return b, true
	}
	n, ok := intOf(v)
	if !ok || (n != 0 && n != 1) {
		return false, false
	}
	return n == 1, true
}

// mergeReadConcern accepts a read concern the merge can honour: a level of
// local or majority and nothing else. A cluster time or a snapshot names a
// point the two tiers do not share.
func mergeReadConcern(v bson.RawValue) bool {
	d, ok := v.DocumentOK()
	if !ok {
		return false
	}
	elems, err := d.Elements()
	if err != nil {
		return false
	}
	for _, e := range elems {
		if e.Key() != "level" {
			return false
		}
		s, ok := e.Value().StringValueOK()
		if !ok || (s != "local" && s != "majority") {
			return false
		}
	}
	return true
}

func readPrefModeOf(v bson.RawValue) (string, bool) {
	d, ok := v.DocumentOK()
	if !ok {
		return "", false
	}
	return d.Lookup("mode").StringValueOK()
}

// mergedFind answers a find the fast tier could not prove complete by merging
// the fast tier's answer with the archive's. ok false means take the ordinary
// path, which waits for mirroring and asks the archive alone.
func (c *conn) mergedFind(ctx context.Context, ns string, msg, reply *wire.Message) (*wire.Message, bool) {
	t0 := time.Now()
	// Each way out says why at Debug, because a merge that is never taken
	// is otherwise indistinguishable from one that is, the answer being
	// right either way.
	no := func(why string) (*wire.Message, bool) {
		c.log.Debug("not merging this read", "ns", ns, "why", why)
		return nil, false
	}
	cmd, err := msg.CommandDoc()
	if err != nil || inTransaction(cmd) {
		return no("unreadable, or in a transaction")
	}
	plan, ok := mergePlanOf(cmd)
	if !ok {
		// The fields it carried, since which one stopped it is the question
		// this line is read for.
		var keys []string
		if elems, err := cmd.Elements(); err == nil {
			for _, e := range elems {
				keys = append(keys, e.Key()+"="+e.Value().String())
			}
		}
		return no("not a find with a limit this can merge: " + strings.Join(keys, " "))
	}
	// A read that got here needed the archive. See mergeScore.
	c.r.noteMerge(mergeShapeOf(ns, cmd), 2)
	// Strings compare by collation, and the merge compares bytes.
	if _, has := c.r.defaultCollation(ctx, ns); has {
		return no("the collection has a default collation")
	}
	rdoc, err := reply.ReplyDoc()
	if err != nil || !replyOK(rdoc) {
		return no("the fast tier's reply is an error")
	}
	cur, ok := rdoc.Lookup("cursor").DocumentOK()
	if !ok {
		return no("the fast tier's reply has no cursor")
	}
	fastID, _ := cur.Lookup("id").AsInt64OK()
	fast, ok := rawBatch(cur.Lookup("firstBatch"))
	// The client asked for a first batch smaller than its limit, so the fast
	// tier's top N is only partly in hand. The rest is on a cursor that
	// belongs to the client's account, which mongod will not let this
	// router's continue. See finishMerge, which reads it again only when the
	// answer needs it.
	partial := ok && fastID != 0 && len(fast) < plan.limit && plan.batchSize >= 0 && len(fast) <= plan.batchSize
	if !ok || len(fast) > plan.limit || (fastID != 0 && len(fast) < plan.limit && !partial) {
		// Not the fast tier's whole top N, so not something to merge.
		return no("the fast tier's batch is not its whole top N")
	}

	// Where the archive is current to. Read before the archive is, so
	// everything mirrored up to it is in what the archive returns.
	// The archive's half asked as the command arrived, when it was. See
	// mergespec.go.
	if archived, guard, taken, refused, why := c.takeMergeSpec(ctx, ns, msg, fast, partial, plan); taken {
		if refused {
			return no(why)
		}
		db, _ := splitNS(ns)
		return c.finishMerge(ctx, ns, db, msg, reply, rdoc, plan, fast, partial, fastID, archived, guard, t0)
	}

	got := c.r.recentPosition(ctx)
	if !got.known || got.ts.IsZero() {
		return no("no feeder position with a cluster time")
	}
	until := checkpoint.UnpackTS(c.r.seenOpTime.Load())
	if until.IsZero() {
		return no("no cluster time seen yet")
	}
	behind := checkpoint.PackTS(until) > checkpoint.PackTS(got.ts)
	if behind && !c.r.windowCheckable(ctx, got.ts, until) {
		return no("the feeder is further behind than the oplog is read for")
	}

	db, _ := splitNS(ns)
	rewritten, _, err := rewriteForArchive(cmd, nil, nil, false)
	if err != nil {
		return no("the read could not be rewritten for the archive")
	}
	// The oplog's tail, after what the tracker holds, is read while the
	// archive is: it needs no _id. See startTailCheck.
	var tc *tailCheck
	if behind {
		tc = c.r.startTailCheck(ctx, ns, got.ts, until)
	}
	ta := time.Now()
	acur, err := c.r.cold.Database(db).RunCommandCursor(ctx, rewritten)
	if err != nil {
		return no("the archive refused the read: " + err.Error())
	}
	var archived []bson.Raw
	for len(archived) < plan.limit && acur.Next(ctx) {
		archived = append(archived, append(bson.Raw(nil), acur.Current...))
	}
	aerr := acur.Err()
	_ = acur.Close(ctx)
	if aerr != nil {
		return no("the archive read failed: " + aerr.Error())
	}
	c.r.Metrics.RecordStage(stageMergeArchive, time.Since(ta))

	if behind && len(archived) > 0 {
		ids := make(bson.A, 0, len(archived))
		for _, d := range archived {
			id, err := d.LookupErr("_id")
			if err != nil {
				return no("an archived document has no _id")
			}
			ids = append(ids, id)
		}
		if touched, err := c.r.oplogTouchedWith(ctx, tc, ns, got.ts, until, ids, false); err != nil || touched {
			c.r.Stats.MergeFallbacks.Add(1)
			if err != nil {
				return no("the oplog could not be read: " + err.Error())
			}
			return no("something the archive returned changed since the feeder's position")
		}
	}

	return c.finishMerge(ctx, ns, db, msg, reply, rdoc, plan, fast, partial, fastID, archived, mergeGuard{}, t0)
}

// finishMerge merges the two halves of a merged read and builds its reply.
//
// partial says fast is only the fast tier's first batch. Unsorted, that is
// enough when it and the archive's answer hold limit documents between them,
// since any limit current matches are the answer. Otherwise, and always when
// sorted, the fast tier is asked again for its whole top N, on this router's
// account: the client was allowed this find a moment ago. Asking every time
// cost the fast tier's primary 110 disk reads a second at 64 plgm workers,
// the copied-up documents of a week a year back lying all over its disk.
func (c *conn) finishMerge(ctx context.Context, ns, db string, msg, reply *wire.Message, rdoc bson.Raw,
	plan mergePlan, fast []bson.Raw, partial bool, fastID int64, archived []bson.Raw, guard mergeGuard, t0 time.Time) (*wire.Message, bool) {
	no := func(why string) (*wire.Message, bool) {
		c.log.Debug("not merging this read", "ns", ns, "why", why)
		return nil, false
	}
	merged, ok := mergeSorted(fast, archived, plan)
	if !ok {
		return no("the sort values are not of one bracket")
	}
	if partial && (len(plan.sort) > 0 || len(merged) < plan.limit) {
		cmd, err := msg.CommandDoc()
		if err != nil {
			return no("unreadable")
		}
		all, aok := c.fastFindAll(ctx, cmd, plan.limit)
		if !aok {
			return no("the fast tier's top N could not be read in one batch")
		}
		c.r.Stats.MergeFastRereads.Add(1)
		// A document left out of the oplog check because the first read
		// held it has to be in this one too, or the archive's copy of it,
		// which nothing checked, would be merged in its place.
		if len(guard.held) > 0 {
			again := make(map[string]bool, len(all))
			for _, d := range all {
				if id, err := d.LookupErr("_id"); err == nil {
					again[mergeKey(id)] = true
				}
			}
			for k := range guard.held {
				if !again[k] {
					return no("a document the fast tier answered with has left its answer")
				}
			}
		}
		if merged, ok = mergeSorted(all, archived, plan); !ok {
			return no("the sort values are not of one bracket")
		}
	}
	// Copies were dropped from an archive answer that filled its limit:
	// what it did not return may belong unless the merge ends before it.
	if guard.last != nil {
		if len(merged) < plan.limit {
			return no("the archive's answer, less the copies the fast tier updated, is short")
		}
		if len(plan.sort) > 0 {
			if before, ok := sortsBefore(merged[len(merged)-1].(bson.Raw), guard.last, plan); !ok || !before {
				return no("the archive's answer, less the copies the fast tier updated, may be short")
			}
		}
	}
	if fastID != 0 {
		// The fast tier holds a cursor for the rest of an answer nothing will
		// read. See superseded.go.
		c.dropSupersededCursor(ctx, rdoc, db)
	}
	// A first batch smaller than the answer leaves the rest on a cursor of
	// this router's, as mongod would leave it on one of its own. Drivers ask
	// for that: the Go driver's find with a limit of 20 and a batch size of 10
	// is two batches. The merge had refused such a read, and every one of them
	// waited for mirroring instead.
	first, id := bson.A(merged), int64(0)
	if plan.batchSize >= 0 && plan.batchSize < len(merged) {
		first = merged[:plan.batchSize:plan.batchSize]
		if !plan.singleBatch {
			cmd, _ := msg.CommandDoc()
			id = c.r.cursors.add(&archiveCursor{ns: ns, owner: c.owner(cmd), rest: merged[plan.batchSize:]})
		}
	}
	out, err := cursorReply(reply.Header.RequestID, msg.Header.RequestID, id, ns, "firstBatch", first)
	if err != nil {
		return no("the reply could not be built")
	}
	c.r.Stats.MergedReads.Add(1)
	c.r.Metrics.RecordStage(stageMergeTotal, time.Since(t0))
	c.cls = ClassArchive
	return out, true
}

// oplogWindow is the filter for the fast tier's oplog entries after from that
// could make an archived copy in ns stale.
//
// direct are the conditions on an entry for ns itself. inner is the condition
// on one operation inside an applyOps, for ns, that matters. A command entry
// on the database is DDL and always matters, and so does one on admin.$cmd that
// carries no applyOps, a prepared transaction's commit above all.
//
// An applyOps is looked inside rather than treated as a command. MongoDB 8.0
// writes an insertMany as one applyOps of inserts, and taking every command as
// something that could hide a delete made any recent batch insert, of new
// documents that the archive could not hold, send the read back to the wait.
// Measured on testfresh: the merged read never merged, and the entry that
// stopped it was an insertMany of five new orders through the router.
func oplogWindow(ns string, from bson.Timestamp, direct bson.A, inner bson.D) bson.D {
	db, _ := splitNS(ns)
	or := append(bson.A{}, direct...)
	or = append(or,
		bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: db + ".$cmd"}},
		bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: "admin.$cmd"}, {Key: "o.applyOps", Value: bson.D{{Key: "$exists", Value: false}}}},
		bson.D{{Key: "op", Value: "c"}, {Key: "ns", Value: "admin.$cmd"}, {Key: "o.applyOps", Value: bson.D{{Key: "$elemMatch", Value: inner}}}},
	)
	return bson.D{
		{Key: "ts", Value: bson.D{{Key: "$gt", Value: from}}},
		{Key: "$or", Value: or},
	}
}

// touchesIDs is the oplogWindow pair for "anything that may have changed one
// of ids in ns": an update or delete of any of them, an insert of one too when
// inserts says so, or inside an applyOps an operation on ns that is not a plain
// insert.
//
// An insert cannot leave an archived copy stale: the archive's copy of a
// document inserted since is that document, a copy-up inserts exactly the
// archive's version, and a document deleted and inserted again brings its
// delete with it. Only an update or a delete makes the archive's copy old. The
// merged read had counted inserts too, and on a feeder fast enough to have
// mirrored five new orders before the read reached the archive, their inserts
// sent it back to the wait every time.
func touchesIDs(ns string, ids bson.A, inserts bool) (bson.A, bson.D) {
	in := bson.D{{Key: "$in", Value: ids}}
	ops := bson.A{"u", "d"}
	if inserts {
		ops = append(ops, "i")
	}
	op := bson.D{{Key: "$in", Value: ops}}
	return bson.A{
			bson.D{{Key: "ns", Value: ns}, {Key: "op", Value: op}, {Key: "o._id", Value: in}},
			bson.D{{Key: "ns", Value: ns}, {Key: "op", Value: op}, {Key: "o2._id", Value: in}},
		}, bson.D{{Key: "ns", Value: ns}, {Key: "$or", Value: bson.A{
			bson.D{{Key: "op", Value: bson.D{{Key: "$ne", Value: "i"}}}},
			bson.D{{Key: "op", Value: op}, {Key: "o._id", Value: in}},
			bson.D{{Key: "op", Value: op}, {Key: "o2._id", Value: in}},
		}}}
}

// oplogTouched reports whether the fast tier's oplog has, after from and up to
// at least until, an insert, update or delete of any of ids in ns, or a command
// that could hide one: a transaction's applyOps or DDL on the database. With
// anyDelete, a delete of any document of ns counts too.
func (r *Router) oplogTouched(ctx context.Context, ns string, from, until bson.Timestamp, ids bson.A, anyDelete bool) (bool, error) {
	if vals, ok := rawValues(ids); ok {
		if touched, rest, known := r.touches.ask(ns, from, until, vals, false); known {
			touched = touched || (anyDelete && r.touches.deletedSince(ns, from))
			if touched || checkpoint.PackTS(rest) >= checkpoint.PackTS(until) {
				r.Stats.OplogChecksInMemory.Add(1)
				return touched, nil
			}
			// Only what the stream has not reached yet is read.
			from = rest
			r.Stats.OplogChecksTail.Add(1)
		} else {
			r.Stats.OplogChecksQueried.Add(1)
		}
	} else {
		r.Stats.OplogChecksQueried.Add(1)
	}
	direct, inner := touchesIDs(ns, ids, false)
	if anyDelete {
		del := bson.D{{Key: "ns", Value: ns}, {Key: "op", Value: "d"}}
		direct = append(direct, del)
		inner = bson.D{{Key: "$or", Value: bson.A{inner, del}}}
	}
	filter := oplogWindow(ns, from, direct, inner)
	var out struct {
		Cursor struct {
			FirstBatch []bson.Raw `bson:"firstBatch"`
		} `bson:"cursor"`
	}
	err := r.oplogFind(ctx, bson.D{
		{Key: "find", Value: "oplog.rs"},
		{Key: "filter", Value: filter},
		{Key: "projection", Value: bson.D{{Key: "ts", Value: 1}}},
		{Key: "limit", Value: int32(1)},
		{Key: "readConcern", Value: bson.D{{Key: "level", Value: "local"}, {Key: "afterClusterTime", Value: until}}},
	}, 100*time.Millisecond, &out)
	if err != nil {
		return false, err
	}
	return len(out.Cursor.FirstBatch) > 0, nil
}

// rawBatch reads a firstBatch as documents.
func rawBatch(v bson.RawValue) ([]bson.Raw, bool) {
	arr, ok := v.ArrayOK()
	if !ok {
		return nil, false
	}
	vals, err := arr.Values()
	if err != nil {
		return nil, false
	}
	out := make([]bson.Raw, 0, len(vals))
	for _, x := range vals {
		d, ok := x.DocumentOK()
		if !ok {
			return nil, false
		}
		out = append(out, d)
	}
	return out, true
}

// mergeKey is the key mergeSorted takes a document's _id by: its type and
// bytes, so a document is the same one in both halves only byte for byte.
func mergeKey(id bson.RawValue) string { return string(rune(id.Type)) + string(id.Value) }

// mergeSorted merges the two answers the way MongoDB would have sorted their
// union: the fast tier's copy of a document wins, each sort key must hold a
// value of one type bracket across every document, and the first limit are
// kept. It says no to anything it cannot order exactly.
func mergeSorted(fast, archived []bson.Raw, plan mergePlan) (bson.A, bool) {
	seen := make(map[string]bool, len(fast)+len(archived))
	docs := make([]bson.Raw, 0, len(fast)+len(archived))
	add := func(d bson.Raw) bool {
		id, err := d.LookupErr("_id")
		if err != nil {
			return false
		}
		k := mergeKey(id)
		if !seen[k] {
			seen[k] = true
			docs = append(docs, d)
		}
		return true
	}
	for _, d := range fast {
		if !add(d) {
			return nil, false
		}
	}
	for _, d := range archived {
		if !add(d) {
			return nil, false
		}
	}
	// One backing array for every document's sort values rather than one
	// each: this runs on every merged read.
	ns := len(plan.sort)
	flat := make([]bson.RawValue, len(docs)*ns)
	vals := make([][]bson.RawValue, len(docs))
	brackets := make([]string, ns)
	for i, d := range docs {
		vals[i] = flat[i*ns : (i+1)*ns : (i+1)*ns]
		for j, k := range plan.sort {
			v, err := d.LookupErr(k.field)
			if err != nil {
				return nil, false
			}
			b := livecache.SortBracket(v)
			if b == "" || (brackets[j] != "" && brackets[j] != b) {
				return nil, false
			}
			brackets[j] = b
			vals[i][j] = v
		}
	}
	idx := make([]int, len(docs))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		for j, k := range plan.sort {
			n := livecache.CompareSame(vals[idx[a]][j], vals[idx[b]][j])
			if n == 0 {
				continue
			}
			if k.desc {
				return n > 0
			}
			return n < 0
		}
		return false
	})
	out := make(bson.A, 0, plan.limit)
	for _, i := range idx {
		if len(out) == plan.limit {
			break
		}
		out = append(out, docs[i])
	}
	return out, true
}

// tailTouch is what the oplog says of the entries after the tracker's
// memory: the _ids of ns updated or deleted there, by idKey, or all when a
// command could hide one. ok false means it could not say.
type tailTouch struct {
	ids map[string]bool
	// del says a document of the namespace was deleted, whatever its _id.
	del bool
	all bool
	ok  bool
}

// tailMaxEntries bounds the tail read as a whole. Past it the read says
// nothing and the check asks the oplog by _id as before.
const tailMaxEntries = 1000

// tailTouched reads the tail of a window, (from, until], for every update and
// delete of ns, whatever its _id, and every command that could hide one. It
// needs no _id, so it runs while the archive is being read. See
// startTailCheck.
func (r *Router) tailTouched(ctx context.Context, ns string, from, until bson.Timestamp) tailTouch {
	op := bson.D{{Key: "$in", Value: bson.A{"u", "d"}}}
	filter := oplogWindow(ns, from,
		bson.A{bson.D{{Key: "ns", Value: ns}, {Key: "op", Value: op}}},
		bson.D{{Key: "ns", Value: ns}, {Key: "op", Value: bson.D{{Key: "$ne", Value: "i"}}}})
	var out struct {
		Cursor struct {
			FirstBatch []bson.Raw `bson:"firstBatch"`
		} `bson:"cursor"`
	}
	err := r.oplogFind(ctx, bson.D{
		{Key: "find", Value: "oplog.rs"},
		{Key: "filter", Value: filter},
		{Key: "projection", Value: bson.D{{Key: "op", Value: 1}, {Key: "o._id", Value: 1}, {Key: "o2._id", Value: 1}}},
		{Key: "limit", Value: int32(tailMaxEntries + 1)},
		{Key: "batchSize", Value: int32(tailMaxEntries + 1)},
		{Key: "singleBatch", Value: true},
		{Key: "readConcern", Value: bson.D{{Key: "level", Value: "local"}, {Key: "afterClusterTime", Value: until}}},
	}, 100*time.Millisecond, &out)
	if err != nil || len(out.Cursor.FirstBatch) > tailMaxEntries {
		return tailTouch{}
	}
	t := tailTouch{ids: map[string]bool{}, ok: true}
	for _, e := range out.Cursor.FirstBatch {
		if o, _ := e.Lookup("op").StringValueOK(); o == "c" {
			t.all = true
			return t
		}
		id, err := e.LookupErr("o2", "_id")
		if err != nil {
			if id, err = e.LookupErr("o", "_id"); err != nil {
				t.all = true
				return t
			}
		}
		t.ids[idKey(id)] = true
		if o, _ := e.Lookup("op").StringValueOK(); o == "d" {
			t.del = true
		}
	}
	return t
}

// tailCheck is a tail read under way, started before the archive is read so
// the two overlap. Its window starts where the tracker's memory ended.
type tailCheck struct {
	rest bson.Timestamp
	done chan tailTouch
}

// startTailCheck starts the tail read of a window starting at from, when the
// tracker covers from but not until. nil means there is nothing to overlap,
// and oplogTouched is asked as before.
//
// A merged read asked the oplog about the documents the archive returned, so
// it could only ask once the archive had answered: the archive, then the
// oplog, one after the other. On the Docker test server the oplog went for the
// tail in two checks of three, a round trip after an archive read of 1.1ms.
func (r *Router) startTailCheck(ctx context.Context, ns string, from, until bson.Timestamp) *tailCheck {
	rest, ok := r.touches.covered(from)
	if !ok && r.touches.behind(from) {
		// The stream has not reached the window's start yet, so there is no
		// tail to read, only the whole window by _id once the archive has
		// answered. Wait for the stream meanwhile instead: a tail that is not
		// ok sends the caller to oplogTouched, which finds the memory there or
		// asks the oplog as before.
		tc := &tailCheck{done: make(chan tailTouch, 1)}
		go func() {
			if r.touches.reach(ctx, checkpoint.PackTS(until), touchReachWait) {
				r.Stats.TailChecksSpared.Add(1)
			}
			tc.done <- tailTouch{}
		}()
		return tc
	}
	if !ok || checkpoint.PackTS(rest) >= checkpoint.PackTS(until) {
		return nil
	}
	tc := &tailCheck{rest: rest, done: make(chan tailTouch, 1)}
	go func() {
		// The stream is usually a few milliseconds short of until, and it
		// gets there while the archive is still being read. Waited for first,
		// as a point read's check does, the oplog is not read at all: a tail
		// that is not ok sends the caller to the memory, which now reaches.
		if r.touches.reach(ctx, checkpoint.PackTS(until), touchReachWait) {
			r.Stats.TailChecksSpared.Add(1)
			tc.done <- tailTouch{}
			return
		}
		tc.done <- r.tailTouched(ctx, ns, rest, until)
	}()
	return tc
}

// oplogTouchedWith is oplogTouched with a tail read already under way: the
// tracker answers for the window up to where the tail starts, the tail read
// for the rest. Anything either cannot say goes to oplogTouched.
func (r *Router) oplogTouchedWith(ctx context.Context, tc *tailCheck, ns string, from, until bson.Timestamp, ids bson.A, anyDelete bool) (bool, error) {
	if tc == nil {
		return r.oplogTouched(ctx, ns, from, until, ids, anyDelete)
	}
	tail := <-tc.done
	vals, vok := rawValues(ids)
	if !vok || !tail.ok {
		return r.oplogTouched(ctx, ns, from, until, ids, anyDelete)
	}
	// The memory has to reach the tail's start still. A stream that restarted
	// in between holds a minute back again and may not have read that far yet,
	// which would leave the stretch between the two unasked.
	touched, _, known := r.touches.ask(ns, from, until, vals, false)
	now, cok := r.touches.covered(from)
	if !known || !cok || checkpoint.PackTS(now) < checkpoint.PackTS(tc.rest) {
		return r.oplogTouched(ctx, ns, from, until, ids, anyDelete)
	}
	r.Stats.OplogChecksTail.Add(1)
	if touched || tail.all || (anyDelete && (tail.del || r.touches.deletedSince(ns, from))) {
		return true, nil
	}
	for _, v := range vals {
		if tail.ids[idKey(v)] {
			return true, nil
		}
	}
	return false, nil
}

// rawValues reads ids as the raw values the tracker keys by. False when one is
// not a raw value, which the tracker cannot compare.
func rawValues(ids bson.A) ([]bson.RawValue, bool) {
	out := make([]bson.RawValue, 0, len(ids))
	for _, id := range ids {
		v, ok := id.(bson.RawValue)
		if !ok {
			return nil, false
		}
		out = append(out, v)
	}
	return out, true
}

// fastFindAll asks the fast tier, on this router's account, for a find's
// first limit documents in one batch: the client's find with its batch size
// replaced and its session fields left out.
func (c *conn) fastFindAll(ctx context.Context, cmd bson.Raw, limit int) ([]bson.Raw, bool) {
	elems, err := cmd.Elements()
	if err != nil {
		return nil, false
	}
	db, _ := lookupString(cmd, "$db")
	if db == "" {
		return nil, false
	}
	out := bson.D{}
	for _, e := range elems {
		switch e.Key() {
		case "$db", "lsid", "$clusterTime", "txnNumber", "batchSize", "singleBatch", "$readPreference":
			continue
		}
		out = append(out, bson.E{Key: e.Key(), Value: e.Value()})
	}
	out = append(out, bson.E{Key: "batchSize", Value: int32(limit)}, bson.E{Key: "singleBatch", Value: true})
	raw, err := c.r.hot.Database(db).RunCommand(ctx, out).Raw()
	if err != nil {
		return nil, false
	}
	docs, ok := rawBatch(raw.Lookup("cursor", "firstBatch"))
	return docs, ok && len(docs) <= limit
}
