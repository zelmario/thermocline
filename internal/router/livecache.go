package router

import (
	"context"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/zelmario/thermocline/internal/checkpoint"
	"github.com/zelmario/thermocline/internal/livecache"
	"github.com/zelmario/thermocline/internal/meta"
	"github.com/zelmario/thermocline/internal/wire"
)

// liveSkip names the namespaces the live cache never holds: the system's own.
//
// Tiered ones are held, on the terms livecache.Tiers sets out: an entry holds
// what the fast tier's answer proves and nothing more, and a document leaving
// the fast tier drops what held it.
func (r *Router) liveSkip(ns string) bool {
	db, coll := splitNS(ns)
	switch db {
	case "admin", "local", "config", meta.DB:
		return true
	}
	return strings.HasPrefix(coll, "system.") || meta.IsScratch(coll)
}

// liveProve is the newest-first proof (newestfirst.go) for the live cache:
// how many of the fast tier's documents, sorted by sort, no document in the
// archive can come before.
//
// The same claim, the same field, the same bracket check, and one difference.
// The router proves a page by its last document; a fill reads further than the
// page, so this counts how far the proof reaches instead, stopping at the
// first document older than the claim. That one and everything after it may
// have an archived document in front of it.
func (r *Router) liveProve(ctx context.Context, ns string, sort []livecache.SortKey, docs []bson.Raw) (int, time.Time) {
	mark, known := r.completenessForRead(ctx, ns)
	if !known || !mark.Claimed {
		return 0, time.Time{}
	}
	if mark.CoversAll() {
		// The fast tier claims all of history, so its answer is the answer.
		return len(docs), time.Time{}
	}
	af, ok := r.ageFieldOf(ns)
	if !ok {
		return 0, time.Time{}
	}
	want := af
	if want == "" {
		want = "_id"
	}
	if len(sort) == 0 || sort[0].Field != want || !sort[0].Desc {
		return 0, time.Time{}
	}
	if !r.sortSafeAges(ctx, ns, af) {
		return 0, time.Time{}
	}
	// The bracket was asked once and is asked again after a minute; an entry
	// it proves is kept no longer than the router would trust it. Without
	// this the cache kept an answer the router had already corrected.
	until := r.bracketUntil(ns)
	for i, d := range docs {
		at, ok := documentAge(d, af)
		if !ok || at.Before(mark.From) {
			return i, until
		}
	}
	return len(docs), until
}

// liveProof and liveWrites are what a command asked of the live cache, settled
// when its reply goes out. See liveAfterReply.
type liveProof struct {
	ns, user string
}

// liveLookup answers a read from the live cache when it can.
func (c *conn) liveLookup(ctx context.Context, msg *wire.Message, name, db string) (*wire.Message, bool) {
	if c.r.live == nil || msg.Header.OpCode != wire.OpMsg {
		return nil, false
	}
	cmd, err := msg.CommandDoc()
	if err != nil {
		return nil, false
	}
	coll, ok := stringField(cmd, name)
	if !ok {
		return nil, false
	}
	ns := db + "." + coll
	if c.r.liveSkip(ns) {
		return nil, false
	}
	if mode, ok := readPrefMode(cmd); ok && mode != "primary" && mode != "primaryPreferred" {
		return nil, false
	}
	var q livecache.Query
	switch name {
	case "find":
		if c.r.live.PassesFind(ns, cmd) {
			if c.r.liveVerify != nil {
				c.liveVerifySkip(ns, "a tiered point read")
			}
			return nil, false
		}
		q, ok = livecache.ParseFind(ns, cmd)
	case "count":
		q, ok = livecache.ParseCount(ns, cmd)
	case "aggregate":
		q, ok = livecache.ParseCountAgg(ns, cmd)
		if !ok {
			q, ok = livecache.ParseGroupAgg(ns, cmd)
		}
	default:
		return nil, false
	}
	if !ok {
		if c.r.liveVerify != nil {
			c.liveVerifySkip(ns, "shape: "+liveShapeSignature(name, cmd))
		}
		return nil, false
	}
	if c.r.live.Passes(q) {
		if c.r.liveVerify != nil {
			c.liveVerifySkip(ns, "a tiered point read")
		}
		return nil, false
	}
	// The router refuses a tiered namespace whose archive refused one of its
	// documents (see superset.go), and the cache answered it: an entry filled
	// before the refusal was known, or the count of both tiers, which holds the
	// refused document the router will not vouch for. Asked here, at the read,
	// and not only when the entry was filled. Found by verify mode on
	// testkeys' tkrefdel, where the cache would have counted 2 and the router
	// refused.
	if c.r.cfg.Manages(ns) && c.r.notSuperset(ctx, ns) != 0 {
		if c.r.liveVerify != nil {
			c.liveVerifySkip(ns, "the archive is not a superset")
		}
		return nil, false
	}
	// Authentication is proxied, so mongod decides who may read what, and an
	// answer from memory would skip it. Only somebody mongod let read this
	// namespace within the last minute is answered here; anybody else is
	// sent to mongod, and its yes is what lets them in next time.
	user := c.identity()
	allowed := c.r.live.Allowed(ns, user)
	if !allowed {
		c.liveAsk = liveProof{ns: ns, user: user}
	}
	// Verify mode answers nothing, so who may read is not its question.
	if c.r.liveVerify != nil {
		var need bson.Timestamp
		if c.r.cfg.LiveCache.VerifyRYW {
			need = c.r.liveVerify.need(ns)
		}
		if reply, pos, hit := c.liveVerifyGet(q); hit {
			if !c.liveClaimCovers(ctx, q, pos) {
				c.liveVerifySkip(ns, "a fast tier entry its claim no longer covers")
				return nil, false
			}
			c.liveCheck = &liveCheck{ns: ns, shape: q.Shape(), q: q.Detached(), cmd: append(bson.Raw(nil), cmd...),
				cached: append(bson.Raw(nil), reply...), at: time.Now(), pos: pos, need: need, allowed: allowed}
		}
		return nil, false
	}
	if !allowed {
		return nil, false
	}
	reply, pos, hit := c.r.live.GetAt(q)
	if !hit || !c.liveClaimCovers(ctx, q, pos) {
		return nil, false
	}
	c.cls = ClassCached
	return wire.NewMsgRaw(0, msg.Header.RequestID, reply), true
}

// liveClaimCovers says whether an answer from the live cache may be used as
// far as the fast tier's claim goes. An entry filled from the fast tier alone
// (see liveArchive) holds what the fast tier held when the claim covered its
// filter. A claim that moves back afterwards, an operator's correction of one
// that said too much, or one recorded with --force, changes no document, so
// the stream never says the entry is short: it was served until tieredTTL.
// Found by verify mode on testfuzz's false claim, where the cache answered 30
// for nine seconds after the true claim was back and the router answered 50.
// The claim is the router's cached one, so asking costs no round trip.
func (c *conn) liveClaimCovers(ctx context.Context, q livecache.Query, pos livecache.Position) bool {
	if !pos.FastOnly || c.r.fastTierHoldsAll(ctx, q.NS, q.Filter()) {
		return true
	}
	c.r.live.Forget(q)
	return false
}

// liveNoteWrites remembers what a write can have changed, for when its reply
// goes out. See livecache.NoteWrites.
func (c *conn) liveNoteWrites(msg *wire.Message, name, db string, cmd bson.Raw) {
	if c.r.live == nil {
		return
	}
	c.liveWrites = c.liveWrites[:0]
	c.liveNotes = c.liveNotes[:0]
	if name == "commitTransaction" {
		// It names no namespace and may have written to any. See
		// livecache.NoteWriteAll.
		c.liveWrites = append(c.liveWrites, "*")
		return
	}
	if inTransaction(cmd) {
		// Its changes reach the stream at the commit's time, which the
		// commit notes; held whole meanwhile, as before.
		c.liveWrites = append(c.liveWrites, writtenNamespaces(name, db, withSequences(msg, name, cmd))...)
		return
	}
	if note, ok := classifyWrite(msg, name, db, cmd); ok {
		c.liveNotes = append(c.liveNotes, note)
		return
	}
	c.liveWrites = append(c.liveWrites, writtenNamespaces(name, db, withSequences(msg, name, cmd))...)
}

// classifyWrite says what an insert, update, delete or findAndModify can have
// changed, as livecache.WriteNote, from the command alone. ok false means it
// names no single namespace this can read, and it is noted whole by name.
func classifyWrite(msg *wire.Message, name, db string, cmd bson.Raw) (livecache.WriteNote, bool) {
	var note livecache.WriteNote
	if name == "findandmodify" {
		name = "findAndModify"
	}
	coll, ok := stringField(cmd, name)
	if !ok {
		return note, false
	}
	note.NS = db + "." + coll
	whole := func() (livecache.WriteNote, bool) {
		note.Whole = true
		note.IDs, note.Fields, note.Docs = nil, nil, nil
		return note, true
	}
	switch name {
	case "insert":
		for _, d := range msg.AllOf("documents") {
			note.Docs = append(note.Docs, append(bson.Raw(nil), d...))
		}
		if len(note.Docs) == 0 {
			return whole()
		}
		return note, true
	case "update":
		for _, st := range msg.AllOf("updates") {
			q, _ := st.Lookup("q").DocumentOK()
			id, has := idFromFilter(q)
			upsert, _ := st.Lookup("upsert").BooleanOK()
			if !has || upsert {
				return whole()
			}
			fields, ok := updatedFields(st.Lookup("u"))
			if !ok {
				return whole()
			}
			note.IDs = append(note.IDs, copyValue(id))
			note.Fields = append(note.Fields, fields...)
		}
	case "delete":
		for _, st := range msg.AllOf("deletes") {
			q, _ := st.Lookup("q").DocumentOK()
			id, has := idFromFilter(q)
			if !has {
				return whole()
			}
			note.IDs = append(note.IDs, copyValue(id))
		}
	case "findAndModify":
		q, _ := cmd.Lookup("query").DocumentOK()
		id, has := idFromFilter(q)
		upsert, _ := cmd.Lookup("upsert").BooleanOK()
		if !has || upsert {
			return whole()
		}
		note.IDs = append(note.IDs, copyValue(id))
		if remove, _ := cmd.Lookup("remove").BooleanOK(); !remove {
			fields, ok := updatedFields(cmd.Lookup("update"))
			if !ok {
				return whole()
			}
			note.Fields = fields
		}
	default:
		return note, false
	}
	if len(note.IDs) == 0 {
		return whole()
	}
	return note, true
}

// updatedFields reads the top-level fields an update document's operators
// change. A replacement, a pipeline or anything else unreadable says no: a
// replacement can change every field, and the old ones are not in the command.
func updatedFields(u bson.RawValue) ([]string, bool) {
	d, ok := u.DocumentOK()
	if !ok {
		return nil, false
	}
	ops, err := d.Elements()
	if err != nil || len(ops) == 0 {
		return nil, false
	}
	var out []string
	for _, op := range ops {
		name := op.Key()
		if len(name) == 0 || name[0] != '$' {
			return nil, false
		}
		args, ok := op.Value().DocumentOK()
		if !ok {
			return nil, false
		}
		fields, err := args.Elements()
		if err != nil {
			return nil, false
		}
		for _, f := range fields {
			path := f.Key()
			if i := strings.IndexByte(path, '.'); i >= 0 {
				path = path[:i]
			}
			out = append(out, path)
			if name == "$rename" {
				// The new name is a field the document now has.
				if to, ok := f.Value().StringValueOK(); ok {
					if i := strings.IndexByte(to, '.'); i >= 0 {
						to = to[:i]
					}
					out = append(out, to)
				}
			}
		}
	}
	return out, true
}

func copyValue(v bson.RawValue) bson.RawValue {
	return bson.RawValue{Type: v.Type, Value: append([]byte(nil), v.Value...)}
}

// liveAfterReply settles what the command asked of the live cache once its
// reply is known: mongod let the user read the namespace, or this router has
// acknowledged a write that the cache must have seen before answering again.
func (c *conn) liveAfterReply(reply *wire.Message) {
	if c.r.live == nil {
		return
	}
	if len(c.liveNotes) > 0 {
		at := checkpoint.UnpackTS(c.r.seenOpTime.Load())
		if c.r.liveVerify != nil {
			for _, n := range c.liveNotes {
				c.r.liveVerify.noteAcked(n.NS, at)
			}
		}
		c.r.live.NoteWrites(c.liveNotes, at)
		c.liveNotes = c.liveNotes[:0]
	}
	if len(c.liveWrites) > 0 {
		at := checkpoint.UnpackTS(c.r.seenOpTime.Load())
		if c.r.liveVerify != nil {
			for _, ns := range c.liveWrites {
				switch {
				case ns == "*":
					c.r.liveVerify.noteAcked("*", at)
				case strings.HasSuffix(ns, ".*"):
					c.r.liveVerify.noteAcked(strings.TrimSuffix(ns, "*"), at)
				default:
					c.r.liveVerify.noteAcked(ns, at)
				}
			}
		}
		for _, ns := range c.liveWrites {
			if ns == "*" {
				c.r.live.NoteWriteAll(at)
				continue
			}
			if strings.HasSuffix(ns, ".*") {
				// A whole database: every namespace in it waits.
				c.r.live.NoteWriteDB(strings.TrimSuffix(ns, ".*"), at)
				continue
			}
			c.r.live.NoteWrite(ns, at)
		}
		c.liveWrites = c.liveWrites[:0]
	}
	if chk := c.liveCheck; chk != nil {
		c.liveCheck = nil
		if doc, err := reply.ReplyDoc(); err == nil {
			c.liveVerifyReply(chk, doc)
		}
	}
	if c.liveAsk.ns != "" {
		if doc, err := reply.ReplyDoc(); err == nil && replyOK(doc) {
			c.r.live.Proved(c.liveAsk.ns, c.liveAsk.user)
		}
		c.liveAsk = liveProof{}
	}
}

// WithLiveStream gives the live cache its own client for the change stream,
// one that prefers a secondary. See router.live_cache.stream_from.
func (r *Router) WithLiveStream(c *mongo.Client) *Router {
	r.liveStream = c
	return r
}

func (r *Router) liveStreamFrom() string {
	if r.liveStream != nil {
		return "secondary"
	}
	return "primary"
}

// liveMerge is livecache.MergeFunc: the merged read of mergedread.go, for a
// fill. The archive is asked for the head of the same query, the fast tier's
// oplog whether any document it returned was updated or deleted since the
// feeder's position, and when none was the two heads are merged in sort order.
// The fast tier's head here is a snapshot at the fill's position, not now;
// what changed since is applied to the entry from the stream, as every fill's
// is.
func (r *Router) liveMerge(ctx context.Context, ns string, at bson.Timestamp, eq bson.D, sort []livecache.SortKey, fast []bson.Raw, window int) ([]bson.Raw, bool) {
	if _, has := r.defaultCollation(ctx, ns); has {
		return nil, false
	}
	got := r.recentPosition(ctx)
	if !got.known || got.ts.IsZero() {
		return nil, false
	}
	until := liveWindowEnd(r.seenOpTime.Load(), at)
	if until.IsZero() {
		return nil, false
	}
	behind := checkpoint.PackTS(until) > checkpoint.PackTS(got.ts)
	if behind && !r.windowCheckable(ctx, got.ts, until) {
		return nil, false
	}
	plan := mergePlan{limit: window}
	sortDoc := bson.D{}
	for _, s := range sort {
		plan.sort = append(plan.sort, mergeSortKey{field: s.Field, desc: s.Desc})
		dir := 1
		if s.Desc {
			dir = -1
		}
		sortDoc = append(sortDoc, bson.E{Key: s.Field, Value: dir})
	}
	filter, err := bson.Marshal(eq)
	if err != nil {
		return nil, false
	}
	db, coll := splitNS(ns)
	opts := options.Find().SetLimit(int64(window))
	if len(sortDoc) > 0 {
		opts.SetSort(sortDoc)
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var tc *tailCheck
	if behind {
		tc = r.startTailCheck(cctx, ns, got.ts, until)
	}
	cur, err := r.cold.Database(db).Collection(coll).Find(cctx, liveOnly(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: filter}), opts)
	if err != nil {
		return nil, false
	}
	var archived []bson.Raw
	for cur.Next(cctx) {
		archived = append(archived, append(bson.Raw(nil), cur.Current...))
	}
	cerr := cur.Err()
	_ = cur.Close(cctx)
	if cerr != nil {
		return nil, false
	}
	if behind && len(archived) > 0 {
		ids := make(bson.A, 0, len(archived))
		for _, d := range archived {
			id, err := d.LookupErr("_id")
			if err != nil {
				return nil, false
			}
			ids = append(ids, id)
		}
		if touched, err := r.oplogTouchedWith(ctx, tc, ns, got.ts, until, ids, false); err != nil || touched {
			return nil, false
		}
	}
	merged, ok := mergeSorted(fast, archived, plan)
	if !ok {
		return nil, false
	}
	out := make([]bson.Raw, 0, len(merged))
	for _, d := range merged {
		raw, ok := d.(bson.Raw)
		if !ok {
			return nil, false
		}
		out = append(out, raw)
	}
	return out, true
}

// liveWindowEnd is where the oplog check of an archive half ends: the newest
// of this router's cluster time and the position the fast tier's half was read
// at. Ending at the cluster time alone missed a write made through another
// router or straight at the fast tier after it and before the fill's position:
// the fast tier's snapshot already reflected it, so the stream would never
// bring it, and the archive's older copy was taken without the check seeing
// it. A document deleted that way stayed counted in a grouping until the
// entry's tieredTTL.
func liveWindowEnd(seen uint64, at bson.Timestamp) bson.Timestamp {
	until := checkpoint.UnpackTS(seen)
	if checkpoint.PackTS(at) > seen {
		until = at
	}
	return until
}

// liveArchive reads the archive's half of a grouping on a tiered namespace:
// every live document filter takes, with proj's fields. It is the merged
// read's guard without its sort: the feeder's position is read first, so the
// archive holds everything mirrored up to it, and a document it returns that
// the fast tier's oplog shows changed since then refuses the fill, since the
// archive's copy may be one the fast tier has deleted.
func (r *Router) liveArchive(ctx context.Context, ns string, at bson.Timestamp, filter, proj bson.D) ([]bson.Raw, bool, bool) {
	if _, has := r.defaultCollation(ctx, ns); has || r.notSuperset(ctx, ns) != 0 {
		return nil, false, false
	}
	// A filter whose lower bound on the age field lies inside the fast tier's
	// claim takes nothing the archive holds that the fast tier does not, which
	// is the rule a bounded aggregation is answered on from the fast tier alone
	// (see aggregateScope). A store's reports of today were read from both
	// tiers on every fill, and a tiered entry is filled again every tieredTTL:
	// tens of thousands of documents from the archive every ten seconds, on the
	// tier whose disk is the reason it is the archive.
	if r.fastTierHoldsAll(ctx, ns, filter) {
		r.Stats.LiveFillsFastOnly.Add(1)
		return nil, true, true
	}
	// No collection on the archive is the stranded case of
	// warnAboutUnarchivedCollections: the router reads a tiered namespace from
	// the archive and answers from nothing, and a fill that added the fast
	// tier's half answered what the router does not. Found by verify mode on
	// testrouter's tlostarch: the router said 0 and the cache 3. Left to the
	// router, which names it at startup.
	{
		db, coll := splitNS(ns)
		names, err := r.cold.Database(db).ListCollectionNames(ctx, bson.D{{Key: "name", Value: coll}})
		if err != nil || len(names) == 0 {
			return nil, false, false
		}
	}
	got := r.recentPosition(ctx)
	if !got.known || got.ts.IsZero() {
		return nil, false, false
	}
	until := liveWindowEnd(r.seenOpTime.Load(), at)
	if until.IsZero() {
		return nil, false, false
	}
	behind := checkpoint.PackTS(until) > checkpoint.PackTS(got.ts)
	if behind && !r.windowCheckable(ctx, got.ts, until) {
		return nil, false, false
	}
	raw, err := bson.Marshal(filter)
	if err != nil {
		return nil, false, false
	}
	db, coll := splitNS(ns)
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var tc *tailCheck
	if behind {
		tc = r.startTailCheck(cctx, ns, got.ts, until)
	}
	cur, err := r.cold.Database(db).Collection(coll).Find(cctx, liveOnly(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: raw}),
		options.Find().SetProjection(proj).SetBatchSize(10000).SetLimit(livecache.MaxGroupDocs+1))
	if err != nil {
		return nil, false, false
	}
	var archived []bson.Raw
	for cur.Next(cctx) {
		// Bounded as it is read. The fast tier's half stops at the same count
		// and the fill refuses past it, but this half used to read every
		// document the filter took first: a grouping with no $match over a
		// 200 million document archive held it all in memory to be refused.
		archived = append(archived, append(bson.Raw(nil), cur.Current...))
		if len(archived) > livecache.MaxGroupDocs {
			// Returned rather than refused: more distinct documents than an
			// entry remembers is a fill the cache gives up on for a while
			// (see oversizeRetry), where a refusal is one it asks for again
			// in seconds. None of them is installed, so the window check
			// below is not needed.
			_ = cur.Close(cctx)
			return archived, false, true
		}
	}
	cerr := cur.Err()
	_ = cur.Close(cctx)
	if cerr != nil {
		return nil, false, false
	}
	if behind && len(archived) > 0 {
		ids := make(bson.A, 0, len(archived))
		for _, d := range archived {
			id, err := d.LookupErr("_id")
			if err != nil {
				return nil, false, false
			}
			ids = append(ids, id)
		}
		if touched, err := r.oplogTouchedWith(ctx, tc, ns, got.ts, until, ids, false); err != nil || touched {
			return nil, false, false
		}
	}
	return archived, false, true
}

// fastTierHoldsAll reports whether every document filter takes on a tiered
// namespace is one the fast tier claims to hold: the filter bounds the age
// field from below at or after the claim's start. A filter it cannot read, or
// a claim it cannot read, is not.
func (r *Router) fastTierHoldsAll(ctx context.Context, ns string, filter bson.D) bool {
	af, aok := r.ageFieldOf(ns)
	if !aok {
		return false
	}
	raw, err := bson.Marshal(filter)
	if err != nil {
		return false
	}
	bound, ok := lowerTimeBound(raw, af, aok)
	if !ok {
		return false
	}
	mark, known := r.completeness(ctx, ns)
	return known && mark.Complete(bound)
}
