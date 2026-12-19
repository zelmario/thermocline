package livecache

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"

	"github.com/zelmario/thermocline/internal/primarywatch"
)

// fillWindow is how much more than a request an entry is filled with, so the
// next page and a few deletions are still answerable.
const fillWindow = 50

// Cache holds the views. One goroutine, the applier, changes entries; readers
// take the lock only to look.
type Cache struct {
	// primary bounds the change stream. See WatchPrimary. Nil bounds nothing.
	primary *primarywatch.Watch
	mu      sync.Mutex

	maxBytes int
	bytes    int
	lru      *list.List

	entries map[string]*entry
	// groups holds the entries of shapes with a range, by group key, so a
	// document's values find every entry it may belong to. See groupKey.
	groups map[string]map[*entry]struct{}
	// counts holds each namespace's count entries, the ones a delete drops,
	// so it does not look through every entry: tc-myr, 1ms per delete at
	// 20,000 entries and 20ms at 100,000, under the lock every read takes,
	// evictions included.
	counts map[string]map[*entry]struct{}
	// shapes are every shape asked for, per namespace, which is what an
	// incoming change is applied against.
	shapes map[string]map[string]*shape
	// rev names the list entries each document is in, by revKey: the
	// namespace and the document's key. By the key alone, _id 5 of one
	// collection was _id 5 of every other, and a change to it in one was
	// applied to the lists of all of them.
	rev map[string]map[*entry]struct{}
	// refused are shapes a document showed could not be answered exactly: an
	// array or a missing value where the shape needs a single one.
	refused map[string]bool
	// refusedNS are namespaces never to answer, such as one with a collation.
	refusedNS map[string]bool

	// applied is how far the change stream has been applied, and pending are
	// the writes this router acknowledged per namespace that it has not yet
	// applied, oldest first. A namespace is served while none of them is older
	// than maxStale. See fresh.
	applied bson.Timestamp
	// closed is how far every event is known applied, which trails applied
	// by the events that share its cluster time. A transaction, and on 8.0 a
	// batched write, puts many events at one time, and the first of them set
	// applied: a write noted at that time was then taken as applied with the
	// rest still to come, and a count read right after an insertMany was
	// short. A later event, the end of a batch or an empty poll closes it.
	closed bson.Timestamp
	// openNS are the namespaces the open group, the events at applied while
	// it is after closed, has changed so far. Only their answers can show
	// part of it: a namespace the group has not reached yet still stands
	// where it stood at closed.
	openNS  map[string]bool
	pending map[string][]pendingWrite
	// pendingDB is the same for writes naming a whole database.
	pendingDB map[string][]pendingWrite
	// Writes classified finer than a namespace, see NoteWrites. pendingEntry
	// holds an entry by its key, pendingDoc every entry holding a document by
	// ns and _id, pendingCount every count of a namespace. classified is
	// every classified write per namespace, which an entry installed after
	// the write inherits. sweeps counts calls to Advance between clean-ups of
	// queues nobody looked at.
	pendingEntry, pendingDoc, pendingCount, classified map[string][]pendingWrite
	// pendingShape holds every entry of a shape that filters or sorts by a
	// field a write by _id changed, by shapeKey. See NoteWrites.
	pendingShape map[string][]pendingWrite
	sweeps       int
	// maxStale is how long an acknowledged write may go unapplied while the
	// cache still answers. Zero is read-your-writes. See SetMaxStaleness.
	maxStale time.Duration
	// now is the clock, replaceable in tests.
	now func() time.Time
	// fillDelay holds every fill this long after its read, so a test can
	// widen the window in which changes arrive between a fill's position and
	// its install. Zero outside tests.
	fillDelay time.Duration

	// readers are the users mongod has let read each namespace lately. See
	// Allowed.
	readers map[string]map[string]time.Time

	fillq   chan Query
	filling map[string]bool
	// unprovenAt are tiered entries a fill could not prove, by when, so the
	// same miss does not cost a second read of the fast tier every time.
	unprovenAt map[string]time.Time
	// failedAt are entries whose last fill failed, with why, for State.
	failedAt map[string]fillFailure
	// missedOnce are tiered entries missed once, by when. See admitTiered.
	missedOnce map[string]time.Time
	// oversizeAt are entries whose fill read more documents than an entry
	// remembers, by when. See oversizeRetry.
	oversizeAt map[string]time.Time
	// use counts lookups and hits per shape, and when a shape rests. See rest.
	use map[string]*shapeUse
	// plainNS says, per namespace, that it has no default collation and is not
	// a view. Read and written by the fill workers, under plainMu.
	plainMu sync.Mutex
	plainNS map[string]bool
	// plainGen counts what forgetPlain and Reset forgot, so a listing that a
	// drop overtook does not store its answer. See plain.
	plainGen uint64

	// tiered says a namespace is tiered, and prove how much of the fast tier's
	// answer for one is the whole answer's. See Tiers.
	tiered  func(ns string) bool
	prove   ProveFunc
	merge   MergeFunc
	archive ArchiveFunc
	// pointReads takes reads of one tiered _id alone. See Passes.
	pointReads bool

	Hits, Misses, Behind, Fills, Dropped, Refusals, Unproven atomic.Int64
	// Rests counts shapes put to rest, Rested the fills a resting shape did
	// not ask for. See rest.
	Rests, Rested atomic.Int64
	// Passed counts reads Passes left to mongod.
	Passed atomic.Int64
}

// ProveFunc reports how many of docs, the head of the fast tier's answer to a
// query on a tiered namespace sorted by sort, are certainly the head of the
// answer over both tiers. Zero proves nothing. until is when what the proof
// rested on is to be asked again, zero for no such time; an entry it proves is
// kept no longer. See tieredTTL.
type ProveFunc func(ctx context.Context, ns string, sort []SortKey, docs []bson.Raw) (n int, until time.Time)

// MergeFunc completes what the fast tier's answer does not prove: fast is the
// fast tier's head of the answer to a query on a tiered namespace, eq its
// filter and sort its sort, and it returns the head of the answer over both
// tiers, at most window long. ok false means it cannot be told now. at is the
// position fast was read at, so a write the fast tier's snapshot already
// reflects is one the archive's answer is checked against too.
type MergeFunc func(ctx context.Context, ns string, at bson.Timestamp, eq bson.D, sort []SortKey, fast []bson.Raw, window int) (docs []bson.Raw, ok bool)

// Tiers lets the cache hold tiered namespaces. Called before Run.
//
// A tiered namespace differs in two ways, and both come from the fast tier
// holding only part of it. An entry is filled with only what prove says the
// fast tier's answer settles, which for a sorted list is the router's own
// newest-first proof, and for an _id is the document being there. And a
// document leaving the fast tier is not known to have gone: an eviction is a
// delete on its change stream, of a document that still exists. So every entry
// holding a document that leaves is dropped, rather than the document being
// taken out of it.
//
// A document arriving needs nothing: a copy-up inserts a document's real state,
// and state is what is applied.
func (c *Cache) Tiers(tiered func(ns string) bool, prove ProveFunc, merge MergeFunc) {
	c.tiered, c.prove, c.merge = tiered, prove, merge
}

// ArchiveFunc reads, for a grouping on a tiered namespace, the documents of
// the archive that filter takes, live ones only, with only proj's fields. ok
// false means it cannot be told now: the archive's answer could hold a copy
// the fast tier has since changed or deleted. at is the position the fast
// tier's half was read at, as for MergeFunc.
//
// fastOnly says the archive was not read because the filter lies inside the
// fast tier's claim, so the entry is right only while the claim still covers
// it. See Position.FastOnly.
type ArchiveFunc func(ctx context.Context, ns string, at bson.Timestamp, filter, proj bson.D) (docs []bson.Raw, fastOnly, ok bool)

// GroupArchive lets groupings on tiered namespaces be filled. Called before
// Run. See readGroup.
func (c *Cache) GroupArchive(f ArchiveFunc) { c.archive = f }

func (c *Cache) isTiered(ns string) bool {
	return c.tiered != nil && c.tiered(ns)
}

// TakeTieredPointReads makes the cache take a find of one _id alone on a
// tiered namespace, which Passes otherwise leaves to mongod. Called before Run.
func (c *Cache) TakeTieredPointReads(on bool) { c.pointReads = on }

// Passes says q is a read the cache leaves to mongod without looking: a find
// of one _id alone on a tiered namespace. It counts the ones it passes.
//
// Such a read costs mongod one lookup in the _id index, which is about what
// the cache spends to miss it: parsing the command, its lock, its maps. A hit
// saves little, and a fill is a read of the fast tier the client did not ask
// for. On plgm's reads by _id, 95% of them in the last 30 days and the newest
// asked most, the cache answered 16% of them and the proxy did 6 to 13% fewer
// operations a second with it on than off, on 128 and 256 workers. The same
// _id inside a larger filter, or in an $in, is still taken.
func (c *Cache) Passes(q Query) bool {
	if !c.pointRead(q) {
		return false
	}
	c.Passed.Add(1)
	return true
}

// PassesFind is Passes for a find, read from the command's bytes before it is
// parsed: a filter of one element, _id, whose value is not a document. Parsed,
// such a filter is an equality on _id alone or is not understood, and either
// way the cache does not answer it. Parsing it to find that out cost 4% of
// the proxy's CPU on plgm's reads by _id, more than the cache's whole stream.
func (c *Cache) PassesFind(ns string, cmd bson.Raw) bool {
	if c.pointReads || !c.isTiered(ns) {
		return false
	}
	v, err := cmd.LookupErr("filter")
	if err != nil {
		return false
	}
	f, ok := v.DocumentOK()
	if !ok {
		return false
	}
	first, err := bsoncore.Document(f).IndexErr(0)
	if err != nil || first.Key() != "_id" || first.Value().Type == bsoncore.TypeEmbeddedDocument {
		return false
	}
	if _, err := bsoncore.Document(f).IndexErr(1); err == nil {
		return false
	}
	c.Passed.Add(1)
	return true
}

func (c *Cache) pointRead(q Query) bool {
	return !c.pointReads && q.Kind == KindFind && len(q.Eq) == 1 && q.Eq[0].Field == "_id" &&
		len(q.Ranges) == 0 && len(q.In) == 0 && c.isTiered(q.NS)
}

type shape struct {
	id     string
	kind   Kind
	ns     string
	fields []string
	// rng are the shape's range fields and operators, the bounds being each
	// entry's own.
	rng []RangePred
	// in says the shape filters _id by $in, the values being each entry's
	// own. Its entries are grouped as a range's are. See candidates.
	in   bool
	sort []SortKey
	// group is the grouping of a KindGroup shape.
	group *GroupSpec
	// proj is the projection every query of the shape asks for, which is
	// what its entries keep of a document. See trimDoc.
	proj Projection
}

// trimDoc is what an entry of a shape keeps of a document: what its projection
// leaves, and always _id and the fields the shape filters and sorts by, which
// applying a change reads. Every entry used to keep the whole document, so a
// customer's order history held each order's 800 byte note that the query
// projected away, and 256 MB held a fraction of the entries it could.
func trimDoc(sh *shape, d bson.Raw) bson.Raw {
	if !sh.proj.Set {
		return d
	}
	elems, err := d.Elements()
	if err != nil {
		return d
	}
	keep := func(k string) bool {
		if k == "_id" {
			return true
		}
		for _, f := range sh.fields {
			if f == k {
				return true
			}
		}
		for _, r := range sh.rng {
			if r.Field == k {
				return true
			}
		}
		for _, s := range sh.sort {
			if s.Field == k {
				return true
			}
		}
		if sh.proj.Include {
			return sh.proj.Fields[k]
		}
		return !sh.proj.Fields[k]
	}
	all := true
	for _, e := range elems {
		if !keep(e.Key()) {
			all = false
			break
		}
	}
	if all {
		return d
	}
	out := make([]byte, 4, len(d))
	for _, e := range elems {
		if keep(e.Key()) {
			out = append(out, e...)
		}
	}
	out = append(out, 0)
	binary.LittleEndian.PutUint32(out[:4], uint32(len(out)))
	return out
}

// memberSpec is a count on a tiered namespace kept as a grouping under one
// constant: the documents counted are remembered, so the count is how many
// there are. A number alone cannot be kept there. A copy-up is an insert of a
// document already counted, in the archive, and an eviction is a delete of
// one that still exists; with the members known the first changes nothing,
// and the second drops the entry, as it does every tiered entry holding the
// document. See Tiers.
var memberSpec = &GroupSpec{
	ID:   groupExpr{kind: exprConst, konst: bson.RawValue{Type: bson.TypeInt32, Value: []byte{1, 0, 0, 0}}},
	Accs: []accSpec{{Name: "n", count: true}},
}

// countOf is a count entry's answer.
func (e *entry) countOf() int64 {
	if e.grp != nil {
		return int64(len(e.grp.byDoc))
	}
	return e.n
}

type entry struct {
	key   string
	shape *shape
	// group is the entry's group key, and bounds its range, for a shape with
	// one. See groupKey.
	group  string
	bounds []RangePred
	// in is the entry's _id $in as a set of keys, nil for a shape without
	// one. A document belongs to the entry only if its _id is in it.
	in map[string]bool
	// grp is a grouped entry's documents and totals. See group.go.
	grp *groupState
	// docs is the sorted head of the list, complete says it is the whole of
	// it. For a count, n is the count.
	docs     []doc
	complete bool
	n        int64
	bytes    int
	el       *list.Element
	// expires is when an entry on a tiered namespace is asked for again. See
	// tieredTTL.
	expires time.Time
	// from is the position the entry was read at. Everything at or before it
	// is in what was read, so an insert there is not counted again. See Apply.
	from bson.Timestamp
	// merged: the fill took the archive's head as well. See Position.
	merged bool
	// fastOnly: filled from the fast tier alone. See Position.FastOnly.
	fastOnly bool
}

// tieredTTL is how long an entry on a tiered namespace is kept before it is
// filled again.
//
// What made it exact when filled can change where the stream does not see:
// the archive. The proof rests on the bracket of ages the archive holds, which
// the router asks again at most a minute later (bracketRecheckSafe), and a
// merge rests on the archive's head. testbson writes a Timestamp age into the
// archive, which sorts above every Date: the router caught up within its
// minute, and the cache, asked once, would have kept the old newest three for
// good. Found by the router's verify mode. Bounded now, at ten seconds past
// the router's own minute at worst, for one fill per entry per ten seconds.
const tieredTTL = 10 * time.Second

type doc struct {
	id  string
	raw bson.Raw
}

// New makes an empty cache bounded to maxBytes of documents.
func New(maxBytes int) *Cache {
	return &Cache{
		maxBytes:     maxBytes,
		lru:          list.New(),
		entries:      map[string]*entry{},
		counts:       map[string]map[*entry]struct{}{},
		groups:       map[string]map[*entry]struct{}{},
		shapes:       map[string]map[string]*shape{},
		rev:          map[string]map[*entry]struct{}{},
		refused:      map[string]bool{},
		refusedNS:    map[string]bool{},
		openNS:       map[string]bool{},
		pending:      map[string][]pendingWrite{},
		pendingDB:    map[string][]pendingWrite{},
		pendingEntry: map[string][]pendingWrite{},
		pendingDoc:   map[string][]pendingWrite{},
		pendingCount: map[string][]pendingWrite{},
		pendingShape: map[string][]pendingWrite{},
		classified:   map[string][]pendingWrite{},
		now:          time.Now,
		readers:      map[string]map[string]time.Time{},
		fillq:        make(chan Query, 1024),
		filling:      map[string]bool{},
		unprovenAt:   map[string]time.Time{},
		failedAt:     map[string]fillFailure{},
		missedOnce:   map[string]time.Time{},
		oversizeAt:   map[string]time.Time{},
		use:          map[string]*shapeUse{},
		plainNS:      map[string]bool{},
	}
}

// unprovenRetry is how long a tiered entry the fast tier could not prove is not
// asked for again. The fast tier gains what would prove it only as documents
// are written or warmed, which is slow next to how often a page is asked for.
const unprovenRetry = 5 * time.Second

// oversizeRetry is how long an entry whose $match took more than MaxGroupDocs
// documents is not filled again. Such a fill reads that many documents from
// the fast tier, and on a tiered namespace as many again from the archive,
// before it gives up, and every second miss asked for it again: a count of a
// large tiered collection would have cost two 200,000 document reads a
// minute for nothing. A collection rarely shrinks below the bound in minutes.
const oversizeRetry = 10 * time.Minute

// maxUnproven bounds what is remembered of unproven fills.
const maxUnproven = 100000

// readerTTL is how long a user mongod let read a namespace is trusted to still
// be allowed to. Revoking access takes effect here within it.
const readerTTL = time.Minute

// Allowed reports whether user has recently been let read ns by mongod. With
// authentication proxied, mongod decides who may read what, and an answer from
// memory skips mongod; so it is given only to somebody mongod has said yes to.
func (c *Cache) Allowed(ns, user string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, ok := c.readers[ns][user]
	return ok && time.Since(at) < readerTTL
}

// Proved records that mongod answered user's read of ns.
func (c *Cache) Proved(ns, user string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.readers[ns]
	if m == nil {
		m = map[string]time.Time{}
		c.readers[ns] = m
	}
	m[user] = time.Now()
}

// pendingWrite is one acknowledged write not yet applied: its position, and
// when it was acknowledged.
type pendingWrite struct {
	ts bson.Timestamp
	at time.Time
}

// maxPending bounds the writes remembered per namespace. Past it the two
// oldest are merged, which keeps the earlier time and the later position, so
// the merged write is waited for sooner and for longer: stricter, never laxer.
const maxPending = 4096

// SetMaxStaleness sets how long a write this router acknowledged may go
// unapplied while the cache still answers its namespace. Called before Run.
//
// Zero, the default, is read-your-writes: after a write to a namespace, every
// read of it goes to mongod until the change stream has applied the write. On
// a namespace written all the time that is every read, which is what measuring
// a store found: 1.68 million reads held for the stream against 196,000
// answered. A bound is what ReadySet offers, and less than it promises, since
// ReadySet's answers lag its replication stream by however long that takes:
// here an answer may miss a write, but never one acknowledged more than d ago.
func (c *Cache) SetMaxStaleness(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maxStale = d
}

// NoteWrite records that this router acknowledged a write to ns at or before
// at. Until the change stream is applied that far, ns is answered by mongod
// once the write is older than the staleness bound, and at once with no bound,
// so a client reads what it has just written. See SetMaxStaleness.
func (c *Cache) NoteWrite(ns string, at bson.Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending[ns] = c.noteWrite(c.pending[ns], at)
}

// allKey is the pendingDB key for a write that may have touched anything.
const allKey = "\x00all"

// NoteWriteAll is NoteWrite for a write that may have touched any namespace:
// a transaction's commit. Its statements were noted as they were acknowledged,
// at times before the commit, and the stream carries their changes at the
// commit's time, so an event between the two could pass those marks while the
// transaction was still unapplied. The commit's reply names no namespace, so
// it holds every one.
func (c *Cache) NoteWriteAll(at bson.Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pendingDB[allKey] = c.noteWrite(c.pendingDB[allKey], at)
}

// NoteWriteDB is NoteWrite for a write whose namespace is a whole database.
func (c *Cache) NoteWriteDB(db string, at bson.Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pendingDB[db] = c.noteWrite(c.pendingDB[db], at)
}

// WriteNote is what a write could have changed in one namespace, as far as the
// command says. Whole means anything in it; otherwise IDs are the documents it
// named by _id, Fields the top-level fields an update set or removed (nil for a
// delete), and Docs the documents an insert added.
type WriteNote struct {
	NS     string
	Whole  bool
	IDs    []bson.RawValue
	Fields []string
	Docs   []bson.Raw
}

// NoteWrites records writes this router acknowledged at or before at, held
// back from only what each can have changed.
//
// A write used to hold its whole namespace until the stream had applied it.
// On a shop every checkout changes a product's stock, so every product page
// waited on every checkout. A write that names its documents can be held to
// them: an update or delete by _id holds the entries holding that document,
// unless it changes a field some cached query filters or sorts by, which can
// move the document into entries that do not hold it yet; an insert holds the
// entries its document belongs in. Counts of a namespace are held by any
// delete or update, which they cannot see by document. Anything else holds the
// namespace, as before.
//
// An entry filled after the write was noted holds none of this, so it inherits
// every classified write of its namespace newer than the position it was read
// at. See installAt.
func (c *Cache) NoteWrites(notes []WriteNote, at bson.Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range notes {
		// A note that names no document cannot be placed: an updateMany by
		// another field changes documents nobody listed. Held per document,
		// it was held against none, and a grouping over the field it set was
		// served before the write.
		if n.Whole || (len(n.IDs) == 0 && len(n.Docs) == 0) {
			c.pending[n.NS] = c.noteWrite(c.pending[n.NS], at)
			continue
		}
		// A change to a field a shape filters or sorts by can move the
		// document into entries of that shape that do not hold it yet, so
		// it holds the whole shape. It held the whole namespace: on a store
		// whose back office lists pending orders, every status change held
		// every cached read of orders, and with no staleness bound the live
		// cache answered 36 of 36,000 reads in a run on the Docker test
		// server. Every other entry is held by the documents it holds, as
		// below. tc-2y3.
		//
		// A count or a grouping cannot see its documents one by one, and
		// was held by every write that named one. An update can change one
		// only through a field it filters, groups or accumulates by, so it
		// holds those shapes; a delete still holds every count. On the same
		// store that held every dashboard for every status change.
		shapes := c.shapes[n.NS]
		for _, sh := range shapes {
			if touchesTop(n.Fields, usedFields(sh)) {
				k := shapeKey(sh)
				c.pendingShape[k] = c.noteWrite(c.pendingShape[k], at)
			}
		}
		c.classified[n.NS] = c.noteWrite(c.classified[n.NS], at)
		for _, id := range n.IDs {
			k, ok := idKey(id)
			if !ok {
				c.pending[n.NS] = c.noteWrite(c.pending[n.NS], at)
				break
			}
			dk := n.NS + "\x00" + k
			c.pendingDoc[dk] = c.noteWrite(c.pendingDoc[dk], at)
		}
		// A delete, or an update this cannot read the fields of.
		if len(n.IDs) > 0 && len(n.Fields) == 0 {
			c.pendingCount[n.NS] = c.noteWrite(c.pendingCount[n.NS], at)
		}
		for _, d := range n.Docs {
			for _, sh := range shapes {
				key, ok := c.keyOfQuiet(sh, d)
				if ok {
					c.pendingEntry[key] = c.noteWrite(c.pendingEntry[key], at)
					continue
				}
				// A filtered field present with a value this cannot key, an
				// array or a decimal, still matches entries mongod would put
				// the document in: {tag: ["a", "b"]} is in {tag: "a"}. Noted
				// against nothing, a read right after the insert was answered
				// without it until the stream refused the shape. So the whole
				// namespace waits for the stream instead. A field that is
				// missing puts the document in no entry and needs nothing.
				if c.fieldsPresent(sh, d) {
					c.pending[n.NS] = c.noteWrite(c.pending[n.NS], at)
				}
			}
		}
	}
}

// usedFields are the fields a shape's answer depends on, besides the
// documents it holds: what it filters and sorts by, and for a grouping what
// it unwinds, groups and accumulates by.
func usedFields(sh *shape) []string {
	out := append(append([]string(nil), filterFields(sh)...), sortFields(sh)...)
	if g := sh.group; g != nil {
		if g.Unwind != "" {
			out = append(out, g.Unwind)
		}
		if g.ID.kind != exprConst {
			out = append(out, g.ID.path)
		}
		for _, a := range g.Accs {
			if a.path != "" {
				out = append(out, a.path)
			}
		}
	}
	return out
}

// touchesTop is touches compared by top-level field on both sides, since
// a grouping's paths can be dotted: an update of items.qty touches a sum of
// items.qty, and one of items touches it too.
func touchesTop(updated, fields []string) bool {
	tops := make([]string, len(fields))
	for i, f := range fields {
		tops[i] = topField(f)
	}
	return touches(updated, tops)
}

func topField(f string) string {
	for i := 0; i < len(f); i++ {
		if f[i] == '.' {
			return f[:i]
		}
	}
	return f
}

// shapeKey names a shape in pendingShape.
func shapeKey(sh *shape) string { return sh.ns + "\x00" + sh.id }

// filterFields are the fields a shape filters by, equality and range.
func filterFields(sh *shape) []string {
	if len(sh.rng) == 0 {
		return sh.fields
	}
	out := append([]string(nil), sh.fields...)
	for _, r := range sh.rng {
		out = append(out, r.Field)
	}
	return out
}

func sortFields(sh *shape) []string {
	out := make([]string, len(sh.sort))
	for i, s := range sh.sort {
		out[i] = s.Field
	}
	return out
}

// inherit holds a newly installed entry back by every classified write of its
// namespace later than the position it was read at. Called with mu held.
//
// As one write: the newest position among them and the earliest time. That is
// what all of them together say to fresh, which frees an entry once the stream
// has passed the last of its writes and bounds its staleness from the first,
// and it is the merge noteWrite already makes past maxPending.
//
// Copying them one by one cost every fill the whole namespace's list, up to
// maxPending writes, kept for as long as the stream was behind. Measured on
// staging at 11,000 ops/s with 128 clients: 49,000 entries, 10.6 GB of the
// router's 11.2 GB heap held here, and the router grew from 19 MB to 25 GB in
// three minutes.
func (c *Cache) inherit(e *entry, p0 bson.Timestamp) {
	var held pendingWrite
	found := false
	for _, w := range c.classified[e.shape.ns] {
		if !after(w.ts, p0) || !after(w.ts, c.closed) {
			continue
		}
		if !found {
			held, found = w, true
			continue
		}
		if after(w.ts, held.ts) {
			held.ts = w.ts
		}
		if w.at.Before(held.at) {
			held.at = w.at
		}
	}
	if found {
		c.pendingEntry[e.key] = append(c.pendingEntry[e.key], held)
	}
}

// sweep forgets queues the stream has passed that no Get has looked at since,
// and what Allowed and Apply would otherwise keep for ever. Called with mu
// held, every so often.
//
// readers gained an entry per user per namespace and lost none. Without SCRAM
// the user is the connection, so every connection that ever read a namespace
// stayed, and an application that churns connections grew it without bound.
// shapes gained one per distinct shape, a $limit or a batchSize being part of
// one, and every change event walks a namespace's shapes. A shape no entry uses
// is dropped; the next fill that needs it makes it again.
func (c *Cache) sweep() {
	cut := time.Now().Add(-readerTTL)
	for ns, m := range c.readers {
		for u, at := range m {
			if at.Before(cut) {
				delete(m, u)
			}
		}
		if len(m) == 0 {
			delete(c.readers, ns)
		}
	}
	used := make(map[*shape]bool, len(c.entries))
	for _, e := range c.entries {
		used[e.shape] = true
	}
	for ns, m := range c.shapes {
		for id, sh := range m {
			if !used[sh] {
				delete(m, id)
			}
		}
		if len(m) == 0 {
			delete(c.shapes, ns)
		}
	}

	for _, m := range []map[string][]pendingWrite{c.pendingEntry, c.pendingDoc, c.pendingCount, c.classified, c.pendingShape} {
		for k, q := range m {
			stale := true
			for _, w := range q {
				if after(w.ts, c.closed) {
					stale = false
					break
				}
			}
			if stale {
				delete(m, k)
			}
		}
	}
}

func (c *Cache) noteWrite(q []pendingWrite, ts bson.Timestamp) []pendingWrite {
	if !after(ts, c.closed) {
		return q
	}
	now := c.now()
	// Writes within a millisecond of each other are one: the bound is
	// measured from the earliest, and the position is the newest.
	if n := len(q); n > 0 && now.Sub(q[n-1].at) < time.Millisecond {
		if after(ts, q[n-1].ts) {
			q[n-1].ts = ts
		}
		return q
	}
	q = append(q, pendingWrite{ts: ts, at: now})
	if len(q) > maxPending {
		if after(q[0].ts, q[1].ts) {
			q[1].ts = q[0].ts
		}
		q[1].at = q[0].at
		q = q[1:]
	}
	return q
}

// fresh reports whether a namespace's pending writes allow an answer, and
// forgets those the stream has applied. Called with mu held.
func (c *Cache) fresh(m map[string][]pendingWrite, key string, now time.Time) bool {
	q := m[key]
	i := 0
	// Positions only go up along the queue, but a merge can raise one
	// above its successor's, so this stops at the first unapplied write.
	for i < len(q) && !after(q[i].ts, c.closed) {
		i++
	}
	if i == len(q) {
		delete(m, key)
		return true
	}
	if i > 0 {
		q = q[i:]
		m[key] = q
	}
	return c.maxStale > 0 && now.Sub(q[0].at) < c.maxStale
}

func after(a, b bson.Timestamp) bool {
	return a.T > b.T || (a.T == b.T && a.I > b.I)
}

// entryFresh reports whether the writes classified to an entry let it answer.
// See NoteWrites. Called with mu held.
func (c *Cache) entryFresh(e *entry, q Query, now time.Time) bool {
	if !c.fresh(c.pendingEntry, e.key, now) || !c.fresh(c.pendingShape, shapeKey(e.shape), now) {
		return false
	}
	// An insert is noted against the group, not knowing which bounds hold it.
	if e.group != e.key && !c.fresh(c.pendingEntry, e.group, now) {
		return false
	}
	if e.shape.kind == KindCount || e.shape.kind == KindGroup {
		return c.fresh(c.pendingCount, e.shape.ns, now)
	}
	start, end := q.window(len(e.docs))
	for _, d := range e.docs[start:end] {
		if !c.fresh(c.pendingDoc, e.shape.ns+"\x00"+d.id, now) {
			return false
		}
	}
	return true
}

// Forget drops q's entry, if there is one, so the next ask is a miss and a
// fresh fill.
func (c *Cache) Forget(q Query) {
	key := q.entryKey()
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		c.drop(e)
	}
}

// Get answers q from memory, or reports a miss and asks for a fill.
func (c *Cache) Get(q Query) (bson.Raw, bool) {
	reply, _, ok := c.GetAt(q)
	return reply, ok
}

// Position is where in the stream an answer stands: every event up to Closed
// applied, and some at Applied when a group of events sharing one time has
// been applied in part. An answer equals the database at Closed, or at
// Applied, or it is wrong; verify mode reads mongod at both to tell.
type Position struct {
	Applied, Closed bson.Timestamp
	// From and Merged describe the entry the answer came from, for verify
	// mode's MISMATCH lines: the position its fill read at, and whether the
	// fill merged the archive's head in.
	From   bson.Timestamp
	Merged bool
	// FastOnly: the entry is a grouping on a tiered namespace filled from the
	// fast tier alone, on the fast tier's claim to hold everything its filter
	// takes. The answer is right only while the claim still says so, and a
	// claim can move back without a single document changing, which the
	// stream never shows: the caller asks the claim again before using it,
	// and Forgets the entry when it no longer covers the filter.
	FastOnly bool
}

// GetAt is Get, with the position the answer stands for, read under the same
// lock as the answer itself.
func (c *Cache) GetAt(q Query) (bson.Raw, Position, bool) {
	if c.pointRead(q) {
		return nil, Position{}, false
	}
	key := q.entryKey()
	sid := q.shapeID()
	// Released by hand, so the reply is built outside the lock, and by the
	// defer only if something panics while it is held. A panic here was
	// recovered per connection, and the lock it left held stopped every read
	// on the router.
	c.mu.Lock()
	locked := true
	unlock := func() { locked = false; c.mu.Unlock() }
	defer func() {
		if locked {
			c.mu.Unlock()
		}
	}()
	if c.refusedNS[q.NS] || c.refused[sid] {
		unlock()
		return nil, Position{}, false
	}
	u := c.rest(sid)
	// A grouping on a tiered namespace is filled from both tiers, once the
	// router lets it. See readGroup.
	if c.isTiered(q.NS) && q.Kind != KindFind && c.archive == nil {
		unlock()
		return nil, Position{}, false
	}
	db, _ := splitNS(q.NS)
	now := c.now()
	if !c.fresh(c.pending, q.NS, now) || !c.fresh(c.pendingDB, db, now) || !c.fresh(c.pendingDB, allKey, now) {
		unlock()
		c.Behind.Add(1)
		return nil, Position{}, false
	}
	e, ok := c.entries[key]
	if ok && !e.expires.IsZero() && now.After(e.expires) {
		c.drop(e)
		ok = false
		// An entry that lived to its expiry was asked for, so the doorkeeper's
		// question, whether anybody comes back for it, is answered: the fill
		// this miss asks for goes ahead. Made to wait for a second miss, every
		// tiered report and listing went to mongod for two misses and a fill
		// every tieredTTL, the dashboards a store refreshes most among them.
		c.missedOnce[key] = now
	}
	if ok && q.Kind == KindFind && q.short(e) {
		ok = false
	}
	if !ok {
		unlock()
		c.Misses.Add(1)
		c.requestFill(q, sid)
		return nil, Position{}, false
	}
	if !c.entryFresh(e, q, now) {
		unlock()
		c.Behind.Add(1)
		return nil, Position{}, false
	}
	// Part of a group applied: a transaction, or on 8.0 a batched insert,
	// whose events share one time and which mongod shows all or none of. An
	// answer now could hold half of it, a state no read of mongod returns.
	// The group closes at the next time or the end of the batch, so this
	// refuses only while a batch is being applied, and only the namespaces
	// the group has reached: refusing every one cost 45% of cachestress's
	// hits, where each client writes a collection of its own.
	if after(c.applied, c.closed) && c.openNS[q.NS] {
		unlock()
		c.Behind.Add(1)
		return nil, Position{}, false
	}
	c.lru.MoveToFront(e.el)
	u.hits++
	pos := Position{Applied: c.applied, Closed: c.closed, From: e.from, Merged: e.merged, FastOnly: e.fastOnly}
	var reply bson.Raw
	if q.Kind == KindFind {
		start, end := q.window(len(e.docs))
		out := make([]bson.Raw, 0, end-start)
		size := 0
		for _, d := range e.docs[start:end] {
			out = append(out, d.raw)
			size += len(d.raw)
		}
		if size > maxBatchBytes {
			// mongod ends a first batch at 16MB and leaves the cursor open
			// for the rest, which a reply from here has no cursor for.
			unlock()
			c.Misses.Add(1)
			return nil, Position{}, false
		}
		unlock()
		reply = findReply(q, out)
	} else if e.grp != nil && e.shape.kind == KindGroup {
		out, ok := e.grp.output()
		unlock()
		if !ok {
			// mongod's own answer would depend on an order this does not
			// know. See groupState.output.
			c.Misses.Add(1)
			return nil, Position{}, false
		}
		reply = findReply(q, out)
	} else {
		n := e.countOf()
		unlock()
		reply = countReply(q, n)
	}
	c.Hits.Add(1)
	return reply, pos, true
}

func (c *Cache) requestFill(q Query, sid string) {
	c.mu.Lock()
	key := q.entryKey()
	if c.filling[key] {
		c.mu.Unlock()
		return
	}
	if u := c.use[sid]; u != nil && c.now().Before(u.restUntil) {
		c.mu.Unlock()
		c.Rested.Add(1)
		return
	}
	if at, ok := c.unprovenAt[key]; ok {
		if time.Since(at) < unprovenRetry {
			c.mu.Unlock()
			return
		}
		delete(c.unprovenAt, key)
	}
	if at, ok := c.oversizeAt[key]; ok {
		if c.now().Sub(at) < oversizeRetry {
			c.mu.Unlock()
			return
		}
		delete(c.oversizeAt, key)
	}
	if !c.admitTiered(q, key) {
		c.mu.Unlock()
		return
	}
	c.filling[key] = true
	c.mu.Unlock()
	// Its values point into the client's message, which is reused once the
	// reply is sent, and the fill runs after that.
	q = q.detached()
	select {
	case c.fillq <- q:
	default:
		c.mu.Lock()
		delete(c.filling, key)
		c.mu.Unlock()
	}
}

// shapeUse is how one shape has been asked for since it was last judged.
type shapeUse struct {
	lookups, hits, fills int
	restUntil            time.Time
}

// Rest tuning. A shape is judged every restSample lookups or every
// restFillSample fills; one answered fewer than restHitPermille of its
// lookups, or fewer times than it was filled, is filled for no one for
// restFor, then judged again with fills back on.
const (
	restSample       = 20000
	restFillSample   = 500
	restHitPermille  = 10
	restFor          = 10 * time.Minute
	maxShapesCounted = 10000
)

// rest counts a lookup of shape sid and returns its counts, putting it to rest
// when it is judged and its entries are almost never answered from. Called
// with mu held.
//
// A fill reads the fast tier, and on a tiered namespace may read the archive
// too, and every entry it makes is kept current from the stream and holds
// memory other entries could use. That pays for itself when the entry is asked
// for again. A shape whose every query names a different key never is: YCSB's
// read by _id on staging, 6.4 million lookups in five minutes and 36,000 hits,
// 0.56%, for 206,000 fills. Resting changes no answer. Its entries already
// made still answer and are still kept exact; only new fills stop, and a
// shape that starts to repeat is noticed when it is judged again.
func (c *Cache) rest(sid string) *shapeUse {
	u := c.use[sid]
	if u == nil {
		if len(c.use) >= maxShapesCounted {
			clear(c.use)
		}
		u = &shapeUse{}
		c.use[sid] = u
	}
	u.lookups++
	if u.lookups >= restSample {
		c.judge(u)
	}
	return u
}

// judge puts a shape to rest when its fills did not pay. Called with mu held.
//
// A fill costs what the miss that asked for it did: on a tiered namespace a
// read of both tiers. An entry answered fewer times than its shape was filled
// read more than it saved. On the Docker test server's store, "my orders"
// answered 12% of its lookups, well above restHitPermille, from 7,392 fills
// for 2,635 hits, so the cache added 4,757 reads of both tiers a run, and was
// never rested.
func (c *Cache) judge(u *shapeUse) {
	if !c.now().Before(u.restUntil) &&
		(u.hits*1000 < u.lookups*restHitPermille || u.hits < u.fills) {
		u.restUntil = c.now().Add(restFor)
		c.Rests.Add(1)
	}
	u.lookups, u.hits, u.fills = 0, 0, 0
}

// admitWindow is how soon a tiered entry must be missed again to be filled.
const admitWindow = 2 * time.Minute

// admitTiered says whether a miss on q should fill it, which on a tiered
// namespace waits for the second miss within admitWindow. Called with mu held.
//
// A fill there that the fast tier cannot prove reads the archive, on top of the
// archive read the client's own query already made. On the 200 million order
// adoption, every customer's "my orders" was such a fill and almost none was
// read again inside the entry's life: 25 million customers. The fills took the
// archive's network volume to 98% busy, its reads stalled in steps of 200ms, and
// "my orders" went from a p95 of 14ms alone to 213ms. The fill a second visit
// asks for is one somebody is coming back to. This is TinyLFU's doorkeeper,
// applied only where a fill is expensive: an untiered fill reads the fast tier.
func (c *Cache) admitTiered(q Query, key string) bool {
	if !c.isTiered(q.NS) {
		return true
	}
	now := c.now()
	if at, ok := c.missedOnce[key]; ok && now.Sub(at) < admitWindow {
		delete(c.missedOnce, key)
		return true
	}
	if len(c.missedOnce) >= maxUnproven {
		clear(c.missedOnce)
	}
	c.missedOnce[key] = now
	return false
}

// State says why Get would not answer q now, or "hit" when it would. For the
// router's verify mode, which waits out the states that pass on their own:
// "filling", "behind", "entry behind" and "group open".
func (c *Cache) State(q Query) string {
	key := q.entryKey()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refusedNS[q.NS] || c.refused[q.shapeID()] {
		return "refused"
	}
	db, _ := splitNS(q.NS)
	now := c.now()
	if !c.fresh(c.pending, q.NS, now) || !c.fresh(c.pendingDB, db, now) || !c.fresh(c.pendingDB, allKey, now) {
		return "behind"
	}
	e, ok := c.entries[key]
	if ok && !e.expires.IsZero() && now.After(e.expires) {
		ok = false
	}
	switch {
	case !ok && q.Kind != KindFind && c.isTiered(q.NS) && c.archive == nil:
		return "tiered count"
	case !ok && c.filling[key]:
		return "filling"
	case !ok:
		if _, un := c.unprovenAt[key]; un {
			return "unproven"
		}
		return "no entry"
	case q.Kind == KindFind && q.short(e):
		if c.filling[key] {
			return "filling"
		}
		return "short"
	case !c.entryFresh(e, q, now):
		return "entry behind"
	case after(c.applied, c.closed) && c.openNS[q.NS]:
		return "group open"
	}
	return "hit"
}

// fillFailure is why an entry's last fill failed, and when.
type fillFailure struct {
	why string
	at  time.Time
}

func (c *Cache) failed(q Query, why string, oversize bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.failedAt) >= maxUnproven {
		clear(c.failedAt)
	}
	c.failedAt[q.entryKey()] = fillFailure{why: why, at: time.Now()}
	if oversize {
		if len(c.oversizeAt) >= maxUnproven {
			clear(c.oversizeAt)
		}
		c.oversizeAt[q.entryKey()] = c.now()
	}
}

// FailedSince reports why q's entry's last fill failed, when it failed after
// since.
func (c *Cache) FailedSince(q Query, since time.Time) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f, ok := c.failedAt[q.entryKey()]
	if !ok || f.at.Before(since) {
		return "", false
	}
	return f.why, true
}

// Filling reports whether a fill for q's entry is in flight.
func (c *Cache) Filling(q Query) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.filling[q.entryKey()]
}

// install puts a filled entry in place. Called by the applier only.
func (c *Cache) install(q Query, docs []bson.Raw, complete bool, n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.installLocked(q, docs, complete, n) != nil {
		c.evict()
	}
}

// installLocked is install with mu held, returning the entry, or nil when it
// was not installed. It does not evict, so a caller can bring the entry up to
// date before anything is chosen to go.
func (c *Cache) installLocked(q Query, docs []bson.Raw, complete bool, n int64) *entry {
	return c.link(q, c.build(q, docs, complete, n))
}

// built is an entry made from a fill's documents and not yet in the cache.
// refuse says a document refused the entry's shape, which link applies.
type built struct {
	e      *entry
	refuse bool
}

// build makes the entry a fill's documents describe, and touches nothing the
// cache shares, so it runs without mu.
//
// It used to run under mu, inside installLocked. A grouped entry remembers
// every document its $match takes, and a report over the last two days of a
// store's orders is thousands of them, each decoded for the fields it groups
// and sums. Measured on the box with the shop mix: mu held 120 to 130 ms per
// such fill, and every acknowledged write waits for mu to note itself before
// its reply goes out (see NoteWrites). Insert p99 went from 22 to 55 ms, and
// on staging from 78 to 262 ms, the moment those reports became cacheable.
func (c *Cache) build(q Query, docs []bson.Raw, complete bool, n int64) built {
	sh := newShape(q)
	e := &entry{key: q.entryKey(), shape: sh, complete: complete, n: n, group: q.groupKey(), bounds: q.Ranges, in: inSet(q.In)}
	if sh.kind == KindGroup {
		e.grp = newGroupState(sh.group, len(docs))
	} else if sh.kind == KindCount && c.isTiered(q.NS) {
		e.grp = newGroupState(memberSpec, len(docs))
	} else {
		e.docs = make([]doc, 0, len(docs))
	}
	for _, d := range docs {
		if e.grp != nil {
			id, ok := docKey(d)
			if !ok {
				return built{}
			}
			if !plainOK(q, d) || !e.grp.add(id, d) {
				return built{refuse: true}
			}
			continue
		}
		d = trimDoc(sh, d)
		id, ok := docKey(d)
		if !ok {
			return built{}
		}
		if !fitsSort(sh, e, d) || !plainOK(q, d) {
			return built{refuse: true}
		}
		e.docs = append(e.docs, doc{id: id, raw: d})
		e.bytes += len(d)
	}
	if e.grp != nil {
		e.bytes += e.grp.bytes()
	}
	e.bytes += len(e.key) + 64
	return built{e: e}
}

// link puts a built entry in place, with mu held, and returns it, or nil when
// it was not installed.
func (c *Cache) link(q Query, b built) *entry {
	key := q.entryKey()
	delete(c.filling, key)
	delete(c.failedAt, key)
	if c.refusedNS[q.NS] || c.refused[q.shapeID()] {
		return nil
	}
	sh := c.shapeFor(q)
	if old, ok := c.entries[key]; ok {
		c.drop(old)
	}
	if b.refuse {
		c.refuse(sh)
		return nil
	}
	e := b.e
	if e == nil {
		return nil
	}
	e.shape = sh
	if c.isTiered(q.NS) {
		e.expires = c.now().Add(tieredTTL)
	}
	c.entries[key] = e
	if isCount(e) {
		m := c.counts[sh.ns]
		if m == nil {
			m = map[*entry]struct{}{}
			c.counts[sh.ns] = m
		}
		m[e] = struct{}{}
	}
	if e.grp != nil {
		for id := range e.grp.byDoc {
			c.addRev(id, e)
		}
	}
	if len(sh.rng) > 0 || sh.in {
		g := c.groups[e.group]
		if g == nil {
			g = map[*entry]struct{}{}
			c.groups[e.group] = g
		}
		g[e] = struct{}{}
	}
	for _, d := range e.docs {
		c.addRev(d.id, e)
	}
	e.el = c.lru.PushFront(e)
	c.bytes += e.bytes
	c.Fills.Add(1)
	if u := c.use[q.shapeID()]; u != nil {
		u.fills++
		if u.fills >= restFillSample {
			c.judge(u)
		}
	}
	return e
}

func (c *Cache) shapeFor(q Query) *shape {
	id := q.shapeID()
	m := c.shapes[q.NS]
	if m == nil {
		m = map[string]*shape{}
		c.shapes[q.NS] = m
	}
	if s, ok := m[id]; ok {
		return s
	}
	s := newShape(q)
	m[id] = s
	return s
}

// newShape is the shape q is read under, not yet known to the cache.
func newShape(q Query) *shape {
	s := &shape{id: q.shapeID(), kind: q.Kind, ns: q.NS, sort: q.Sort, proj: q.Proj, group: q.Group}
	if s.kind == KindCountAgg {
		s.kind = KindCount
	}
	for _, p := range q.Eq {
		s.fields = append(s.fields, p.Field)
	}
	for _, r := range q.Ranges {
		s.rng = append(s.rng, RangePred{Field: r.Field, Op: r.Op})
	}
	s.in = len(q.In) > 0
	return s
}

// fits checks a document against what a shape needs to answer exactly: a
// sortable value for each sort field, of the same bracket as the entry already
// holds. A document that does not fit refuses the shape, and everything held
// under it goes: an order across types, or for a missing field, is one this
// does not reproduce.
func (c *Cache) fits(sh *shape, e *entry, d bson.Raw) bool {
	if !fitsSort(sh, e, d) {
		c.refuse(sh)
		return false
	}
	return true
}

// fitsSort is fits without the refusal, for an entry not yet in the cache.
func fitsSort(sh *shape, e *entry, d bson.Raw) bool {
	for _, s := range sh.sort {
		v, err := d.LookupErr(s.Field)
		if err != nil || bracket(v) == "" {
			return false
		}
		if len(e.docs) > 0 && bracket(e.docs[0].raw.Lookup(s.Field)) != bracket(v) {
			return false
		}
	}
	return true
}

// plainOK checks that a document mongod returned for a filter holds the
// filtered value itself. One that matched through an array element, which is
// how {tag: "a"} matches {tag: ["a", "b"]}, refuses the shape: build reports
// it and link refuses.
func plainOK(q Query, d bson.Raw) bool {
	for _, p := range q.Eq {
		v, err := d.LookupErr(p.Field)
		if err != nil {
			return false
		}
		if k, ok := valueKey(v); !ok || k != p.key {
			return false
		}
	}
	for _, r := range q.Ranges {
		v, err := d.LookupErr(r.Field)
		if err != nil {
			return false
		}
		if _, ok := valueKey(v); !ok || !r.inRange(v) {
			return false
		}
	}
	if len(q.In) > 0 {
		k, ok := valueKey(d.Lookup("_id"))
		if !ok || !inSet(q.In)[k] {
			return false
		}
	}
	return true
}

// rangeValues are a document's values for a shape's range fields, in the
// order of its bounds, with Type 0 for a missing field, which mongod's range
// never matches. ok false means a value this cannot judge, an array above all,
// and the shape is refused, as keyOf refuses it for an equality. Read once per
// change and shape, not once per entry: see compareNumbers.
func (c *Cache) rangeValues(sh *shape, d bson.Raw) ([]bson.RawValue, bool) {
	out := make([]bson.RawValue, len(sh.rng))
	for i, r := range sh.rng {
		v, err := d.LookupErr(r.Field)
		if err != nil {
			continue
		}
		if bracket(v) == "" {
			c.refuse(sh)
			return nil, false
		}
		out[i] = v
	}
	return out, true
}

// inBounds says whether values, from rangeValues, satisfy an entry's range.
func inBounds(bounds []RangePred, values []bson.RawValue) bool {
	for i, r := range bounds {
		if values[i].Type == 0 || !r.inRange(values[i]) {
			return false
		}
	}
	return true
}

// candidates are the entries a document whose values give key may belong to
// under a shape. Called with mu held.
func (c *Cache) candidates(sh *shape, key string) []*entry {
	if len(sh.rng) == 0 && !sh.in {
		if e, ok := c.entries[key]; ok {
			return []*entry{e}
		}
		return nil
	}
	g := c.groups[key]
	out := make([]*entry, 0, len(g))
	for e := range g {
		out = append(out, e)
	}
	return out
}

func (c *Cache) refuse(sh *shape) {
	if c.refused[sh.id] {
		return
	}
	c.refused[sh.id] = true
	c.Refusals.Add(1)
	for _, e := range c.entries {
		if e.shape == sh {
			c.drop(e)
		}
	}
}

// RefuseNS stops answering a namespace at all, as for one with a collation.
func (c *Cache) RefuseNS(ns string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refusedNS[ns] = true
	c.dropNS(ns)
}

// revKey is a document's key in rev: its namespace and its docKey.
func revKey(ns, id string) string { return ns + "\x00" + id }

func (c *Cache) addRev(id string, e *entry) {
	k := revKey(e.shape.ns, id)
	m := c.rev[k]
	if m == nil {
		m = map[*entry]struct{}{}
		c.rev[k] = m
	}
	m[e] = struct{}{}
}

func (c *Cache) delRev(id string, e *entry) {
	k := revKey(e.shape.ns, id)
	if m := c.rev[k]; m != nil {
		delete(m, e)
		if len(m) == 0 {
			delete(c.rev, k)
		}
	}
}

func (c *Cache) drop(e *entry) {
	if _, ok := c.entries[e.key]; !ok {
		return
	}
	delete(c.entries, e.key)
	if m := c.counts[e.shape.ns]; m != nil {
		delete(m, e)
		if len(m) == 0 {
			delete(c.counts, e.shape.ns)
		}
	}
	if g := c.groups[e.group]; g != nil {
		delete(g, e)
		if len(g) == 0 {
			delete(c.groups, e.group)
		}
	}
	for _, d := range e.docs {
		c.delRev(d.id, e)
	}
	if e.grp != nil {
		for id := range e.grp.byDoc {
			c.delRev(id, e)
		}
	}
	if e.el != nil {
		c.lru.Remove(e.el)
	}
	c.bytes -= e.bytes
	c.Dropped.Add(1)
}

func (c *Cache) dropNS(ns string) {
	for _, e := range c.entries {
		if e.shape.ns == ns {
			c.drop(e)
		}
	}
}

func (c *Cache) dropCounts(ns string) {
	for e := range c.counts[ns] {
		c.drop(e)
	}
}

// isCount says e is a count a delete has to drop: a number, not a grouping,
// which keeps its documents and takes a delete down itself.
func isCount(e *entry) bool { return e.shape.kind == KindCount && e.grp == nil }

func (c *Cache) evict() {
	for c.bytes > c.maxBytes && c.lru.Len() > 0 {
		c.drop(c.lru.Back().Value.(*entry))
	}
}

// Change is one document's new state, from the change stream.
type Change struct {
	NS string
	// Op is insert, update, replace or delete.
	Op string
	// ID is the document's _id, and Doc its full new state, nil for a delete
	// or for an update whose document no longer exists.
	ID  bson.RawValue
	Doc bson.Raw
	// Updated names the fields an update set or removed.
	Updated []string
	At      bson.Timestamp
}

// Apply brings every entry of the change's namespace up to date with it.
//
// It sets the document's state rather than applying a difference, which is
// what lets a fill race the stream: an entry filled from a read that already
// saw a change, and then handed that change again, ends up the same. A
// document is taken out of every list it was in and put back where its new
// values place it, so a price change moves it within a listing and a category
// change moves it to another.
func (c *Cache) Apply(ch Change) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sawLocked(ch.At)
	c.openNS[ch.NS] = true
	shapes := c.shapes[ch.NS]
	if len(shapes) == 0 {
		return
	}
	id, ok := idKey(ch.ID)
	if !ok {
		c.dropNS(ch.NS)
		return
	}
	// Out of every list it was in. On a tiered namespace a document that left
	// may only have been evicted, so the lists holding it go. See Tiers.
	tiered := c.isTiered(ch.NS)
	// A list with no sort, or one whose sort can tie, is in an order mongod's
	// plan decides: record id order under a collection scan, index order
	// under an index scan. Taken out and put back, an updated document went
	// after its equals, so find({status: "new"}).limit(10) returned documents
	// 2 to 11 after an update to the first, where mongod still returns 1 to
	// 10; kept where it stood, it stayed first where an index on {status,
	// priority} had moved it. Neither guess is mongod's, so such a list goes
	// when a member changes and is read again. A list sorted to the end, by
	// _id last, has the one order mongod gives it, and a member whose sort
	// fields did not change is replaced where it stands.
	inPlace := map[*entry]bool{}
	for e := range c.rev[revKey(ch.NS, id)] {
		if tiered && ch.Doc == nil {
			c.drop(e)
			continue
		}
		if ch.Doc != nil && planOrdered(e, id, ch.Doc) {
			c.drop(e)
			continue
		}
		if c.replaceInPlace(e, id, ch.Doc) {
			inPlace[e] = true
			continue
		}
		c.removeDoc(e, id)
	}
	// Counts cannot be taken down without knowing what the document held
	// before, which a delete or a replace does not say. An update that did
	// not touch a counted field leaves every count as it was.
	switch ch.Op {
	case "delete", "replace":
		c.dropCounts(ch.NS)
	case "update":
		for _, sh := range shapes {
			if sh.kind == KindCount && touches(ch.Updated, filterFields(sh)) {
				for e := range c.counts[ch.NS] {
					if e.shape == sh {
						c.drop(e)
					}
				}
			}
		}
	}
	if ch.Doc == nil {
		return
	}
	// The document's _id as an $in's set holds it. One valueKey refuses is
	// in no set, since every value of one is a value valueKey takes.
	idk, _ := valueKey(ch.ID)
	for _, sh := range shapes {
		key, ok := c.keyOf(sh, ch.Doc)
		if !ok {
			continue
		}
		values, ok := c.rangeValues(sh, ch.Doc)
		if !ok {
			continue
		}
		for _, e := range c.candidates(sh, key) {
			if _, live := c.entries[e.key]; !live {
				// Refused, and so dropped, by an earlier candidate.
				break
			}
			if inPlace[e] {
				continue
			}
			if !inBounds(e.bounds, values) {
				continue
			}
			if e.in != nil && (idk == "" || !e.in[idk]) {
				continue
			}
			if sh.kind == KindCount && e.grp == nil {
				// Not an insert the read already counted. A fill reads at the
				// stream's position, and when that falls among the events of
				// one commit the read holds all of them while the stream has
				// applied only some: each one after that was counted twice,
				// and a count read after an insertMany came back too high.
				if ch.Op == "insert" && after(ch.At, e.from) {
					e.n++
				}
				continue
			}
			if e.grp != nil {
				if !c.addToGroup(sh, e, id, ch.Doc) {
					break
				}
				continue
			}
			if !c.fits(sh, e, ch.Doc) {
				break
			}
			// Where a new member goes in an order mongod's plan decides is
			// mongod's to say. See planOrdered.
			if planOrdered(e, id, ch.Doc) {
				c.drop(e)
				continue
			}
			c.insertDoc(e, doc{id: id, raw: trimDoc(sh, ch.Doc)})
		}
	}
	c.evict()
}

func touches(updated, fields []string) bool {
	for _, u := range updated {
		top := u
		for i := 0; i < len(u); i++ {
			if u[i] == '.' {
				top = u[:i]
				break
			}
		}
		for _, f := range fields {
			if f == top {
				return true
			}
		}
	}
	return false
}

// keyOf is the entry a document belongs to under a shape, if it has a single
// value this can compare in every filtered field. A field holding an array, a
// document or null refuses the shape: MongoDB's equality would match it in ways
// this does not reproduce. A missing field just means it is in no entry.
func (c *Cache) keyOf(sh *shape, d bson.Raw) (string, bool) {
	keys := make([]string, 0, len(sh.fields))
	for _, f := range sh.fields {
		v, err := d.LookupErr(f)
		if err != nil {
			return "", false
		}
		k, ok := valueKey(v)
		if !ok {
			c.refuse(sh)
			return "", false
		}
		keys = append(keys, k)
	}
	// Written as Query.groupKey writes it, which this has to equal.
	var b strings.Builder
	b.WriteString(sh.id)
	for _, k := range keys {
		writePart(&b, k)
	}
	return b.String(), true
}

// keyOfQuiet is keyOf without refusing the shape: for a write being noted,
// whose document need not be one the cache would ever hold.
// fieldsPresent reports whether a document carries every field a shape
// filters by for equality, whatever their values.
func (c *Cache) fieldsPresent(sh *shape, d bson.Raw) bool {
	for _, f := range sh.fields {
		if _, err := d.LookupErr(f); err != nil {
			return false
		}
	}
	return true
}

func (c *Cache) keyOfQuiet(sh *shape, d bson.Raw) (string, bool) {
	keys := make([]string, 0, len(sh.fields))
	for _, f := range sh.fields {
		v, err := d.LookupErr(f)
		if err != nil {
			return "", false
		}
		k, ok := valueKey(v)
		if !ok {
			return "", false
		}
		keys = append(keys, k)
	}
	// Written as Query.groupKey writes it, which this has to equal.
	var b strings.Builder
	b.WriteString(sh.id)
	for _, k := range keys {
		writePart(&b, k)
	}
	return b.String(), true
}

// planOrdered reports whether where d goes in a listing is left to mongod's
// plan rather than decided by the sort: the listing has no sort, or d's sort
// fields equal another member's. Ties are ordered by record id under a
// collection scan and by the index's other keys under an index scan, and this
// cannot tell which mongod chose. A sort ending in _id cannot tie.
func planOrdered(e *entry, id string, d bson.Raw) bool {
	sh := e.shape
	if sh.kind != KindFind {
		return false
	}
	// A filter on _id matches one document at most, and one document has one
	// order. A namespace with a collation is refused before an entry exists.
	for _, f := range sh.fields {
		if f == "_id" {
			return false
		}
	}
	if len(sh.sort) == 0 {
		return true
	}
	if sh.sort[len(sh.sort)-1].Field == "_id" {
		return false
	}
	// Past the end of a head that is not the whole list there are documents
	// this does not hold, and one equal to the last member may be among them:
	// with an index on {cat, price, rank} the head A, B under sort price can
	// become A, C when B's rank moves, both B and C at price 2. So a tie with
	// the last member of an incomplete entry is a tie too.
	if !e.complete && len(e.docs) > 0 {
		last := e.docs[len(e.docs)-1]
		if last.id != id {
			edge := true
			for _, s := range sh.sort {
				if !sameSortValue(last.raw, d, s.Field) {
					edge = false
					break
				}
			}
			if edge {
				return true
			}
		} else {
			// The last member itself: what follows it may tie with it.
			return true
		}
	}
	for _, x := range e.docs {
		if x.id == id {
			continue
		}
		same := true
		for _, s := range sh.sort {
			if !sameSortValue(x.raw, d, s.Field) {
				same = false
				break
			}
		}
		if same {
			return true
		}
	}
	return false
}

// sameSortValue reports whether two documents tie on a sort field as mongod
// compares it: by value, so 1 and 1.0 tie although their bytes differ. A value
// this cannot key, an array or a document, is read as a tie, which only costs
// a refill.
func sameSortValue(a, b bson.Raw, field string) bool {
	va, ea := a.LookupErr(field)
	vb, eb := b.LookupErr(field)
	if ea != nil || eb != nil {
		return (ea != nil) == (eb != nil)
	}
	// One type: the bytes say it, except a double, where -0 and 0 are one
	// value and NaN is not keyed. Asked for every member on every change, so
	// the exact key, which builds a big.Rat, is kept for mixed numbers.
	if va.Type == vb.Type {
		switch va.Type {
		case bson.TypeString, bson.TypeInt32, bson.TypeInt64, bson.TypeObjectID, bson.TypeDateTime, bson.TypeBoolean:
			return bytes.Equal(va.Value, vb.Value)
		case bson.TypeDouble:
			x, y := va.Double(), vb.Double()
			if x == x && y == y {
				return x == y
			}
		}
	}
	ka, oka := valueKey(va)
	kb, okb := valueKey(vb)
	if !oka || !okb {
		return true
	}
	return ka == kb
}

// replaceInPlace puts a document's new version where its old one stood in a
// list, when it still belongs to that list and nothing it is sorted by has
// changed. It reports whether it did. See Apply.
func (c *Cache) replaceInPlace(e *entry, id string, d bson.Raw) bool {
	sh := e.shape
	if d == nil || sh.kind != KindFind || e.grp != nil {
		return false
	}
	at := -1
	for i, x := range e.docs {
		if x.id == id {
			at = i
			break
		}
	}
	if at < 0 {
		return false
	}
	key, ok := c.keyOf(sh, d)
	if !ok || key != e.group {
		return false
	}
	values, ok := c.rangeValues(sh, d)
	if !ok || !inBounds(e.bounds, values) || !c.fits(sh, e, d) {
		return false
	}
	for _, s := range sh.sort {
		if !bytes.Equal(rawField(e.docs[at].raw, s.Field), rawField(d, s.Field)) {
			return false
		}
	}
	nd := trimDoc(sh, d)
	e.bytes += len(nd) - len(e.docs[at].raw)
	c.bytes += len(nd) - len(e.docs[at].raw)
	e.docs[at] = doc{id: id, raw: nd}
	return true
}

// rawField is a field's type and bytes, for telling whether a value changed.
func rawField(d bson.Raw, f string) []byte {
	v, err := d.LookupErr(f)
	if err != nil {
		return nil
	}
	return append([]byte{byte(v.Type)}, v.Value...)
}

func (c *Cache) removeDoc(e *entry, id string) {
	if e.grp != nil {
		e.grp.remove(id)
		c.regrouped(e)
	}
	for i, d := range e.docs {
		if d.id == id {
			e.docs = append(e.docs[:i], e.docs[i+1:]...)
			e.bytes -= len(d.raw)
			c.bytes -= len(d.raw)
			break
		}
	}
	c.delRev(id, e)
}

// regrouped brings a grouped entry's size up to date after a change.
func (c *Cache) regrouped(e *entry) {
	n := len(e.key) + 64 + e.grp.bytes()
	c.bytes += n - e.bytes
	e.bytes = n
}

// addToGroup puts a document's part into a grouped entry, or refuses the
// shape when it holds a value this does not reproduce mongod's handling of.
// It reports whether the entry is still there.
func (c *Cache) addToGroup(sh *shape, e *entry, id string, d bson.Raw) bool {
	if !e.grp.add(id, d) {
		c.refuse(sh)
		return false
	}
	if _, has := e.grp.byDoc[id]; has {
		c.addRev(id, e)
	}
	c.regrouped(e)
	return true
}

// insertDoc places a document in its sorted position. Past the end of an entry
// that is not the whole list it is left out, because a document further down
// may belong in front of it.
func (c *Cache) insertDoc(e *entry, d doc) {
	at := sort.Search(len(e.docs), func(i int) bool { return c.less(e.shape, d.raw, e.docs[i].raw) })
	if at == len(e.docs) && !e.complete {
		return
	}
	e.docs = append(e.docs, doc{})
	copy(e.docs[at+1:], e.docs[at:])
	e.docs[at] = d
	e.bytes += len(d.raw)
	c.bytes += len(d.raw)
	c.addRev(d.id, e)
	// Bounded: an entry that grew past the window gives up its tail and with
	// it the claim to be the whole list.
	if len(e.docs) > maxWindow+fillWindow {
		for _, t := range e.docs[maxWindow:] {
			e.bytes -= len(t.raw)
			c.bytes -= len(t.raw)
			c.delRev(t.id, e)
		}
		e.docs = e.docs[:maxWindow]
		e.complete = false
	}
}

// less orders two documents by the shape's sort. Ties are equal: MongoDB does
// not promise an order among them either.
func (c *Cache) less(sh *shape, a, b bson.Raw) bool {
	for _, s := range sh.sort {
		x, y := a.Lookup(s.Field), b.Lookup(s.Field)
		if bracket(x) != bracket(y) {
			return false
		}
		n := compareSame(x, y)
		if n == 0 {
			continue
		}
		if s.Desc {
			return n > 0
		}
		return n < 0
	}
	return false
}

// DropNS forgets a namespace, for a drop or rename seen on the stream.
func (c *Cache) DropNS(ns string) {
	c.mu.Lock()
	c.dropNS(ns)
	c.mu.Unlock()
	c.forgetPlain(ns)
}

// forgetPlain drops what plain learned about a namespace, or about every
// namespace in a database when ns is one ending in a dot. A collection dropped
// and created again may come back with a collation, or as a view.
func (c *Cache) forgetPlain(ns string) {
	c.plainMu.Lock()
	defer c.plainMu.Unlock()
	c.plainGen++
	if strings.HasSuffix(ns, ".") {
		for k := range c.plainNS {
			if strings.HasPrefix(k, ns) {
				delete(c.plainNS, k)
			}
		}
		return
	}
	delete(c.plainNS, ns)
}

// Reset forgets everything, for a change stream that had to start again and
// cannot say what it missed.
func (c *Cache) Reset() {
	c.mu.Lock()
	for _, e := range c.entries {
		c.drop(e)
	}
	c.applied, c.closed = bson.Timestamp{}, bson.Timestamp{}
	clear(c.openNS)
	clear(c.oversizeAt)
	c.mu.Unlock()
	// What it missed may have been a drop and a create.
	c.plainMu.Lock()
	c.plainNS = map[string]bool{}
	c.plainGen++
	c.plainMu.Unlock()
}

// saw records an event at at handled, which is not every event at at: a
// later time closes the one before. A skipped event must not close its group
// the way Advance does, or the rest of a transaction was taken as applied.
func (c *Cache) saw(at bson.Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sawLocked(at)
}

func (c *Cache) sawLocked(at bson.Timestamp) {
	if after(at, c.applied) {
		// A later time: every event at the one before has been applied.
		if after(c.applied, c.closed) {
			c.closed = c.applied
		}
		c.applied = at
		clear(c.openNS)
	}
}

// Advance records how far the stream has read when it has no event to give,
// from its resume token.
func (c *Cache) Advance(at bson.Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if after(at, c.applied) {
		c.applied = at
	}
	// The end of a batch, or a poll with nothing in it: the server sent all it
	// had up to here. A batch cut at 16MB inside one commit is the case this
	// cannot see, and it is the size of one batch.
	if after(at, c.closed) {
		c.closed = at
	}
	if !after(c.applied, c.closed) {
		clear(c.openNS)
	}
	if c.sweeps++; c.sweeps >= 1024 {
		c.sweeps = 0
		c.sweep()
	}
}

// Stats is what the cache holds.
type Stats struct {
	Entries, Bytes                                           int
	Hits, Misses, Behind, Fills, Dropped, Refusals, Unproven int64
	Rests, Rested, Passed                                    int64
}

func (c *Cache) Stats() Stats {
	c.mu.Lock()
	s := Stats{Entries: len(c.entries), Bytes: c.bytes}
	c.mu.Unlock()
	s.Hits, s.Misses, s.Behind = c.Hits.Load(), c.Misses.Load(), c.Behind.Load()
	s.Fills, s.Dropped, s.Refusals = c.Fills.Load(), c.Dropped.Load(), c.Refusals.Load()
	s.Unproven = c.Unproven.Load()
	s.Rests, s.Rested = c.Rests.Load(), c.Rested.Load()
	s.Passed = c.Passed.Load()
	return s
}

// docKey is a document's identity across entries.
func docKey(d bson.Raw) (string, bool) {
	v, err := d.LookupErr("_id")
	if err != nil {
		return "", false
	}
	return idKey(v)
}

func idKey(v bson.RawValue) (string, bool) {
	k, ok := valueKey(v)
	if ok {
		return k, true
	}
	if v.Type == bson.TypeEmbeddedDocument || v.Type == bson.TypeBinary {
		return "x" + string(v.Type) + string(v.Value), true
	}
	return "", false
}

// TiesReordered reports whether two answers to a sorted find hold the same
// documents, byte for byte, and differ only in the order of documents that tie
// on every sort field. MongoDB promises no order among ties, and a sort under
// a limit keeps the best so far in a heap, so its order among ties moves with
// documents that are not even in the answer: measured on 2026-11-26, articles
// with 19 views each came back 9th and 10th in one order from the cache and in
// the other from mongod at the same position. Strict where sameSortValue is
// lenient: a value this cannot key, or a dotted path, is not a tie here.
func TiesReordered(sort []SortKey, a, b []bson.Raw) bool {
	if len(sort) == 0 || sort[len(sort)-1].Field == "_id" || len(a) != len(b) {
		return false
	}
	for _, s := range sort {
		if strings.Contains(s.Field, ".") {
			return false
		}
	}
	idOf := func(d bson.Raw) (string, bool) {
		v, err := d.LookupErr("_id")
		if err != nil {
			return "", false
		}
		return string(rune(v.Type)) + string(v.Value), true
	}
	byID := make(map[string]bson.Raw, len(b))
	for _, d := range b {
		k, ok := idOf(d)
		if !ok {
			return false
		}
		byID[k] = d
	}
	if len(byID) != len(b) {
		return false
	}
	reordered := false
	for i := range a {
		k, ok := idOf(a[i])
		if !ok {
			return false
		}
		if other, ok := byID[k]; !ok || !bytes.Equal(other, a[i]) {
			return false
		}
		if bytes.Equal(a[i], b[i]) {
			continue
		}
		reordered = true
		for _, s := range sort {
			if !strictTie(a[i], b[i], s.Field) {
				return false
			}
		}
	}
	return reordered
}

// TiesAtTheLimit is TiesReordered for an answer cut by a limit, where the
// documents that tie on the sort at the cut need not be the same ones: mongod
// keeps any of them. Measured on 2026-11-26 with the most viewed articles: the
// cache and a snapshot of the fast tier at its position both held ten, the
// last with 48 views, and the tenth was another article with 48. Both lists
// must be full and agree on the sort values position by position, a document
// in both must be the same bytes, and one in a single list must tie the last.
// It returns the positions in a of the documents b does not hold, which the
// caller must still prove are the database's, since a stale copy of one can
// tie the cut as well as a fresh one. A sort field missing from a document,
// as when projected away, is not a tie here.
func TiesAtTheLimit(sort []SortKey, limit int, a, b []bson.Raw) ([]int, bool) {
	if len(sort) == 0 || sort[len(sort)-1].Field == "_id" || limit <= 0 || len(a) != limit || len(b) != limit {
		return nil, false
	}
	for _, s := range sort {
		if strings.Contains(s.Field, ".") {
			return nil, false
		}
	}
	tie := func(x, y bson.Raw) bool {
		for _, s := range sort {
			if _, err := x.LookupErr(s.Field); err != nil {
				return false
			}
			if _, err := y.LookupErr(s.Field); err != nil {
				return false
			}
			if !strictTie(x, y, s.Field) {
				return false
			}
		}
		return true
	}
	ids := func(l []bson.Raw) (map[string]bson.Raw, bool) {
		out := make(map[string]bson.Raw, len(l))
		for _, d := range l {
			v, err := d.LookupErr("_id")
			if err != nil {
				return nil, false
			}
			out[string(rune(v.Type))+string(v.Value)] = d
		}
		return out, len(out) == len(l)
	}
	ai, ok1 := ids(a)
	bi, ok2 := ids(b)
	if !ok1 || !ok2 {
		return nil, false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) && !tie(a[i], b[i]) {
			return nil, false
		}
	}
	var outsiders []int
	for i, d := range a {
		v := d.Lookup("_id")
		other, in := bi[string(rune(v.Type))+string(v.Value)]
		switch {
		case in && !bytes.Equal(other, d):
			return nil, false
		case !in:
			if !tie(d, a[limit-1]) {
				return nil, false
			}
			outsiders = append(outsiders, i)
		}
	}
	for _, d := range b {
		v := d.Lookup("_id")
		if _, in := ai[string(rune(v.Type))+string(v.Value)]; !in && !tie(d, b[limit-1]) {
			return nil, false
		}
	}
	return outsiders, len(outsiders) > 0
}

func strictTie(a, b bson.Raw, field string) bool {
	va, ea := a.LookupErr(field)
	vb, eb := b.LookupErr(field)
	if ea != nil || eb != nil {
		return ea != nil && eb != nil
	}
	if va.Type == vb.Type && bytes.Equal(va.Value, vb.Value) {
		return true
	}
	ka, oka := valueKey(va)
	kb, okb := valueKey(vb)
	return oka && okb && ka == kb
}

// SortsBefore reports whether a sorts strictly before b under sort. ok is
// false when that cannot be told here: a missing sort field, a dotted one, or
// two values of different type brackets.
func SortsBefore(sort []SortKey, a, b bson.Raw) (before, ok bool) {
	for _, s := range sort {
		if strings.Contains(s.Field, ".") {
			return false, false
		}
		x, ex := a.LookupErr(s.Field)
		y, ey := b.LookupErr(s.Field)
		if ex != nil || ey != nil || bracket(x) != bracket(y) {
			return false, false
		}
		n := compareSame(x, y)
		if n == 0 {
			continue
		}
		if s.Desc {
			return n > 0, true
		}
		return n < 0, true
	}
	return false, true
}
