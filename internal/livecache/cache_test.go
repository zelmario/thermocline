package livecache

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func raw(t *testing.T, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func ids(t *testing.T, reply bson.Raw) []string {
	t.Helper()
	arr, ok := reply.Lookup("cursor", "firstBatch").ArrayOK()
	if !ok {
		t.Fatalf("no batch in %v", reply)
	}
	vals, _ := bson.Raw(arr).Values()
	out := []string{}
	for _, v := range vals {
		out = append(out, v.Document().Lookup("_id").StringValue())
	}
	return out
}

func product(id, cat string, price float64) bson.D {
	return bson.D{{Key: "_id", Value: id}, {Key: "category", Value: cat}, {Key: "price", Value: price}, {Key: "stock", Value: 10}}
}

func listQuery(t *testing.T, cat string, limit int) Query {
	q, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "category", Value: cat}}},
		{Key: "sort", Value: bson.D{{Key: "price", Value: 1}}},
		{Key: "limit", Value: int32(limit)},
		{Key: "projection", Value: bson.D{{Key: "stock", Value: 0}}},
	}))
	if !ok {
		t.Fatal("a category listing was not understood")
	}
	return q
}

// A price change moves a product within its listing, and a category change
// moves it to another, instead of the listings being thrown away.
func TestChangesAreAppliedInPlace(t *testing.T) {
	c := New(1 << 20)
	qa, qb := listQuery(t, "a", 3), listQuery(t, "b", 3)
	if _, hit := c.Get(qa); hit {
		t.Fatal("hit on an empty cache")
	}
	c.install(qa, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2)), raw(t, product("p3", "a", 3))}, true, 0)
	c.install(qb, []bson.Raw{raw(t, product("p9", "b", 5))}, true, 0)

	applyAll(c, Change{NS: "shop.products", Op: "update", ID: bson.RawValue{Type: bson.TypeString, Value: raw(t, bson.D{{Key: "x", Value: "p1"}}).Lookup("x").Value},
		Doc: raw(t, product("p1", "a", 2.5)), Updated: []string{"price"}, At: bson.Timestamp{T: 10}})
	got, hit := c.Get(qa)
	if !hit {
		t.Fatal("the listing was dropped by a price change")
	}
	if g := ids(t, got); len(g) != 3 || g[0] != "p2" || g[1] != "p1" || g[2] != "p3" {
		t.Fatalf("after a price change the listing is %v, want p2 p1 p3", g)
	}
	if _, err := bson.Raw(got).LookupErr("cursor", "firstBatch", "0", "stock"); err == nil {
		t.Fatal("the projection did not take stock out")
	}

	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p2"), Doc: raw(t, product("p2", "b", 1)),
		Updated: []string{"category"}, At: bson.Timestamp{T: 11}})
	ga, _ := c.Get(qa)
	gb, _ := c.Get(qb)
	if a, b := ids(t, ga), ids(t, gb); len(a) != 2 || a[0] != "p1" || len(b) != 2 || b[0] != "p2" {
		t.Fatalf("after moving p2 to b: a=%v b=%v", a, b)
	}

	applyAll(c, Change{NS: "shop.products", Op: "delete", ID: strVal(t, "p3"), At: bson.Timestamp{T: 12}})
	ga, _ = c.Get(qa)
	if a := ids(t, ga); len(a) != 1 || a[0] != "p1" {
		t.Fatalf("after deleting p3: %v", a)
	}
}

func strVal(t *testing.T, s string) bson.RawValue {
	return raw(t, bson.D{{Key: "v", Value: s}}).Lookup("v")
}

// An entry that is the head of a longer list cannot take a document that sorts
// after its end, and cannot answer past what it holds.
func TestPartialEntryKnowsItsEdge(t *testing.T) {
	c := New(1 << 20)
	q := listQuery(t, "a", 2)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2))}, false, 0)
	applyAll(c, Change{NS: "shop.products", Op: "insert", ID: strVal(t, "p5"), Doc: raw(t, product("p5", "a", 9)), At: bson.Timestamp{T: 5}})
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("miss")
	}
	if g := ids(t, got); len(g) != 2 || g[1] != "p2" {
		t.Fatalf("got %v", g)
	}
	applyAll(c, Change{NS: "shop.products", Op: "delete", ID: strVal(t, "p2"), At: bson.Timestamp{T: 6}})
	if _, hit := c.Get(q); hit {
		t.Fatal("answered two from an entry that holds one of an unknown longer list")
	}
}

// A collection this router just wrote to is answered by mongod until the
// stream has caught up with the write.
func TestReadYourWrites(t *testing.T) {
	c := New(1 << 20)
	q := listQuery(t, "a", 1)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
	c.NoteWrite("shop.products", bson.Timestamp{T: 20})
	if _, hit := c.Get(q); hit {
		t.Fatal("served before the stream reached the write")
	}
	c.Advance(bson.Timestamp{T: 20})
	if _, hit := c.Get(q); !hit {
		t.Fatal("not served once the stream reached the write")
	}
}

// With a bound, an acknowledged write may go unapplied for that long and no
// longer, measured from the oldest one the stream has not reached.
func TestBoundedStaleness(t *testing.T) {
	c := New(1 << 20)
	c.SetMaxStaleness(50 * time.Millisecond)
	t0 := time.Unix(1_000_000, 0)
	clock := t0
	c.now = func() time.Time { return clock }
	q := listQuery(t, "a", 1)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
	served := func() bool { _, hit := c.Get(q); return hit }

	c.NoteWrite("shop.products", bson.Timestamp{T: 10})
	clock = t0.Add(40 * time.Millisecond)
	c.NoteWrite("shop.products", bson.Timestamp{T: 20})
	if !served() {
		t.Fatal("not served with every unapplied write inside the bound")
	}
	// The first write is now 60ms old and the second 20ms: the first decides.
	clock = t0.Add(60 * time.Millisecond)
	if served() {
		t.Fatal("served with a write older than the bound still unapplied")
	}
	// The stream reaches the first, and the second is inside the bound.
	c.Advance(bson.Timestamp{T: 10})
	if !served() {
		t.Fatal("not served once only a write inside the bound was left")
	}
	clock = t0.Add(95 * time.Millisecond)
	if served() {
		t.Fatal("served with the second write past the bound")
	}
	c.Advance(bson.Timestamp{T: 20})
	if !served() {
		t.Fatal("not served once the stream reached every write")
	}
	// A whole database's write holds every namespace in it the same way.
	c.NoteWriteDB("shop", bson.Timestamp{T: 30})
	clock = t0.Add(200 * time.Millisecond)
	if served() {
		t.Fatal("served past a database write older than the bound")
	}
}

// Counts go up on an insert and are forgotten on a delete, which does not say
// what the document held.
func TestCounts(t *testing.T) {
	c := New(1 << 20)
	q, ok := ParseCountAgg("shop.products", raw(t, bson.D{
		{Key: "aggregate", Value: "products"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "category", Value: "a"}}}},
			bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
	}))
	if !ok {
		t.Fatal("countDocuments was not understood")
	}
	c.install(q, nil, true, 4)
	applyAll(c, Change{NS: "shop.products", Op: "insert", ID: strVal(t, "p7"), Doc: raw(t, product("p7", "a", 3)), At: bson.Timestamp{T: 3}})
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("miss")
	}
	if n := got.Lookup("cursor", "firstBatch", "0", "n").Int32(); n != 5 {
		t.Fatalf("count %d, want 5", n)
	}
	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p7"), Doc: raw(t, product("p7", "a", 4)), Updated: []string{"price"}, At: bson.Timestamp{T: 4}})
	if _, hit := c.Get(q); !hit {
		t.Fatal("a price change dropped a count over category")
	}
	applyAll(c, Change{NS: "shop.products", Op: "delete", ID: strVal(t, "p7"), At: bson.Timestamp{T: 5}})
	if _, hit := c.Get(q); hit {
		t.Fatal("a count survived a delete whose document it cannot see")
	}
}

// Numbers are one key whatever their type, and arrays are not answered here.
func TestEqualityAsMongoJudgesIt(t *testing.T) {
	q1, _ := ParseFind("s.c", raw(t, bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{{Key: "n", Value: int32(1)}}}, {Key: "limit", Value: int32(5)}}))
	q2, _ := ParseFind("s.c", raw(t, bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{{Key: "n", Value: 1.0}}}, {Key: "limit", Value: int32(5)}}))
	if q1.entryKey() != q2.entryKey() {
		t.Fatal("{n: 1} and {n: 1.0} are different keys")
	}
	for _, f := range []bson.D{
		{{Key: "tags", Value: bson.A{"a"}}},
		{{Key: "n", Value: nil}},
		{{Key: "n", Value: bson.D{{Key: "$ne", Value: 1}}}},
		{{Key: "n", Value: bson.D{{Key: "$gt", Value: nil}}}},
		{{Key: "n", Value: bson.D{{Key: "$gt", Value: bson.A{1}}}}},
		{{Key: "n", Value: bson.D{{Key: "$gt", Value: 1}, {Key: "x", Value: 1}}}},
		{{Key: "n", Value: bson.D{}}},
		{{Key: "a.b", Value: 1}},
	} {
		if _, ok := ParseFind("s.c", raw(t, bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: f}, {Key: "limit", Value: int32(5)}})); ok {
			t.Errorf("filter %v was accepted", f)
		}
	}
	c := New(1 << 20)
	c.install(q1, []bson.Raw{raw(t, bson.D{{Key: "_id", Value: "x"}, {Key: "n", Value: bson.A{1, 2}}})}, true, 0)
	if _, hit := c.Get(q1); hit {
		t.Fatal("served an answer that matched through an array")
	}
	// The shape is refused, not the one fill: a later fill holding only plain
	// values is not answered either, since the array is still in the
	// collection for mongod to match through.
	c.install(q1, []bson.Raw{raw(t, bson.D{{Key: "_id", Value: "y"}, {Key: "n", Value: int32(1)}})}, true, 0)
	if _, hit := c.Get(q1); hit {
		t.Fatal("a shape a fill matched through an array was cached by the next fill")
	}
}

func TestBatchOfReadsAReply(t *testing.T) {
	q := listQuery(t, "a", 5)
	r := findReply(q, []bson.Raw{raw(t, product("p1", "a", 1))})
	got, ok := batchOf(r).([]map[string]any)
	if !ok || len(got) != 1 || got[0]["_id"] != "p1" {
		t.Fatalf("batchOf read %v from %v", batchOf(r), r)
	}
}

// An update whose document was too large for the stream to carry arrives with
// no document at all, and one whose document was deleted before the lookup
// arrives with null. The first still exists, so its listings must go rather
// than lose it; the second is gone and is taken out.
func TestOversizedUpdateIsNotADelete(t *testing.T) {
	event := func(full any) bson.Raw {
		d := bson.D{
			{Key: "operationType", Value: "update"},
			{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "products"}}},
			{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "p1"}}},
			{Key: "clusterTime", Value: bson.Timestamp{T: 30}},
			{Key: "updated", Value: bson.A{"stock"}},
		}
		if full != nil {
			d = append(d, bson.E{Key: "fullDocument", Value: full})
		}
		return raw(t, d)
	}
	skip := func(string) bool { return false }
	fill := func(c *Cache) Query {
		q := listQuery(t, "a", 2)
		c.install(q, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2))}, true, 0)
		return q
	}

	c := New(1 << 20)
	q := fill(c)
	c.handle(event(nil), skip, newFillState())
	c.Advance(bson.Timestamp{T: 30})
	if _, hit := c.Get(q); hit {
		t.Fatal("a listing was still answered after an update too large to see, which may have changed it")
	}

	c = New(1 << 20)
	q = fill(c)
	c.handle(event(primitiveNull{}), skip, newFillState())
	c.Advance(bson.Timestamp{T: 30})
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("a deleted document's listing was dropped instead of taking it out")
	}
	if ids := ids(t, got); len(ids) != 1 || ids[0] != "p2" {
		t.Fatalf("after its document was deleted the listing holds %v, want [p2]", ids)
	}
}

// primitiveNull marshals as BSON null.
type primitiveNull struct{}

func (primitiveNull) MarshalBSONValue() (byte, []byte, error) { return byte(bson.TypeNull), nil, nil }

// A transaction's commit holds every namespace until the stream passes it: its
// statements were noted before the commit, at times its changes do not carry.
func TestCommitHoldsEverything(t *testing.T) {
	c := New(1 << 20)
	q := listQuery(t, "a", 1)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
	c.NoteWriteAll(bson.Timestamp{T: 40})
	if _, hit := c.Get(q); hit {
		t.Fatal("served before the stream reached a commit")
	}
	c.Advance(bson.Timestamp{T: 40})
	if _, hit := c.Get(q); !hit {
		t.Fatal("not served once the stream reached the commit")
	}
}

// A fill read at P0 is brought up to date with the changes kept while it was
// out, and only those after P0: a change at or before P0 is already in what
// was read, and applying it again would count an insert twice.
func TestFillReplaysOnlyLaterChanges(t *testing.T) {
	c := New(1 << 20)
	q, ok := ParseCount("shop.products", raw(t, bson.D{
		{Key: "count", Value: "products"},
		{Key: "query", Value: bson.D{{Key: "category", Value: "a"}}},
	}))
	if !ok {
		t.Fatal("a count was not understood")
	}
	insert := func(id string, at uint32) Change {
		return Change{NS: "shop.products", Op: "insert", ID: strVal(t, id), Doc: raw(t, product(id, "a", 1)), At: bson.Timestamp{T: at}}
	}
	f := &inflight{q: q, key: q.entryKey(), p0: bson.Timestamp{T: 10},
		buf: []Change{insert("p9", 9), insert("p10", 10), insert("p11", 11)}}
	c.installAt(f, nil, true, 5, time.Time{})
	reply, hit := c.Get(q)
	if !hit {
		t.Fatal("the count was not installed")
	}
	if n, _ := reply.Lookup("n").AsInt64OK(); n != 6 {
		t.Fatalf("count %d after a read of 5 at P0 and one insert after it, want 6", n)
	}

	lq := listQuery(t, "a", 10)
	g := &inflight{q: lq, key: lq.entryKey(), p0: bson.Timestamp{T: 10}, buf: []Change{
		{NS: "shop.products", Op: "update", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 5)), At: bson.Timestamp{T: 11}},
		{NS: "shop.products", Op: "delete", ID: strVal(t, "p2"), At: bson.Timestamp{T: 12}},
		insert("p3", 13),
	}}
	c.installAt(g, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2))}, true, 0, time.Time{})
	got, hit := c.Get(lq)
	if !hit {
		t.Fatal("the listing was not installed")
	}
	if ids := ids(t, got); fmt.Sprint(ids) != "[p3 p1]" {
		t.Fatalf("listing %v after the kept changes, want [p3 p1]: p1 moved to price 5, p2 deleted, p3 added at 1", ids)
	}
}

// A write that names its document holds back only what it can change. See
// NoteWrites.
func TestWritesHoldOnlyWhatTheyChange(t *testing.T) {
	c := New(1 << 20)
	c.SetMaxStaleness(0)
	qa, qb := listQuery(t, "a", 2), listQuery(t, "b", 2)
	c.install(qa, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2))}, true, 0)
	c.install(qb, []bson.Raw{raw(t, product("p3", "b", 1))}, true, 0)
	c.Advance(bson.Timestamp{T: 10})
	served := func(q Query) bool { _, hit := c.Get(q); return hit }

	c.NoteWrites([]WriteNote{{NS: "shop.products", IDs: []bson.RawValue{strVal(t, "p1")}, Fields: []string{"stock"}}}, bson.Timestamp{T: 20})
	if served(qa) {
		t.Fatal("a listing holding the document changed by _id was served before the stream applied it")
	}
	if !served(qb) {
		t.Fatal("a listing not holding the document changed by _id was held back")
	}
	c.Advance(bson.Timestamp{T: 20})
	if !served(qa) {
		t.Fatal("held back after the stream applied the write")
	}

	c.NoteWrites([]WriteNote{{NS: "shop.products", Docs: []bson.Raw{raw(t, product("p4", "b", 3))}}}, bson.Timestamp{T: 30})
	if served(qb) {
		t.Fatal("the listing an inserted document belongs in was served before the stream applied it")
	}
	if !served(qa) {
		t.Fatal("a listing the inserted document does not belong in was held back")
	}
	c.Advance(bson.Timestamp{T: 30})

	// A change to a field a query sorts by can move the document into a
	// listing that does not hold it, so it holds the namespace.
	c.NoteWrites([]WriteNote{{NS: "shop.products", IDs: []bson.RawValue{strVal(t, "p3")}, Fields: []string{"price"}}}, bson.Timestamp{T: 40})
	if served(qa) {
		t.Fatal("a sort field change held only the listings holding the document")
	}
	c.Advance(bson.Timestamp{T: 40})

	// An entry filled after a classified write inherits it. A count is a
	// shape nothing had asked for when the insert was noted, so the insert
	// could not name the entry it belongs in, and the count was read at 45,
	// before the insert at 50.
	c.NoteWrites([]WriteNote{{NS: "shop.products", Docs: []bson.Raw{raw(t, product("p10", "d", 1))}}}, bson.Timestamp{T: 50})
	qc, ok := ParseCount("shop.products", raw(t, bson.D{
		{Key: "count", Value: "products"},
		{Key: "query", Value: bson.D{{Key: "category", Value: "d"}}},
	}))
	if !ok {
		t.Fatal("a count was not understood")
	}
	f := &inflight{q: qc, key: qc.entryKey(), p0: bson.Timestamp{T: 45}}
	c.installAt(f, nil, true, 0, time.Time{})
	if served(qc) {
		t.Fatal("a count read at 45 answered before the stream applied an insert at 50 that it counts")
	}
	c.Advance(bson.Timestamp{T: 50})
	if !served(qc) {
		t.Fatal("still held after the stream applied the write")
	}
}

// An entry keeps what its projection leaves, plus _id and the fields it
// filters and sorts by, and nothing else: the document applied from the
// stream is trimmed the same way as the one filled.
func TestEntriesKeepOnlyWhatTheyAnswer(t *testing.T) {
	c := New(1 << 20)
	q, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "category", Value: "a"}}},
		{Key: "sort", Value: bson.D{{Key: "price", Value: 1}}},
		{Key: "limit", Value: int32(5)},
		{Key: "projection", Value: bson.D{{Key: "description", Value: 0}}},
	}))
	if !ok {
		t.Fatal("not understood")
	}
	big := strings.Repeat("x", 1000)
	withText := func(id string, price float64) bson.Raw {
		return raw(t, append(product(id, "a", price), bson.E{Key: "description", Value: big}))
	}
	c.install(q, []bson.Raw{withText("p1", 1), withText("p2", 2)}, true, 0)
	if s := c.Stats(); s.Bytes > 800 {
		t.Fatalf("two products held in %d bytes, which is their descriptions as well", s.Bytes)
	}
	applyAll(c, Change{NS: "shop.products", Op: "insert", ID: strVal(t, "p0"), Doc: withText("p0", 0.5), At: bson.Timestamp{T: 1}})
	if s := c.Stats(); s.Bytes > 1100 {
		t.Fatalf("three products held in %d bytes after one came from the stream whole", s.Bytes)
	}
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("not answered")
	}
	if ids := ids(t, got); fmt.Sprint(ids) != "[p0 p1 p2]" {
		t.Fatalf("answered %v", ids)
	}
	first, _ := got.Lookup("cursor", "firstBatch").Array().Values()
	d := first[0].Document()
	if _, err := d.LookupErr("description"); err == nil {
		t.Fatal("the projected away field came back")
	}
	if _, err := d.LookupErr("stock"); err != nil {
		t.Fatal("a field the projection keeps was lost")
	}
}

// An entry on a tiered namespace is asked for again after tieredTTL, because
// the archive it was proved or merged against changes where the stream does
// not see; one on an untiered namespace is kept.
func TestTieredEntriesExpire(t *testing.T) {
	for _, tiered := range []bool{true, false} {
		c := New(1 << 20)
		c.Tiers(func(string) bool { return tiered }, nil, nil)
		t0 := time.Unix(1_000_000, 0)
		clock := t0
		c.now = func() time.Time { return clock }
		q := listQuery(t, "a", 1)
		c.install(q, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
		if _, hit := c.Get(q); !hit {
			t.Fatalf("tiered=%v: not served when filled", tiered)
		}
		clock = t0.Add(tieredTTL + time.Millisecond)
		_, hit := c.Get(q)
		if hit == tiered {
			t.Errorf("tiered=%v: served=%v past tieredTTL", tiered, hit)
		}
	}
}

// The find command refuses a negative limit, so the cache must not answer it.
func TestNegativeLimitIsMongodsToRefuse(t *testing.T) {
	if _, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"}, {Key: "filter", Value: bson.D{}},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "limit", Value: int32(-3)},
	})); ok {
		t.Fatal("a find with limit -3 was taken, and mongod answers it with BadValue")
	}
}

// A proof that rests on something the router asks again sooner than tieredTTL
// bounds its entry to that time.
func TestProofBoundsItsEntry(t *testing.T) {
	c := New(1 << 20)
	c.Tiers(func(string) bool { return true }, nil, nil)
	t0 := time.Unix(1_000_000, 0)
	clock := t0
	c.now = func() time.Time { return clock }
	q := listQuery(t, "a", 1)
	f := &inflight{q: q, key: q.entryKey(), p0: bson.Timestamp{T: 10}}
	c.installAt(f, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0, t0.Add(2*time.Second))
	if _, hit := c.Get(q); !hit {
		t.Fatal("not served when filled")
	}
	clock = t0.Add(3 * time.Second)
	if _, hit := c.Get(q); hit {
		t.Fatal("served past the time its proof is asked again, inside tieredTTL")
	}
}

// A tiered entry is filled on its second miss inside admitWindow, an untiered
// one on its first.
func TestTieredFillsOnTheSecondMiss(t *testing.T) {
	for _, tiered := range []bool{true, false} {
		c := New(1 << 20)
		c.Tiers(func(string) bool { return tiered }, nil, nil)
		t0 := time.Unix(1_000_000, 0)
		clock := t0
		c.now = func() time.Time { return clock }
		q := listQuery(t, "a", 1)
		c.Get(q)
		if got := c.Filling(q); got == tiered {
			t.Fatalf("tiered=%v: filling after the first miss = %v", tiered, got)
		}
		if tiered {
			clock = t0.Add(admitWindow + time.Second)
			c.Get(q)
			if c.Filling(q) {
				t.Fatal("filled on a second miss outside admitWindow")
			}
			clock = clock.Add(time.Second)
			c.Get(q)
			if !c.Filling(q) {
				t.Fatal("not filled on a second miss inside admitWindow")
			}
		}
	}
}

func rangeQuery(t *testing.T, cat string, lo, hi any, limit int) Query {
	t.Helper()
	q, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "category", Value: cat}, {Key: "price", Value: bson.D{{Key: "$gte", Value: lo}, {Key: "$lt", Value: hi}}}}},
		{Key: "sort", Value: bson.D{{Key: "price", Value: 1}}},
		{Key: "limit", Value: int32(limit)},
	}))
	if !ok {
		t.Fatal("a price range was not understood")
	}
	return q
}

// A range entry takes a document whose value falls inside its bounds, lets go
// of one that moves out, and leaves one of another type bracket alone, as
// mongod's match does: {price: {$gte: 10}} matches no string.
func TestRangesAsMongoJudgesThem(t *testing.T) {
	c := New(1 << 20)
	q := rangeQuery(t, "a", 10, 20, 5)
	other := rangeQuery(t, "a", 20, 30, 5)
	if q.entryKey() == other.entryKey() || q.groupKey() != other.groupKey() {
		t.Fatal("two bounds over one category should be two entries of one group")
	}
	if q2 := rangeQuery(t, "a", 10.0, int64(20), 5); q2.entryKey() != q.entryKey() {
		t.Fatal("{$gte: 10, $lt: 20} and {$gte: 10.0, $lt: NumberLong(20)} are different keys")
	}
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 12))}, true, 0)
	c.install(other, []bson.Raw{raw(t, product("p5", "a", 25))}, true, 0)
	at := uint32(1)
	apply := func(op, id string, d bson.D, upd ...string) {
		at++
		ch := Change{NS: "shop.products", Op: op, ID: strVal(t, id), Updated: upd, At: bson.Timestamp{T: at}}
		if d != nil {
			ch.Doc = raw(t, d)
		}
		applyAll(c, ch)
	}
	list := func(q Query) string {
		got, hit := c.Get(q)
		if !hit {
			return "miss"
		}
		return strings.Join(ids(t, got), ",")
	}
	apply("insert", "p2", product("p2", "a", 10)) // the lower bound is in
	apply("insert", "p3", product("p3", "a", 20)) // the upper is not
	apply("insert", "p4", product("p4", "b", 15)) // another category
	apply("insert", "p6", bson.D{{Key: "_id", Value: "p6"}, {Key: "category", Value: "a"}, {Key: "price", Value: "15"}})
	apply("insert", "p7", bson.D{{Key: "_id", Value: "p7"}, {Key: "category", Value: "a"}})
	if got := list(q); got != "p2,p1" {
		t.Fatalf("[10, 20) holds %s, want p2,p1", got)
	}
	if got := list(other); got != "p3,p5" {
		t.Fatalf("[20, 30) holds %s, want p3,p5", got)
	}
	// A price change moves the document from one range to the other.
	apply("update", "p1", product("p1", "a", 22), "price")
	if got := list(q); got != "p2" {
		t.Fatalf("[10, 20) holds %s after p1 left it, want p2", got)
	}
	if got := list(other); got != "p3,p1,p5" {
		t.Fatalf("[20, 30) holds %s after p1 joined it, want p3,p1,p5", got)
	}
	// An array is matched by mongod element by element, which this does not
	// reproduce: the shape goes.
	apply("insert", "p8", bson.D{{Key: "_id", Value: "p8"}, {Key: "category", Value: "a"}, {Key: "price", Value: bson.A{15, 40}}})
	if got := list(q); got != "miss" {
		t.Fatalf("served %s after an array price arrived", got)
	}
}

// A count over a range counts an insert inside it and nothing outside, and a
// change to the bounded field drops it, as a change to a counted field does.
func TestRangeCounts(t *testing.T) {
	c := New(1 << 20)
	q, ok := ParseCount("shop.products", raw(t, bson.D{
		{Key: "count", Value: "products"},
		{Key: "query", Value: bson.D{{Key: "price", Value: bson.D{{Key: "$gt", Value: 5}}}}},
	}))
	if !ok {
		t.Fatal("a count over a range was not understood")
	}
	c.install(q, nil, true, 3)
	applyAll(c, Change{NS: "shop.products", Op: "insert", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 6)), At: bson.Timestamp{T: 2}})
	applyAll(c, Change{NS: "shop.products", Op: "insert", ID: strVal(t, "p2"), Doc: raw(t, product("p2", "a", 5)), At: bson.Timestamp{T: 3}})
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("miss")
	}
	if n := got.Lookup("n").Int32(); n != 4 {
		t.Fatalf("count %d, want 4", n)
	}
	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p2"), Doc: raw(t, product("p2", "a", 7)), Updated: []string{"price"}, At: bson.Timestamp{T: 4}})
	if _, hit := c.Get(q); hit {
		t.Fatal("a count survived a change to the field it bounds")
	}
}

// An insert inside a range holds that range's entries until the stream applies
// it, and leaves other categories alone.
func TestRangeReadYourWrites(t *testing.T) {
	c := New(1 << 20)
	c.SetMaxStaleness(0)
	q := rangeQuery(t, "a", 10, 20, 5)
	qb := rangeQuery(t, "b", 10, 20, 5)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 12))}, true, 0)
	c.install(qb, []bson.Raw{raw(t, product("p2", "b", 12))}, true, 0)
	c.Advance(bson.Timestamp{T: 10})
	c.NoteWrites([]WriteNote{{NS: "shop.products", Docs: []bson.Raw{raw(t, product("p3", "a", 15))}}}, bson.Timestamp{T: 20})
	if _, hit := c.Get(q); hit {
		t.Fatal("a range an inserted document belongs in was served before the stream applied it")
	}
	if _, hit := c.Get(qb); !hit {
		t.Fatal("a range of another category was held back")
	}
	// A change to the bounded field can move a document into any range.
	c.Advance(bson.Timestamp{T: 20})
	c.NoteWrites([]WriteNote{{NS: "shop.products", IDs: []bson.RawValue{strVal(t, "p2")}, Fields: []string{"price"}}}, bson.Timestamp{T: 30})
	if _, hit := c.Get(q); hit {
		t.Fatal("a change to a bounded field held only the entries holding the document")
	}
}

// The float64 shortcut orders numbers exactly as the big.Float comparison
// does, at the edges where float64 rounds: 2^53 and past it, the ends of
// int64, infinities and negative zero.
func TestCompareNumbersIsExact(t *testing.T) {
	val := func(v any) bson.RawValue {
		typ, b, err := bson.MarshalValue(v)
		if err != nil {
			t.Fatal(err)
		}
		return bson.RawValue{Type: typ, Value: b}
	}
	const p53 = int64(1) << 53
	vals := []bson.RawValue{
		val(int32(0)), val(int32(-1)), val(int32(math.MaxInt32)), val(int32(math.MinInt32)),
		val(int64(0)), val(p53), val(p53 + 1), val(-p53), val(-p53 - 1), val(int64(math.MaxInt64)), val(int64(math.MinInt64)),
		val(int64(math.MaxInt64 - 1)), val(0.0), val(math.Copysign(0, -1)), val(1.5), val(-1.5),
		val(float64(p53)), val(float64(p53) + 2), val(9.223372036854776e18), val(-9.223372036854776e18),
		val(math.Inf(1)), val(math.Inf(-1)), val(math.MaxFloat64), val(math.SmallestNonzeroFloat64),
	}
	for _, a := range vals {
		for _, b := range vals {
			want := exactCmp(a, b)
			if got := compareNumbers(a, b); got != want {
				t.Errorf("compareNumbers(%v, %v) = %d, want %d", a, b, got, want)
			}
		}
	}
}

// exactCmp is the comparison compareNumbers shortcuts. big.Float holds
// infinities and orders them too.
func exactCmp(a, b bson.RawValue) int { return exact(a).Cmp(exact(b)) }

// limit(-10).batchSize(3) is sent as limit 10, batchSize 3, singleBatch: mongod
// returns three documents and closes the cursor. The cache returned ten.
func TestSingleBatchShorterThanTheLimitIsNotCached(t *testing.T) {
	find := func(single bool) bson.Raw {
		return raw(t, bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{{Key: "n", Value: int32(1)}}},
			{Key: "sort", Value: bson.D{{Key: "a", Value: int32(1)}}}, {Key: "limit", Value: int32(10)},
			{Key: "batchSize", Value: int32(3)}, {Key: "singleBatch", Value: single}})
	}
	for _, single := range []bool{true, false} {
		if _, ok := ParseFind("s.c", find(single)); ok {
			t.Errorf("singleBatch %v with batchSize 3 under limit 10 was taken", single)
		}
	}
	if _, ok := ParseFind("s.c", raw(t, bson.D{{Key: "find", Value: "c"}, {Key: "filter", Value: bson.D{{Key: "n", Value: int32(1)}}},
		{Key: "limit", Value: int32(10)}, {Key: "batchSize", Value: int32(10)}, {Key: "singleBatch", Value: true}})); !ok {
		t.Error("a single batch that holds the whole limit was refused")
	}
}

// mongod's total takes the type of what it sums, and the cache answers an
// int32. {$sum: 1.0} is a double from mongod and {$sum: NumberLong(1)} a long.
func TestCountPipelineTakesOnlyAnInt32One(t *testing.T) {
	for _, one := range []any{1.0, int64(1)} {
		_, ok := ParseCountAgg("shop.products", raw(t, bson.D{
			{Key: "aggregate", Value: "products"},
			{Key: "pipeline", Value: bson.A{
				bson.D{{Key: "$match", Value: bson.D{{Key: "category", Value: "a"}}}},
				bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: one}}}}}},
			}},
			{Key: "cursor", Value: bson.D{}},
		}))
		if ok {
			t.Errorf("a count summing %T was taken, and would be answered as an int32", one)
		}
	}
}

// A batched insertMany, or a transaction, puts many events at one cluster
// time. A fill read at that time holds all of them while the stream has
// applied only the first, and the rest were counted again; and a write noted
// at that time was taken as applied once the first arrived.
func TestEventsSharingOneTime(t *testing.T) {
	c := New(1 << 20)
	q, ok := ParseCountAgg("shop.products", raw(t, bson.D{
		{Key: "aggregate", Value: "products"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "category", Value: "a"}}}},
			bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
	}))
	if !ok {
		t.Fatal("countDocuments was not understood")
	}
	T := bson.Timestamp{T: 10, I: 1}
	// The stream has applied the first of three inserts at T, and a fill read
	// at T counted all three.
	c.Apply(Change{NS: "shop.products", Op: "insert", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 3)), At: T})
	c.install(q, nil, true, 3)
	c.mu.Lock()
	for _, e := range c.entries {
		e.from = T
	}
	c.mu.Unlock()
	for _, id := range []string{"p2", "p3"} {
		c.Apply(Change{NS: "shop.products", Op: "insert", ID: strVal(t, id), Doc: raw(t, product(id, "a", 3)), At: T})
	}
	// Until the stream says the time is done, a fourth event at T may follow:
	// a transaction is shown whole or not at all.
	if _, hit := c.Get(q); hit {
		t.Error("answered with a group of events at one time still open")
	}
	// A namespace the open group has not changed stands where it stood.
	other, _ := ParseCountAgg("shop.other", raw(t, bson.D{
		{Key: "aggregate", Value: "other"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "category", Value: "a"}}}},
			bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
	}))
	c.install(other, nil, true, 7)
	if _, hit := c.Get(other); !hit {
		t.Error("a namespace the open group never touched was refused too")
	}
	c.Advance(T)
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("miss")
	}
	if n := got.Lookup("cursor", "firstBatch", "0", "n").Int32(); n != 3 {
		t.Errorf("count %d, want 3: the inserts the fill had read were counted again", n)
	}

	// A write noted at a time whose events have only begun to arrive.
	c2 := New(1 << 20)
	c2.install(q, nil, true, 0)
	U := bson.Timestamp{T: 20, I: 1}
	c2.Apply(Change{NS: "shop.products", Op: "insert", ID: strVal(t, "q0"), Doc: raw(t, product("q0", "b", 3)), At: bson.Timestamp{T: 19}})
	c2.NoteWrite("shop.products", U)
	c2.Apply(Change{NS: "shop.products", Op: "insert", ID: strVal(t, "q1"), Doc: raw(t, product("q1", "a", 3)), At: U})
	if _, hit := c2.Get(q); hit {
		t.Error("answered after the first event of a write's time, with the rest of it still to come")
	}
	c2.Advance(U)
	if _, hit := c2.Get(q); !hit {
		t.Error("still waiting once the stream said it had sent everything up to the write")
	}
}

// An inserted document whose filtered field holds an array matches the
// entries for each element, and its key cannot be read. It was noted against
// nothing, so a read right after the insert was answered without it.
func TestInsertWithAnUnkeyableValueHoldsTheNamespace(t *testing.T) {
	c := New(1 << 20)
	c.SetMaxStaleness(0)
	qa := listQuery(t, "a", 2)
	c.install(qa, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
	c.Advance(bson.Timestamp{T: 10})
	served := func(q Query) bool { _, hit := c.Get(q); return hit }

	doc := raw(t, bson.D{{Key: "_id", Value: "p9"}, {Key: "category", Value: bson.A{"a", "z"}}, {Key: "price", Value: 1}})
	c.NoteWrites([]WriteNote{{NS: "shop.products", Docs: []bson.Raw{doc}}}, bson.Timestamp{T: 20})
	if served(qa) {
		t.Fatal("a listing the inserted document belongs in was served before the stream applied it")
	}
	c.Advance(bson.Timestamp{T: 20})
	if !served(qa) {
		t.Fatal("still held back after the stream applied the write")
	}
}

// Neither map lost anything: a user per connection per namespace, and a shape
// per distinct $limit, each kept for good.
func TestSweepPrunesReadersAndUnusedShapes(t *testing.T) {
	c := New(1 << 20)
	c.Proved("shop.products", "conn:1")
	c.Proved("shop.products", "conn:2")
	qa := listQuery(t, "a", 2)
	c.install(qa, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
	c.mu.Lock()
	c.readers["shop.products"]["conn:1"] = time.Now().Add(-2 * readerTTL)
	cq, ok := ParseCount("shop.products", raw(t, bson.D{{Key: "count", Value: "products"}, {Key: "query", Value: bson.D{{Key: "category", Value: "a"}}}}))
	if !ok {
		c.mu.Unlock()
		t.Fatal("count not understood")
	}
	c.shapeFor(cq) // a shape nothing was ever installed under
	before := len(c.shapes["shop.products"])
	c.sweep()
	after := len(c.shapes["shop.products"])
	_, stale := c.readers["shop.products"]["conn:1"]
	_, fresh := c.readers["shop.products"]["conn:2"]
	c.mu.Unlock()
	if stale || !fresh {
		t.Errorf("after a sweep the expired reader is kept %v and the recent one %v; want false, true", stale, fresh)
	}
	if before != 2 || after != 1 {
		t.Errorf("shapes %d before and %d after a sweep, want 2 and 1: the unused one goes, the used one stays", before, after)
	}
	if _, hit := c.Get(qa); !hit {
		t.Error("the entry whose shape stayed is no longer answered")
	}
}

// A list with no sort is in an order mongod's plan decides. An update where
// the document stands keeps its record id, but under an index scan it may move,
// and taken out and put back at the end it moved where mongod's collection scan
// would not. Neither is mongod's order for certain, so the list is read again.
func TestUnsortedUpdateDropsTheList(t *testing.T) {
	q, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "category", Value: "a"}}},
		{Key: "limit", Value: int32(2)},
	}))
	if !ok {
		t.Fatal("an unsorted listing was not understood")
	}
	c := New(1 << 20)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2)), raw(t, product("p3", "a", 3))}, true, 0)
	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 9)),
		Updated: []string{"price"}, At: bson.Timestamp{T: 5}})
	if _, hit := c.Get(q); hit {
		t.Error("an unsorted list was answered after a member changed; its order is mongod's plan's to decide")
	}
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 9)), raw(t, product("p2", "a", 2))}, true, 0)
	applyAll(c, Change{NS: "shop.products", Op: "insert", ID: strVal(t, "p4"), Doc: raw(t, product("p4", "a", 4)),
		At: bson.Timestamp{T: 6}})
	if _, hit := c.Get(q); hit {
		t.Error("an unsorted list was answered after an insert into it")
	}
}

// A list sorted to the end, by _id last, has one order, and a member updated
// without its sort fields changing keeps its place.
func TestTotallySortedUpdateKeepsItsPlace(t *testing.T) {
	q, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "category", Value: "a"}}},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: 1}}},
		{Key: "limit", Value: int32(2)},
	}))
	if !ok {
		t.Fatal("a listing sorted by _id was not understood")
	}
	c := New(1 << 20)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2)), raw(t, product("p3", "a", 3))}, true, 0)
	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 9)),
		Updated: []string{"price"}, At: bson.Timestamp{T: 5}})
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("miss")
	}
	if ids := ids(t, got); fmt.Sprint(ids) != "[p1 p2]" {
		t.Errorf("after an update to p1 the list is %v, want [p1 p2] as mongod keeps it", ids)
	}
}

// A sort by price leaves documents of one price in an order mongod's plan
// decides. A document moving onto another's price ties with it, and where it
// goes among its equal is not this cache's to say; one moving onto a price of
// its own has the place the sort gives it.
func TestSortTieDropsTheList(t *testing.T) {
	q := listQuery(t, "a", 10)
	c := New(1 << 20)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2)), raw(t, product("p3", "a", 3))}, true, 0)
	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 5)),
		Updated: []string{"price"}, At: bson.Timestamp{T: 5}})
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("a move onto a price of its own dropped the list")
	}
	if ids := ids(t, got); fmt.Sprint(ids) != "[p2 p3 p1]" {
		t.Errorf("after p1 moved to 5 the list is %v, want [p2 p3 p1]", ids)
	}
	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p3"), Doc: raw(t, product("p3", "a", 2)),
		Updated: []string{"price"}, At: bson.Timestamp{T: 6}})
	if _, hit := c.Get(q); hit {
		t.Error("p3 moved onto p2's price and the list was still answered; their order is mongod's plan's")
	}
}

// The fill's replay of changes buffered while it read is the other way a
// change reaches an entry, and it re-placed an updated member after its equals
// in an unsorted list: find({category: "a"}).limit(2) was served p2, p3 where
// mongod, keeping p1 where it stands under a collection scan, answers p1, p2.
func TestFillReplayDoesNotGuessThePlansOrder(t *testing.T) {
	q, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "category", Value: "a"}}},
		{Key: "limit", Value: int32(2)},
	}))
	if !ok {
		t.Fatal("an unsorted listing was not understood")
	}
	c := New(1 << 20)
	f := &inflight{q: q, key: q.entryKey(), p0: bson.Timestamp{T: 10}, buf: []Change{
		{NS: "shop.products", Op: "update", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 9)),
			Updated: []string{"price"}, At: bson.Timestamp{T: 11}},
	}}
	c.installAt(f, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2)), raw(t, product("p3", "a", 3))}, true, 0, time.Time{})
	if got, hit := c.Get(q); hit {
		t.Errorf("served %v after a buffered update to a member; its place is mongod's plan's to decide", ids(t, got))
	}
}

// Two collections can hold the same _id, and an application numbering its
// documents from 1 in each always does. The reverse index named a document by
// its key alone, so a change to _id 1 in one collection was applied to every
// list holding _id 1 in another: it was taken out of them, or replaced by the
// other collection's document. Measured with test/cachestress -ryw, sixteen
// collections numbered from 1: 34,299 of 91,585 cached answers wrong.
func TestSameIDInTwoCollectionsIsTwoDocuments(t *testing.T) {
	list := func(ns string) Query {
		q, ok := ParseFind(ns, raw(t, bson.D{
			{Key: "find", Value: ns[len("shop."):]},
			{Key: "filter", Value: bson.D{{Key: "category", Value: "a"}}},
			{Key: "sort", Value: bson.D{{Key: "_id", Value: 1}}},
			{Key: "limit", Value: int32(5)},
		}))
		if !ok {
			t.Fatal("a listing was not understood")
		}
		return q
	}
	qa, qb := list("shop.alpha"), list("shop.beta")
	c := New(1 << 20)
	c.install(qa, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2))}, true, 0)
	c.install(qb, []bson.Raw{raw(t, product("p1", "a", 7)), raw(t, product("p2", "a", 8))}, true, 0)
	// p1 leaves category a in alpha only.
	applyAll(c, Change{NS: "shop.alpha", Op: "update", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "b", 1)),
		Updated: []string{"category"}, At: bson.Timestamp{T: 5}})
	got, hit := c.Get(qb)
	if !hit {
		t.Fatal("beta's list was dropped by a change in alpha")
	}
	if ids := ids(t, got); fmt.Sprint(ids) != "[p1 p2]" {
		t.Errorf("beta's list is %v after alpha's p1 moved, want [p1 p2]", ids)
	}
	if got, hit := c.Get(qa); hit {
		if ids := ids(t, got); fmt.Sprint(ids) != "[p2]" {
			t.Errorf("alpha's list is %v, want [p2]", ids)
		}
	}
}

// A head that is not the whole list ends where the documents it does not
// hold begin, and one of them may tie with its last member: with an index on
// {cat, price, rank}, A, B at prices 1 and 2 becomes A, C when B's rank moves
// past C's, both at price 2. The last member changing is a place the plan
// decides, not the cache.
func TestIncompleteHeadEdgeIsATie(t *testing.T) {
	q := listQuery(t, "a", 2)
	c := New(1 << 20)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1)), raw(t, product("p2", "a", 2))}, false, 0)
	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p2"), Doc: raw(t, product("p2", "a", 2)),
		Updated: []string{"stock"}, At: bson.Timestamp{T: 5}})
	if got, hit := c.Get(q); hit {
		t.Errorf("served %v after the last member of an incomplete head changed; what follows it may tie", ids(t, got))
	}
}

// applyAll is the stream handing over one change and then the end of its
// batch, which closes the change's time.
func applyAll(c *Cache, ch Change) {
	c.Apply(ch)
	c.Advance(ch.At)
}

// Tokens captured from 8.0: a high-water mark and an event's own.
func TestEventToken(t *testing.T) {
	tok := func(data string) bson.Raw { return raw(t, bson.D{{Key: "_data", Value: data}}) }
	if eventToken(tok("826ADEBEAD000001BE2B0429296E1404")) {
		t.Error("a high-water mark read as an event's token")
	}
	if !eventToken(tok("826ADEBEAD0000003B2B042C01002B026E5A1004781096AA43A0440DBA06E5AD30416FF2463C6F7065726174696F6E54797065003C696E736572740046646F63756D656E744B65790046645F696400646ADEBEAD6A2C02BF8E9A5C0F000004")) {
		t.Error("an event's token read as a high-water mark")
	}
	for _, c := range []struct {
		n, size int
		first   bool
		biggest int
		want    bool
		why     string
	}{
		{100, 1 << 20, true, 1 << 10, false, "a first batch short of 101"},
		{101, 0, true, 1 << 10, true, "a first batch of 101"},
		{500, 1 << 20, false, 1 << 10, false, "a getMore of 500 small events"},
		{1, 12 << 20, false, 1 << 10, true, "a batch within one event of 16MB"},
		{1, 9 << 20, false, 9 << 20, true, "one 9MB event, with an _id of megabytes"},
		{1, 9 << 20, false, 1 << 10, false, "9MB of small events"},
	} {
		if got := cutShort(c.n, c.size, c.first, c.biggest); got != c.want {
			t.Errorf("%s: cutShort %v, want %v", c.why, got, c.want)
		}
	}
}

// A shape whose lookups almost never hit stops asking for fills, and one that
// is answered from does not. See rest.
func TestShapeThatNeverRepeatsRests(t *testing.T) {
	c := New(1 << 20)
	for i := range restSample {
		c.Get(listQuery(t, fmt.Sprintf("c%d", i), 3))
	}
	if got := c.Rests.Load(); got != 1 {
		t.Fatalf("after %d lookups of different keys, %d shapes rested, want 1", restSample, got)
	}
	before := c.Rested.Load()
	c.Get(listQuery(t, "new", 3))
	if c.Rested.Load() != before+1 {
		t.Fatal("a resting shape still asked for a fill")
	}
	if c.Filling(listQuery(t, "new", 3)) {
		t.Fatal("a resting shape's miss was queued for a fill")
	}

	// It is judged again once the rest is over, with fills back on. No fill
	// workers run here, so the queue the first lookups filled is emptied.
	for len(c.fillq) > 0 {
		<-c.fillq
	}
	now := time.Now().Add(restFor + time.Second)
	c.now = func() time.Time { return now }
	c.Get(listQuery(t, "later", 3))
	if !c.Filling(listQuery(t, "later", 3)) {
		t.Fatal("the shape was still resting after restFor")
	}
}

func TestShapeThatRepeatsKeepsFilling(t *testing.T) {
	c := New(1 << 20)
	q := listQuery(t, "a", 3)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
	for range restSample {
		if _, hit := c.Get(q); !hit {
			t.Fatal("the installed listing missed")
		}
	}
	if got := c.Rests.Load(); got != 0 {
		t.Fatalf("a shape answered every time was rested %d times", got)
	}
}

// A filter on _id matches one document at most, and one document has one
// order. Every member change dropped unsorted lists, these included, so the
// store's updateOne({_id}) threw away the point read of the order it updated
// though the stream carried the whole new document: on staging 421,454
// entries dropped for 481,594 filled.
func TestPointReadKeepsItsDocumentThroughAnUpdate(t *testing.T) {
	q, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "p1"}}},
		{Key: "limit", Value: int32(1)},
	}))
	if !ok {
		t.Fatal("a point read was not understood")
	}
	c := New(1 << 20)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
	applyAll(c, Change{NS: "shop.products", Op: "update", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 9)),
		Updated: []string{"price"}, At: bson.Timestamp{T: 5}})
	got, hit := c.Get(q)
	if !hit {
		t.Fatal("an update to the one document a point read holds dropped it")
	}
	if p := bson.Raw(got).Lookup("cursor", "firstBatch", "0", "price").Double(); p != 9 {
		t.Errorf("after the update the point read answers price %v, want 9", p)
	}

	// Its fill's replay is the other way a change reaches it.
	f := &inflight{q: q, key: q.entryKey(), p0: bson.Timestamp{T: 10}, buf: []Change{
		{NS: "shop.products", Op: "update", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 7)),
			Updated: []string{"price"}, At: bson.Timestamp{T: 11}},
	}}
	c2 := New(1 << 20)
	c2.installAt(f, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0, time.Time{})
	got, hit = c2.Get(q)
	if !hit {
		t.Fatal("a buffered update to the one document a point read holds dropped it")
	}
	if p := bson.Raw(got).Lookup("cursor", "firstBatch", "0", "price").Double(); p != 7 {
		t.Errorf("after the replayed update the point read answers price %v, want 7", p)
	}

	// Absent, it is filled by the insert that creates it.
	c3 := New(1 << 20)
	c3.install(q, nil, true, 0)
	applyAll(c3, Change{NS: "shop.products", Op: "insert", ID: strVal(t, "p1"), Doc: raw(t, product("p1", "a", 3)), At: bson.Timestamp{T: 5}})
	got, hit = c3.Get(q)
	if !hit {
		t.Fatal("an insert of the document a point read found missing dropped it")
	}
	if g := ids(t, got); fmt.Sprint(g) != "[p1]" {
		t.Errorf("after the insert the point read answers %v, want [p1]", g)
	}
}

// A read of one _id that the fast tier holds is answered by the fast tier
// alone, archive or not, and every change to that document reaches the
// stream, so its entry is kept as an untiered one is. One the fast tier did
// not hold rests on the archive and is asked for again after tieredTTL.
func TestPointReadTheFastTierHoldsDoesNotExpire(t *testing.T) {
	q, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "p1"}}},
		{Key: "limit", Value: int32(1)},
	}))
	if !ok {
		t.Fatal("a point read was not understood")
	}
	for _, held := range []bool{true, false} {
		c := New(1 << 20)
		c.Tiers(func(string) bool { return true }, nil, nil)
		c.TakeTieredPointReads(true)
		t0 := time.Unix(1_000_000, 0)
		clock := t0
		c.now = func() time.Time { return clock }
		f := &inflight{q: q, key: q.entryKey(), p0: bson.Timestamp{T: 10}}
		var r fillResult
		if held {
			r = c.proveFill(context.Background(), fillResult{f: f}, nil, []bson.Raw{raw(t, product("p1", "a", 1))}, 1)
		} else {
			// What mergeFill returns when the archive answered it.
			f.merged = true
			r = fillResult{f: f, docs: []bson.Raw{raw(t, product("p1", "a", 1))}, complete: true, ok: true}
		}
		if !r.ok || r.unproven {
			t.Fatalf("held=%v: the fill was not taken", held)
		}
		c.installAt(f, r.docs, r.complete, r.n, r.until)
		clock = t0.Add(tieredTTL + time.Millisecond)
		if _, hit := c.Get(q); hit != held {
			t.Errorf("held=%v: served=%v past tieredTTL", held, hit)
		}
	}

	// With another field beside the _id, an update can leave the document in
	// the fast tier and out of the answer, and then the archive decides.
	q2, ok := ParseFind("shop.products", raw(t, bson.D{
		{Key: "find", Value: "products"},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: "p1"}, {Key: "category", Value: "a"}}},
		{Key: "limit", Value: int32(1)},
	}))
	if !ok {
		t.Fatal("a point read with a second field was not understood")
	}
	c := New(1 << 20)
	c.Tiers(func(string) bool { return true }, nil, nil)
	t0 := time.Unix(1_000_000, 0)
	clock := t0
	c.now = func() time.Time { return clock }
	f := &inflight{q: q2, key: q2.entryKey(), p0: bson.Timestamp{T: 10}}
	r := c.proveFill(context.Background(), fillResult{f: f}, nil, []bson.Raw{raw(t, product("p1", "a", 1))}, 1)
	c.installAt(f, r.docs, r.complete, r.n, r.until)
	if _, hit := c.Get(q2); !hit {
		t.Fatal("_id and category: not served when filled")
	}
	clock = t0.Add(tieredTTL + time.Millisecond)
	if _, hit := c.Get(q2); hit {
		t.Error("_id and category: served past tieredTTL")
	}
}

// TestTieredPointReadsPassed: a find of one _id alone on a tiered namespace is
// left to mongod unless TakeTieredPointReads, even with an entry that would
// answer it, and counted. On an untiered namespace, and with more than the _id
// in the filter or an $in, it is taken as before.
func TestTieredPointReadsPassed(t *testing.T) {
	find := func(ns string, filter bson.D) Query {
		t.Helper()
		_, coll := splitNS(ns)
		q, ok := ParseFind(ns, raw(t, bson.D{
			{Key: "find", Value: coll},
			{Key: "filter", Value: filter},
			{Key: "limit", Value: int32(1)},
		}))
		if !ok {
			t.Fatalf("%v not understood", filter)
		}
		return q
	}
	point := find("shop.orders", bson.D{{Key: "_id", Value: "p1"}})
	both := find("shop.orders", bson.D{{Key: "_id", Value: "p1"}, {Key: "category", Value: "a"}})
	in := find("shop.orders", bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: bson.A{"p1"}}}}})
	other := find("shop.orders", bson.D{{Key: "category", Value: "a"}})
	untiered := find("shop.products", bson.D{{Key: "_id", Value: "p1"}})
	tiered := func(ns string) bool { return ns == "shop.orders" }

	for _, take := range []bool{false, true} {
		c := New(1 << 20)
		c.Tiers(tiered, nil, nil)
		c.TakeTieredPointReads(take)
		for _, q := range []Query{point, both, in, other, untiered} {
			f := &inflight{q: q, key: q.entryKey(), p0: bson.Timestamp{T: 10}}
			c.installAt(f, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0, time.Time{})
		}
		want := map[string]bool{"point": take, "both": true, "in": true, "other": true, "untiered": true}
		for name, q := range map[string]Query{"point": point, "both": both, "in": in, "other": other, "untiered": untiered} {
			if passed := c.Passes(q); passed == want[name] {
				t.Errorf("take=%v %s: Passes=%v", take, name, passed)
			}
			if _, hit := c.Get(q); hit != want[name] {
				t.Errorf("take=%v %s: hit=%v, want %v", take, name, hit, want[name])
			}
		}
		wantPassed := int64(1)
		if take {
			wantPassed = 0
		}
		if got := c.Stats().Passed; got != wantPassed {
			t.Errorf("take=%v: Passed=%d, want %d", take, got, wantPassed)
		}
	}
}

// TestPassesFindNeverSkipsWhatCouldBeAnswered: PassesFind reads the bytes
// before ParseFind, so it must only pass a find the parsed query would also
// leave alone: one Passes takes, or one ParseFind does not understand. Over
// random filters, and for the shapes the cache does answer.
func TestPassesFindNeverSkipsWhatCouldBeAnswered(t *testing.T) {
	tiered := func(ns string) bool { return ns == "shop.orders" }
	c := New(1 << 20)
	c.Tiers(tiered, nil, nil)
	ref := New(1 << 20)
	ref.Tiers(tiered, nil, nil)
	vals := []any{int32(1), "p1", bson.D{{Key: "$in", Value: bson.A{"p1"}}}, bson.D{{Key: "$gte", Value: 3}},
		bson.D{{Key: "$eq", Value: 1}}, bson.A{1, 2}, nil, bson.D{}}
	fields := []string{"_id", "category", "$or", "a.b"}
	rng := rand.New(rand.NewSource(4))
	passed := 0
	for i := 0; i < 5000; i++ {
		filter := bson.D{}
		for n := rng.Intn(3); n >= 0; n-- {
			filter = append(filter, bson.E{Key: fields[rng.Intn(len(fields))], Value: vals[rng.Intn(len(vals))]})
		}
		for _, ns := range []string{"shop.orders", "shop.products"} {
			_, coll := splitNS(ns)
			cmd := raw(t, bson.D{{Key: "find", Value: coll}, {Key: "filter", Value: filter}, {Key: "limit", Value: int32(1)}})
			if !c.PassesFind(ns, cmd) {
				continue
			}
			passed++
			if q, ok := ParseFind(ns, cmd); ok && !ref.Passes(q) {
				t.Fatalf("%s %v: passed from bytes, but parsed it is a query the cache answers", ns, filter)
			}
		}
	}
	if passed == 0 {
		t.Fatal("nothing passed: the test checks nothing")
	}
	for _, f := range []bson.D{
		{{Key: "_id", Value: bson.D{{Key: "$in", Value: bson.A{"p1"}}}}},
		{{Key: "_id", Value: "p1"}, {Key: "category", Value: "a"}},
		{{Key: "category", Value: "a"}},
	} {
		if c.PassesFind("shop.orders", raw(t, bson.D{{Key: "find", Value: "orders"}, {Key: "filter", Value: f}})) {
			t.Errorf("%v passed", f)
		}
	}
	point := raw(t, bson.D{{Key: "find", Value: "orders"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: "p1"}}}})
	if !c.PassesFind("shop.orders", point) {
		t.Error("a tiered point read was not passed")
	}
	if c.PassesFind("shop.products", point) {
		t.Error("an untiered point read was passed")
	}
	c.TakeTieredPointReads(true)
	if c.PassesFind("shop.orders", point) {
		t.Error("passed with tiered_point_reads on")
	}
}

// A tiered entry that lived to its expiry was asked for, so its refill goes
// ahead on the first miss after it, without waiting for the doorkeeper's
// second. Made to wait, every tiered report went to mongod twice per tieredTTL.
func TestExpiredTieredEntryRefillsOnFirstMiss(t *testing.T) {
	c := New(1 << 20)
	c.Tiers(func(string) bool { return true }, nil, nil)
	t0 := time.Unix(1_000_000, 0)
	clock := t0
	c.now = func() time.Time { return clock }
	q := listQuery(t, "a", 1)
	c.install(q, []bson.Raw{raw(t, product("p1", "a", 1))}, true, 0)
	if _, hit := c.Get(q); !hit {
		t.Fatal("not served when filled")
	}
	clock = t0.Add(tieredTTL + time.Millisecond)
	if _, hit := c.Get(q); hit {
		t.Fatal("served past tieredTTL")
	}
	if !c.Filling(q) {
		t.Fatal("an expired entry waited for a second miss to be filled again")
	}
}

// An entry filled from the fast tier alone says so on every answer, so the
// router can ask the claim again, and Forget makes the next ask a miss. A
// claim that moves back changes no document, so nothing in the stream would
// ever drop it: testfuzz's false claim was answered 30 for nine seconds after
// the true claim, and its 50, were back.
func TestFastOnlyEntrySaysSoAndCanBeForgotten(t *testing.T) {
	c := New(1 << 20)
	q, ok := ParseCount("shop.products", raw(t, bson.D{
		{Key: "count", Value: "products"},
		{Key: "query", Value: bson.D{{Key: "category", Value: "a"}}},
	}))
	if !ok {
		t.Fatal("a count was not understood")
	}
	f := &inflight{q: q, key: q.entryKey(), p0: bson.Timestamp{T: 10}, fastOnly: true}
	c.installAt(f, nil, true, 5, time.Time{})
	_, pos, hit := c.GetAt(q)
	if !hit || !pos.FastOnly {
		t.Fatalf("hit %v, FastOnly %v: a fast tier fill must say so", hit, pos.FastOnly)
	}
	if got := q.Filter(); len(got) != 1 || got[0].Key != "category" {
		t.Fatalf("Filter() = %v, want the count's own filter", got)
	}
	c.Forget(q)
	if _, _, hit := c.GetAt(q); hit {
		t.Fatal("a forgotten entry still answered")
	}

	g := &inflight{q: q, key: q.entryKey(), p0: bson.Timestamp{T: 10}}
	c.installAt(g, nil, true, 5, time.Time{})
	if _, pos, hit := c.GetAt(q); !hit || pos.FastOnly {
		t.Fatalf("hit %v, FastOnly %v: a fill that read both tiers is not fast only", hit, pos.FastOnly)
	}
}

func countQuery(tb testing.TB, ns, cat string) Query {
	b, err := bson.Marshal(bson.D{
		{Key: "aggregate", Value: "products"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$match", Value: bson.D{{Key: "category", Value: cat}}}},
			bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
		}},
		{Key: "cursor", Value: bson.D{}},
	})
	if err != nil {
		tb.Fatal(err)
	}
	q, ok := ParseCountAgg(ns, b)
	if !ok {
		tb.Fatal("countDocuments was not understood")
	}
	return q
}

// A delete drops the counts of its namespace from the per-namespace index,
// and only those: tc-myr.
func TestDeleteDropsOnlyItsNamespacesCounts(t *testing.T) {
	c := New(1 << 24)
	a, b := countQuery(t, "shop.products", "a"), countQuery(t, "shop.products", "b")
	other := countQuery(t, "shop.archive", "a")
	for _, q := range []Query{a, b, other} {
		c.install(q, nil, true, 4)
	}
	for i := 0; i < 50; i++ {
		c.install(listQuery(t, fmt.Sprintf("c%d", i), 5), nil, true, 0)
	}
	if n := len(c.counts["shop.products"]); n != 2 {
		t.Fatalf("%d counts indexed for shop.products, want 2", n)
	}
	applyAll(c, Change{NS: "shop.products", Op: "delete", ID: strVal(t, "p7"), At: bson.Timestamp{T: 5}})
	if _, hit := c.Get(a); hit {
		t.Fatal("a count survived a delete in its namespace")
	}
	if _, hit := c.Get(b); hit {
		t.Fatal("the second count survived a delete in its namespace")
	}
	if _, hit := c.Get(other); !hit {
		t.Fatal("a delete dropped another namespace's count")
	}
	if _, hit := c.Get(listQuery(t, "c7", 5)); !hit {
		t.Fatal("a delete of a document no listing held dropped a listing")
	}
	if len(c.counts["shop.products"]) != 0 || len(c.counts["shop.archive"]) != 1 {
		t.Fatalf("index left at %v", c.counts)
	}
}

// A delete with 100,000 entries cached, one of them a count.
func BenchmarkDeleteAmongManyEntries(b *testing.B) {
	c := New(1 << 34)
	for i := 0; i < 100_000; i++ {
		q, _ := ParseFind("shop.products", func() bson.Raw {
			r, _ := bson.Marshal(bson.D{{Key: "find", Value: "products"}, {Key: "filter", Value: bson.D{{Key: "category", Value: fmt.Sprintf("c%d", i)}}},
				{Key: "sort", Value: bson.D{{Key: "price", Value: 1}}}, {Key: "limit", Value: int32(5)}})
			return r
		}())
		c.install(q, nil, true, 0)
	}
	q := countQuery(b, "shop.products", "a")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.install(q, nil, true, 4)
		c.Apply(Change{NS: "shop.products", Op: "delete", ID: bson.RawValue{Type: bson.TypeInt32, Value: []byte{1, 0, 0, 0}}, At: bson.Timestamp{T: uint32(10 + i)}})
	}
}

// A count is held by an update only through a field it filters by, and by
// every delete: tc-2y3, every status change of a store held every report.
func TestCountsHeldOnlyByTheirFields(t *testing.T) {
	c := New(1 << 20)
	c.SetMaxStaleness(0)
	q := countQuery(t, "shop.products", "a")
	c.install(q, nil, true, 4)
	other := listQuery(t, "z", 2)
	c.install(other, nil, true, 0)
	c.Advance(bson.Timestamp{T: 10})
	served := func(q Query) bool { _, hit := c.Get(q); return hit }
	if !served(q) {
		t.Fatal("not installed")
	}
	note := func(fields []string, at uint32) {
		c.NoteWrites([]WriteNote{{NS: "shop.products", IDs: []bson.RawValue{strVal(t, "p1")}, Fields: fields}}, bson.Timestamp{T: at})
	}
	note([]string{"stock"}, 20)
	if !served(q) {
		t.Fatal("a count over category was held by a stock change")
	}
	note([]string{"category"}, 30)
	if served(q) {
		t.Fatal("a count over category was served before the stream applied a category change")
	}
	if served(other) {
		t.Fatal("a category change, which can move the document into any category, left a listing by category served")
	}
	c.Advance(bson.Timestamp{T: 30})
	if !served(q) {
		t.Fatal("still held after the stream applied the write")
	}
	note(nil, 40)
	if served(q) {
		t.Fatal("a count was served before the stream applied a delete")
	}
}

// A shape filled more often than it is answered from rests even when it hits
// more than restHitPermille: its fills read more than its hits saved.
func TestShapeFilledMoreThanItHitsRests(t *testing.T) {
	c := New(1 << 26)
	for i := range restFillSample {
		q := listQuery(t, fmt.Sprintf("c%d", i), 3)
		c.Get(q)
		c.install(q, []bson.Raw{raw(t, product(fmt.Sprintf("p%d", i), fmt.Sprintf("c%d", i), 1))}, true, 0)
		if i%4 == 0 {
			if _, hit := c.Get(q); !hit {
				t.Fatal("an installed listing missed")
			}
		}
	}
	if got := c.Rests.Load(); got != 1 {
		t.Fatalf("a shape hit a quarter as often as it was filled was rested %d times, want 1", got)
	}

	// One hit per fill pays for itself.
	c2 := New(1 << 26)
	for i := range restFillSample {
		q := listQuery(t, fmt.Sprintf("c%d", i), 3)
		c2.Get(q)
		c2.install(q, []bson.Raw{raw(t, product(fmt.Sprintf("p%d", i), fmt.Sprintf("c%d", i), 1))}, true, 0)
		c2.Get(q)
		c2.Get(q)
	}
	if got := c2.Rests.Load(); got != 0 {
		t.Fatalf("a shape answered twice per fill was rested %d times", got)
	}
}
