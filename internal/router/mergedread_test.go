package router

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMergePlanOf(t *testing.T) {
	doc := func(d bson.D) bson.Raw {
		b, err := bson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	find := func(extra ...bson.E) bson.Raw {
		d := bson.D{{Key: "find", Value: "orders"}, {Key: "filter", Value: bson.D{{Key: "a", Value: 1}}}}
		return doc(append(d, extra...))
	}
	limit := func(n int32) bson.E { return bson.E{Key: "limit", Value: n} }
	sortBy := bson.E{Key: "sort", Value: bson.D{{Key: "n", Value: -1}}}
	for _, tc := range []struct {
		name  string
		cmd   bson.Raw
		ok    bool
		limit int
		keys  int
	}{
		{"sorted with a limit", find(sortBy, limit(8)), true, 8, 1},
		{"unsorted with a limit", find(limit(20)), true, 20, 0},
		{"unsorted without a limit", find(), false, 0, 0},
		{"sorted without a limit", find(sortBy), false, 0, 0},
		{"limit over the bound", find(limit(mergeMaxLimit + 1)), false, 0, 0},
		{"unsorted with a skip", find(limit(20), bson.E{Key: "skip", Value: int32(5)}), false, 0, 0},
		{"unsorted with a hint", find(limit(20), bson.E{Key: "hint", Value: bson.D{{Key: "a", Value: 1}}}), false, 0, 0},
		{"unsorted, batch smaller than the limit", find(limit(20), bson.E{Key: "batchSize", Value: int32(5)}), true, 20, 0},
		{"negative batch size", find(limit(20), bson.E{Key: "batchSize", Value: int32(-1)}), false, 0, 0},
		{"unsorted, _id projected out", find(limit(20), bson.E{Key: "projection", Value: bson.D{{Key: "_id", Value: 0}}}), false, 0, 0},
		{"unsorted, a field kept", find(limit(20), bson.E{Key: "projection", Value: bson.D{{Key: "a", Value: 1}}}), true, 20, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, ok := mergePlanOf(tc.cmd)
			if ok != tc.ok {
				t.Fatalf("ok = %v, want %v", ok, tc.ok)
			}
			if ok && (p.limit != tc.limit || len(p.sort) != tc.keys) {
				t.Fatalf("plan = limit %d, %d sort keys; want %d, %d", p.limit, len(p.sort), tc.limit, tc.keys)
			}
		})
	}
}

// Unsorted, the merge is the union of both sides with the fast tier's copy of
// a document winning, cut to the limit.
func TestMergeUnsorted(t *testing.T) {
	d := func(id int32, v string) bson.Raw {
		b, _ := bson.Marshal(bson.D{{Key: "_id", Value: id}, {Key: "v", Value: v}})
		return b
	}
	fast := []bson.Raw{d(3, "fast"), d(1, "fast")}
	archived := []bson.Raw{d(1, "archive"), d(2, "archive"), d(4, "archive")}
	ids := func(a bson.A) (out []string) {
		for _, x := range a {
			r := x.(bson.Raw)
			out = append(out, r.Lookup("_id").String()+":"+r.Lookup("v").StringValue())
		}
		return out
	}

	got, ok := mergeSorted(fast, archived, mergePlan{limit: 10})
	if !ok {
		t.Fatal("refused")
	}
	want := []string{`{"$numberInt":"3"}:fast`, `{"$numberInt":"1"}:fast`, `{"$numberInt":"2"}:archive`, `{"$numberInt":"4"}:archive`}
	if g := ids(got); len(g) != len(want) {
		t.Fatalf("got %v, want %v", g, want)
	} else {
		for i := range want {
			if g[i] != want[i] {
				t.Fatalf("got %v, want %v", g, want)
			}
		}
	}

	got, _ = mergeSorted(fast, archived, mergePlan{limit: 3})
	if len(got) != 3 {
		t.Fatalf("limit 3 gave %d documents", len(got))
	}
	for _, s := range ids(got) {
		if s == `{"$numberInt":"1"}:archive` {
			t.Fatal("the archive's copy of a document the fast tier holds was kept")
		}
	}
}

// A merged answer larger than its first batch is served from memory by
// getMore, a batch at a time, and says when it is done.
func TestArchiveCursorFromMemory(t *testing.T) {
	ac := &archiveCursor{rest: bson.A{1, 2, 3, 4, 5}}
	for _, want := range []struct {
		n    int
		more bool
	}{{2, true}, {2, true}, {1, false}, {0, false}} {
		b, more, err := ac.read(context.Background(), 2)
		if err != nil || len(b) != want.n || more != want.more {
			t.Fatalf("read gave %d, more %v, err %v; want %d, more %v", len(b), more, err, want.n, want.more)
		}
	}
	ac.close(context.Background())
	if b, more, _ := ac.read(context.Background(), 2); len(b) != 0 || more {
		t.Fatal("a closed cursor still served documents")
	}
}
