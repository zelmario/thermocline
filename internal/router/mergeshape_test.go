package router

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func findCmd(t *testing.T, filter, sort bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(bson.D{{Key: "find", Value: "orders"}, {Key: "filter", Value: filter},
		{Key: "sort", Value: sort}, {Key: "limit", Value: int32(10)}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Values are not shape; fields, operators and the sort are.
func TestMergeShapeOf(t *testing.T) {
	byAt := bson.D{{Key: "at", Value: -1}}
	a := mergeShapeOf("s.o", findCmd(t, bson.D{{Key: "customer", Value: 1}}, byAt))
	b := mergeShapeOf("s.o", findCmd(t, bson.D{{Key: "customer", Value: 2}}, byAt))
	if a != b {
		t.Fatal("two customers' orders are different shapes")
	}
	if a == mergeShapeOf("s.o", findCmd(t, bson.D{{Key: "status", Value: "pending"}}, byAt)) {
		t.Fatal("a filter on another field is the same shape")
	}
	if a == mergeShapeOf("s.o", findCmd(t, bson.D{{Key: "customer", Value: 1}}, bson.D{{Key: "at", Value: 1}})) {
		t.Fatal("another sort is the same shape")
	}
	rng := func(op string) mergeShapeKey {
		return mergeShapeOf("s.o", findCmd(t, bson.D{{Key: "at", Value: bson.D{{Key: op, Value: 5}}}}, byAt))
	}
	if rng("$gte") == rng("$lt") {
		t.Fatal("two operators are the same shape")
	}
	if a == mergeShapeOf("s.other", findCmd(t, bson.D{{Key: "customer", Value: 1}}, byAt)) {
		t.Fatal("two namespaces are the same shape")
	}
	or := func(v int) mergeShapeKey {
		return mergeShapeOf("s.o", findCmd(t, bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "a", Value: v}}, bson.D{{Key: "b", Value: bson.D{{Key: "$gt", Value: v}}}}}}}, byAt))
	}
	if or(1) != or(2) {
		t.Fatal("an $or with other values is another shape")
	}
}

// Past the bound a new shape shares its namespace's score.
func TestMergeScoreBounded(t *testing.T) {
	r := &Router{}
	r.mergeShapes.Store(maxMergeShapes)
	r.noteMerge(mergeShapeKey{ns: "s.o", shape: 1}, 2)
	if got := r.mergeScore(mergeShapeKey{ns: "s.o", shape: 2}).Load(); got != 2 {
		t.Fatalf("score past the bound = %d, want the namespace's 2", got)
	}
}
