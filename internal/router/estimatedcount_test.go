package router

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestUnpredicatedCount(t *testing.T) {
	cases := []struct {
		cmd  bson.D
		want bool
	}{
		{bson.D{{Key: "count", Value: "c"}}, true},
		{bson.D{{Key: "count", Value: "c"}, {Key: "query", Value: bson.D{}}}, true},
		{bson.D{{Key: "count", Value: "c"}, {Key: "query", Value: bson.D{}}, {Key: "skip", Value: int32(0)}, {Key: "limit", Value: int64(0)}}, true},
		{bson.D{{Key: "count", Value: "c"}, {Key: "query", Value: bson.D{{Key: "a", Value: 1}}}}, false},
		{bson.D{{Key: "count", Value: "c"}, {Key: "skip", Value: int32(5)}}, false},
		{bson.D{{Key: "count", Value: "c"}, {Key: "limit", Value: int32(5)}}, false},
		{bson.D{{Key: "count", Value: "c"}, {Key: "hint", Value: "_id_"}}, false},
		{bson.D{{Key: "count", Value: "c"}, {Key: "query", Value: int32(5)}}, false},
	}
	for _, c := range cases {
		raw, _ := bson.Marshal(c.cmd)
		if got := unpredicatedCount(raw); got != c.want {
			t.Errorf("%v: got %v, want %v", c.cmd, got, c.want)
		}
	}
}

func TestCountDocumentsShape(t *testing.T) {
	m := func(v bson.D) bson.D { return bson.D{{Key: "$match", Value: v}} }
	g := func(id any, name string, sum any) bson.D {
		return bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: id}, {Key: name, Value: bson.D{{Key: "$sum", Value: sum}}}}}}
	}
	cases := []struct {
		name string
		pipe bson.A
		want bool
	}{
		{"driver shape", bson.A{m(bson.D{{Key: "a", Value: 1}}), g(int32(1), "n", int32(1))}, true},
		{"no match", bson.A{g(nil, "n", int32(1))}, true},
		{"group by a field", bson.A{m(bson.D{}), g("$a", "n", int32(1))}, false},
		{"sum of a field", bson.A{m(bson.D{}), g(int32(1), "n", "$x")}, false},
		{"sum of two", bson.A{m(bson.D{}), g(int32(1), "n", int32(2))}, false},
		{"a skip between", bson.A{m(bson.D{}), bson.D{{Key: "$skip", Value: 5}}, g(int32(1), "n", int32(1))}, false},
		{"a match only", bson.A{m(bson.D{})}, false},
	}
	for _, c := range cases {
		raw, _ := bson.Marshal(bson.D{{Key: "aggregate", Value: "c"}, {Key: "pipeline", Value: c.pipe}})
		_, _, _, _, got := countDocumentsShape(raw)
		if got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
	raw, _ := bson.Marshal(bson.D{{Key: "aggregate", Value: "c"}, {Key: "pipeline", Value: bson.A{}}, {Key: "hint", Value: "_id_"}})
	if subtractable(raw) {
		t.Errorf("a hint is not subtractable")
	}
}

// The total takes the type of the 1 summed, as mongod types it: tc-1fg, a
// {$sum: 1.0} answered as an int where mongod 8.0 answers a double.
func TestCountValueTakesTheSummedType(t *testing.T) {
	g := func(sum any) bson.Raw {
		raw, _ := bson.Marshal(bson.D{{Key: "aggregate", Value: "c"}, {Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "n", Value: bson.D{{Key: "$sum", Value: sum}}}}}}}}})
		return raw
	}
	for _, c := range []struct {
		name string
		sum  any
		n    int64
		want any
	}{
		{"int", int32(1), 7, int32(7)},
		{"int past int32", int32(1), 1 << 40, int64(1 << 40)},
		{"long", int64(1), 7, int64(7)},
		{"double", 1.0, 7, 7.0},
	} {
		_, _, _, one, ok := countDocumentsShape(g(c.sum))
		if !ok {
			t.Fatalf("%s: not a count", c.name)
		}
		if got := countValue(c.n, one); got != c.want {
			t.Errorf("%s: %T %v, want %T %v", c.name, got, got, c.want, c.want)
		}
	}
	if _, _, _, _, ok := countDocumentsShape(g(bson.NewDecimal128(0, 1))); ok {
		t.Error("a decimal 1 was taken as a count")
	}
}
