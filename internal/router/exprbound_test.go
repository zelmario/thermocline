package router

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestExprBound pins which $expr filters bound a read. A lower bound alone
// does not: an aggregation $gte against a date also matches Timestamp, regex
// and MaxKey values, measured on 8.0, and no claim covers those.
func TestExprBound(t *testing.T) {
	T := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	T2 := T.Add(48 * time.Hour)
	oid := bson.NewObjectIDFromTimestamp(T)
	cases := []struct {
		name   string
		filter bson.D
		age    string
		want   bool
	}{
		{"gte alone", bson.D{{Key: "$expr", Value: bson.D{{Key: "$gte", Value: bson.A{"$createdAt", T}}}}}, "createdAt", false},
		{"gte and lt", bson.D{{Key: "$expr", Value: bson.D{{Key: "$and", Value: bson.A{
			bson.D{{Key: "$gte", Value: bson.A{"$createdAt", T}}},
			bson.D{{Key: "$lt", Value: bson.A{"$createdAt", T2}}}}}}}}, "createdAt", true},
		{"reversed args", bson.D{{Key: "$expr", Value: bson.D{{Key: "$and", Value: bson.A{
			bson.D{{Key: "$lte", Value: bson.A{T, "$createdAt"}}},
			bson.D{{Key: "$gt", Value: bson.A{T2, "$createdAt"}}}}}}}}, "createdAt", true},
		{"eq", bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$createdAt", T}}}}}, "createdAt", true},
		{"eq literal", bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$createdAt", bson.D{{Key: "$literal", Value: T}}}}}}}, "createdAt", true},
		{"in dates", bson.D{{Key: "$expr", Value: bson.D{{Key: "$in", Value: bson.A{"$createdAt", bson.A{T2, T}}}}}}, "createdAt", true},
		{"in mixed", bson.D{{Key: "$expr", Value: bson.D{{Key: "$in", Value: bson.A{"$createdAt", bson.A{T, "x"}}}}}}, "createdAt", false},
		{"other field", bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$shippedAt", T}}}}}, "createdAt", false},
		{"or one uncapped", bson.D{{Key: "$expr", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "$eq", Value: bson.A{"$createdAt", T}}},
			bson.D{{Key: "$gte", Value: bson.A{"$createdAt", T2}}}}}}}}, "createdAt", false},
		{"or both capped", bson.D{{Key: "$expr", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "$eq", Value: bson.A{"$createdAt", T}}},
			bson.D{{Key: "$eq", Value: bson.A{"$createdAt", T2}}}}}}}}, "createdAt", true},
		{"objectid range", bson.D{{Key: "$expr", Value: bson.D{{Key: "$and", Value: bson.A{
			bson.D{{Key: "$gte", Value: bson.A{"$_id", oid}}},
			bson.D{{Key: "$lt", Value: bson.A{"$_id", bson.NewObjectIDFromTimestamp(T2)}}}}}}}}, "", true},
		{"date against objectid age", bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$_id", T}}}}}, "", false},
		{"dotted field", bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$a.b", T}}}}}, "a.b", false},
		{"inside a plain $and", bson.D{{Key: "$and", Value: bson.A{bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$createdAt", T}}}}}}}}, "createdAt", true},
	}
	for _, c := range cases {
		raw, err := bson.Marshal(c.filter)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := lowerTimeBound(raw, c.age, true)
		if ok != c.want {
			t.Errorf("%s: bounded=%v want %v", c.name, ok, c.want)
			continue
		}
		if ok && !got.Equal(T) {
			t.Errorf("%s: bound %v want %v", c.name, got, T)
		}
	}
}
