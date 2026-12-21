package router

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// What listIndexes reports and createIndexes must not be sent is dropped, and
// every option the application chose is kept as it was listed.
func TestCleanSpec(t *testing.T) {
	got := cleanSpec(bson.D{
		{Key: "v", Value: int32(2)},
		{Key: "key", Value: bson.D{{Key: "code", Value: int32(1)}}},
		{Key: "name", Value: "code_1"},
		{Key: "ns", Value: "shop.tickets"},
		{Key: "unique", Value: true},
		{Key: "partialFilterExpression", Value: bson.D{{Key: "a", Value: bson.D{{Key: "$gt", Value: int32(0)}}}}},
	})
	if got.name != "code_1" {
		t.Fatalf("name = %q", got.name)
	}
	want := []string{"key", "name", "unique", "partialFilterExpression"}
	if len(got.spec) != len(want) {
		t.Fatalf("spec = %v", got.spec)
	}
	for i, k := range want {
		if got.spec[i].Key != k {
			t.Fatalf("spec[%d] = %q, want %q", i, got.spec[i].Key, k)
		}
	}
}
