package router

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func BenchmarkMergeSorted20(b *testing.B) {
	var fast, arch []bson.Raw
	t0 := time.Unix(1_800_000_000, 0)
	for i := range 20 {
		f, _ := bson.Marshal(bson.D{{Key: "_id", Value: int64(i)}, {Key: "created_at", Value: t0.Add(time.Duration(i) * time.Second)}})
		a, _ := bson.Marshal(bson.D{{Key: "_id", Value: int64(100 + i)}, {Key: "created_at", Value: t0.Add(-time.Duration(i) * time.Hour)}})
		fast, arch = append(fast, f), append(arch, a)
	}
	plan := mergePlan{limit: 20, sort: []mergeSortKey{{field: "created_at", desc: true}}}
	b.ReportAllocs()
	for range b.N {
		if _, ok := mergeSorted(fast, arch, plan); !ok {
			b.Fatal("not merged")
		}
	}
}
