package router

import (
	"bytes"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/zelmario/thermocline/internal/wire"
)

func encodedBatch(t testing.TB, n int) bson.A {
	t.Helper()
	out := make(bson.A, n)
	for i := range out {
		b, err := bson.Marshal(bson.D{{Key: "_id", Value: int64(i)}, {Key: "customer_id", Value: int32(i % 7)},
			{Key: "status", Value: "pending"}, {Key: "items", Value: bson.A{bson.D{{Key: "sku", Value: fmt.Sprint(i)}}}}})
		if err != nil {
			t.Fatal(err)
		}
		out[i] = bson.Raw(b)
	}
	return out
}

func marshalledCursorReply(t testing.TB, id int64, ns, field string, batch bson.A) []byte {
	t.Helper()
	m, err := wire.NewMsg(7, 9, bson.D{
		{Key: "cursor", Value: bson.D{{Key: "id", Value: id}, {Key: "ns", Value: ns}, {Key: field, Value: batch}}},
		{Key: "ok", Value: 1.0},
	})
	if err != nil {
		t.Fatal(err)
	}
	return m.Raw
}

// The direct encoding is the same bytes bson.Marshal produced, for every
// batch size including none, and either field name.
func TestRawCursorReplyMatchesMarshal(t *testing.T) {
	for _, n := range []int{0, 1, 2, 10, 101, 1000} {
		for _, field := range []string{"firstBatch", "nextBatch"} {
			batch := encodedBatch(t, n)
			got, err := cursorReply(7, 9, 123456789, "shop.orders", field, batch)
			if err != nil {
				t.Fatal(err)
			}
			if want := marshalledCursorReply(t, 123456789, "shop.orders", field, batch); !bytes.Equal(got.Raw, want) {
				t.Fatalf("n=%d %s: bytes differ", n, field)
			}
		}
	}
	// A batch holding anything but encoded documents goes the old way.
	mixed := bson.A{bson.D{{Key: "_id", Value: 1}}}
	if _, ok := rawCursorReply(1, "a.b", "nextBatch", mixed); ok {
		t.Fatal("a bson.D element was encoded directly")
	}
	got, err := cursorReply(7, 9, 1, "a.b", "nextBatch", mixed)
	if err != nil || !bytes.Equal(got.Raw, marshalledCursorReply(t, 1, "a.b", "nextBatch", mixed)) {
		t.Fatal("the fallback differs")
	}
}

func BenchmarkCursorReply(b *testing.B) {
	batch := encodedBatch(b, 10)
	b.Run("raw", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = cursorReply(1, 2, 3, "shop.orders", "nextBatch", batch)
		}
	})
	b.Run("marshal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = marshalledCursorReply(b, 3, "shop.orders", "nextBatch", batch)
		}
	})
}

// narrowedReply is the bytes the bson.D it replaced marshalled to, with every
// element of the fast tier's reply kept in its place.
func TestNarrowedReplyMatchesMarshal(t *testing.T) {
	batch := encodedBatch(t, 25)
	raws := make([]bson.Raw, len(batch))
	for i, v := range batch {
		raws[i] = v.(bson.Raw)
	}
	reply, err := bson.Marshal(bson.D{
		{Key: "cursor", Value: bson.D{{Key: "firstBatch", Value: batch}, {Key: "id", Value: int64(0)}, {Key: "ns", Value: "shop.orders"}}},
		{Key: "ok", Value: 1.0},
		{Key: "operationTime", Value: bson.Timestamp{T: 1797823066, I: 3}},
		{Key: "$clusterTime", Value: bson.D{{Key: "clusterTime", Value: bson.Timestamp{T: 1797823066, I: 3}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 1, 10, 25} {
		got, err := narrowedReply(reply, raws[:n], 77, "shop.orders")
		if err != nil {
			t.Fatal(err)
		}
		elems, _ := bson.Raw(reply).Elements()
		doc := bson.D{}
		for _, e := range elems {
			if e.Key() == "cursor" {
				doc = append(doc, bson.E{Key: "cursor", Value: bson.D{
					{Key: "firstBatch", Value: batch[:n]}, {Key: "id", Value: int64(77)}, {Key: "ns", Value: "shop.orders"}}})
				continue
			}
			doc = append(doc, bson.E{Key: e.Key(), Value: e.Value()})
		}
		want, err := bson.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("n=%d: bytes differ", n)
		}
	}
}
