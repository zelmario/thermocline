package router

import (
	"math"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// idKey's direct encodings give the bytes bson.MarshalValue gives, so a key
// made either way is the same key.
func TestIDKeyNumbersMatchMarshalValue(t *testing.T) {
	d1, _ := bson.ParseDecimal128("0.5")
	d2, _ := bson.ParseDecimal128("-12345678901234567890.125")
	vals := []any{int32(0), int32(-7), int32(math.MaxInt32), int64(math.MinInt64), int64(1) << 53,
		float64(3), float64(-2.5), float64(0.1), math.NaN(), math.Inf(1), d1, d2}
	for _, v := range vals {
		typ, raw, err := bson.MarshalValue(v)
		if err != nil {
			t.Fatal(err)
		}
		rv := bson.RawValue{Type: typ, Value: raw}
		c := canonicalKeyValue(rv)
		ct, cb, err := bson.MarshalValue(c)
		if err != nil {
			t.Fatal(err)
		}
		want := string(ct) + string(cb)
		if _, isRaw := c.(bson.RawValue); isRaw {
			want = string(c.(bson.RawValue).Type) + string(c.(bson.RawValue).Value)
		}
		if got := idKey(rv); got != want {
			t.Errorf("%v (%T): idKey %x, MarshalValue %x", v, v, got, want)
		}
	}
	t32, b32, _ := bson.MarshalValue(int32(1))
	_, b64, _ := bson.MarshalValue(int64(1))
	if idKey(bson.RawValue{Type: t32, Value: b32}) != idKey(bson.RawValue{Type: bson.TypeInt64, Value: b64}) {
		t.Error("1 and NumberLong(1) are one _id and got two keys")
	}
}

func BenchmarkIDKeyInt(b *testing.B) {
	typ, raw, _ := bson.MarshalValue(int64(123456789))
	rv := bson.RawValue{Type: typ, Value: raw}
	b.ReportAllocs()
	for range b.N {
		_ = idKey(rv)
	}
}
