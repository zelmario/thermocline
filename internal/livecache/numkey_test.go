package livecache

import (
	"math"
	"math/rand"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// The key valueKey wrote for every number before numberKeyFast.
func numberKeyRat(v bson.RawValue) string {
	x := exact(v)
	if x.Sign() == 0 {
		return "n0"
	}
	r, _ := x.Rat(nil)
	return "n" + r.RatString()
}

func rawOf(t testing.TB, v any) bson.RawValue {
	typ, b, err := bson.MarshalValue(v)
	if err != nil {
		t.Fatal(err)
	}
	return bson.RawValue{Type: typ, Value: b}
}

func TestNumberKeyFastMatchesRat(t *testing.T) {
	vals := []any{int32(0), int32(-1), int32(math.MinInt32), int64(math.MaxInt64), int64(math.MinInt64),
		0.0, math.Copysign(0, -1), 1.0, -1.5, 0.1, 19.99, -1234.5678, 1e-300, 5e-324, 1e300,
		math.MaxFloat64, -math.MaxFloat64, 9223372036854775807.0, -9223372036854775808.0,
		float64(1 << 62), 0.5, 0.25, 3.0 / 7, 1.0 / 3}
	rng := rand.New(rand.NewSource(1))
	for range 200000 {
		switch rng.Intn(4) {
		case 0:
			vals = append(vals, rng.Int63()-rng.Int63())
		case 1:
			vals = append(vals, math.Round(rng.Float64()*1e6)/100)
		case 2:
			vals = append(vals, math.Float64frombits(rng.Uint64()))
		case 3:
			vals = append(vals, rng.NormFloat64()*math.Pow(2, float64(rng.Intn(140)-70)))
		}
	}
	fast := 0
	for _, x := range vals {
		v := rawOf(t, x)
		if v.Type == bson.TypeDouble && (math.IsNaN(v.Double()) || math.IsInf(v.Double(), 0)) {
			continue
		}
		want := numberKeyRat(v)
		got, ok := valueKey(v)
		if !ok || got != want {
			t.Fatalf("%v: valueKey %q, big.Rat %q", x, got, want)
		}
		if _, ok := numberKeyFast(v); ok {
			fast++
		}
	}
	if fast < len(vals)/2 {
		t.Fatalf("only %d of %d numbers took the fast path", fast, len(vals))
	}
}

func BenchmarkValueKeyPrice(b *testing.B) {
	v := rawOf(b, 19.99)
	b.ReportAllocs()
	for range b.N {
		valueKey(v)
	}
}

func BenchmarkNumberKeyRatPrice(b *testing.B) {
	v := rawOf(b, 19.99)
	b.ReportAllocs()
	for range b.N {
		numberKeyRat(v)
	}
}
