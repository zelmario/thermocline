package livecache

import (
	"math"
	"math/big"
	"math/rand"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// bigFloatSum is the $sum the cache kept before: every integer in a big.Int and
// every double in a big.Float wide enough for any float64. exactSum must give
// what it gives.
type bigFloatSum struct {
	ints           big.Int
	dbl            *big.Float
	nDouble, nLong int
}

const refPrec = 2200

func (s *bigFloatSum) add(v bson.RawValue, sign int) {
	switch v.Type {
	case bson.TypeInt32, bson.TypeInt64:
		n, _ := intValue(v)
		x := big.NewInt(n)
		if sign < 0 {
			s.ints.Sub(&s.ints, x)
		} else {
			s.ints.Add(&s.ints, x)
		}
		if v.Type == bson.TypeInt64 {
			s.nLong += sign
		}
	case bson.TypeDouble:
		if s.dbl == nil {
			s.dbl = new(big.Float).SetPrec(refPrec)
		}
		x := new(big.Float).SetPrec(refPrec).SetFloat64(v.Double())
		if sign < 0 {
			s.dbl.Sub(s.dbl, x)
		} else {
			s.dbl.Add(s.dbl, x)
		}
		s.nDouble += sign
	}
}

func (s *bigFloatSum) value() bson.RawValue {
	if s.nDouble > 0 {
		t := new(big.Float).SetPrec(refPrec).SetInt(&s.ints)
		if s.dbl != nil {
			t.Add(t, s.dbl)
		}
		f, _ := t.Float64()
		return bson.RawValue{Type: bson.TypeDouble, Value: bsoncore.AppendDouble(nil, f)}
	}
	n := s.ints.Int64()
	if s.nLong == 0 && n >= math.MinInt32 && n <= math.MaxInt32 {
		return bson.RawValue{Type: bson.TypeInt32, Value: bsoncore.AppendInt32(nil, int32(n))}
	}
	return bson.RawValue{Type: bson.TypeInt64, Value: bsoncore.AppendInt64(nil, n)}
}

func sumValue(x any) bson.RawValue {
	typ, b, _ := bson.MarshalValue(x)
	return bson.RawValue{Type: typ, Value: b}
}

// randomSummand draws from what breaks a sum: prices, tiny and huge doubles,
// subnormals, negative zero, and integers near half an int64, three of which
// overflow it. exactSum does not enforce maxSummand; contribs does.
func randomSummand(r *rand.Rand) bson.RawValue {
	switch r.Intn(9) {
	case 0:
		return sumValue(float64(r.Intn(100000)) / 100)
	case 1:
		return sumValue(r.NormFloat64() * math.Pow(10, float64(r.Intn(600)-300)))
	case 2:
		return sumValue(math.Float64frombits(uint64(r.Int63n(1 << 52)))) // subnormal
	case 3:
		return sumValue(math.Copysign(0, -1))
	case 4:
		return sumValue(-math.MaxFloat64 * r.Float64())
	case 5:
		return sumValue(int32(r.Int31()) - 1<<30)
	case 6:
		return sumValue(int64(math.MaxInt64/2) - r.Int63n(3))
	case 7:
		return sumValue(-int64(math.MaxInt64/2) + r.Int63n(3))
	default:
		return sumValue(0.1)
	}
}

func TestExactSumMatchesBigFloat(t *testing.T) {
	seed := time.Now().UnixNano()
	r := rand.New(rand.NewSource(seed))
	for round := 0; round < 3000; round++ {
		var got exactSum
		var want bigFloatSum
		var in []bson.RawValue
		for step := 0; step < 1+r.Intn(60); step++ {
			// Most steps add; a few take a summand already in away again,
			// which is how a document leaves a group.
			if len(in) > 0 && r.Intn(3) == 0 {
				k := r.Intn(len(in))
				v := in[k]
				in = append(in[:k], in[k+1:]...)
				got.add(v, -1)
				want.add(v, -1)
			} else {
				v := randomSummand(r)
				// Integers big enough to overflow come in runs.
				run := 1 + r.Intn(4)
				for n := 0; n < run && v.Type == bson.TypeInt64; n++ {
					in = append(in, v)
					got.add(v, 1)
					want.add(v, 1)
				}
				if v.Type != bson.TypeInt64 {
					in = append(in, v)
					got.add(v, 1)
					want.add(v, 1)
				}
			}
			g, w := got.value(), want.value()
			if g.Type != w.Type || string(g.Value) != string(w.Value) {
				t.Fatalf("seed %d round %d step %d: got %v, want %v", seed, round, step, g, w)
			}
		}
	}
}

// A back office report over prices: what one fill of a grouped entry costs
// per document.
func BenchmarkGroupAdd(b *testing.B) {
	pipeline := bson.A{
		bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$status"},
			{Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}},
			{Key: "revenue", Value: bson.D{{Key: "$sum", Value: "$total"}}}}}},
	}
	q, ok := ParseGroupAgg("shop.orders", mustRaw(bson.D{{Key: "aggregate", Value: "orders"}, {Key: "pipeline", Value: pipeline}, {Key: "cursor", Value: bson.D{}}}))
	if !ok {
		b.Fatal("not understood")
	}
	r := rand.New(rand.NewSource(1))
	statuses := []string{"pending", "paid", "shipped", "delivered", "cancelled"}
	docs := make([]bson.Raw, 1000)
	ids := make([]string, len(docs))
	for i := range docs {
		ids[i] = string(rune('a'+i%26)) + string(rune(i))
		docs[i] = mustRaw(bson.D{{Key: "_id", Value: i}, {Key: "status", Value: statuses[r.Intn(len(statuses))]},
			{Key: "total", Value: float64(r.Intn(100000)) / 100}})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		s := newGroupState(q.Group, len(docs))
		for i, d := range docs {
			s.add(ids[i], d)
		}
		if _, ok := s.output(); !ok {
			b.Fatal("no output")
		}
	}
}
