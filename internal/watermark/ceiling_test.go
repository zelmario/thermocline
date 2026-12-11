package watermark

import (
	"math"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func rv(t *testing.T, v any) bson.RawValue {
	t.Helper()
	typ, b, err := bson.MarshalValue(v)
	if err != nil {
		t.Fatal(err)
	}
	return bson.RawValue{Type: typ, Value: b}
}

// Above decides two things at once: the router skips the archive's _id check
// for what it calls above, and the evictor removes nothing it calls above. So
// every case it is unsure of has to say false, and an _id equal to the ceiling
// is not above it: that _id may be the archived document the ceiling was read
// from.
func TestIDCeilingAbove(t *testing.T) {
	oid := func(b byte) bson.ObjectID { var o bson.ObjectID; o[11] = b; o[0] = 0x65; return o }
	dec, _ := bson.ParseDecimal128("100")
	num := IDCeiling{Number: rv(t, int64(100))}
	both := IDCeiling{Number: rv(t, int32(100)), ObjectID: rv(t, oid(10))}

	cases := []struct {
		name string
		c    IDCeiling
		id   any
		want bool
	}{
		{"a long above a long", num, int64(101), true},
		{"equal is not above", num, int64(100), false},
		{"below", num, int64(99), false},
		// mongod's _id index compares numbers by value, whatever their type.
		{"a double equal by value", num, 100.0, false},
		{"an int equal by value", num, int32(100), false},
		{"a double just above", num, 100.5, true},
		{"a double just below", num, 99.5, false},
		{"an int above an int ceiling", both, int32(101), true},
		{"a long past what a double holds exactly", IDCeiling{Number: rv(t, float64(1<<53))}, int64(1<<53 + 1), true},
		{"a double that rounds to the long ceiling", IDCeiling{Number: rv(t, int64(1<<53+1))}, float64(1 << 53), false},
		{"infinity above", num, math.Inf(1), true},
		// Unsure, so false.
		{"NaN", num, math.NaN(), false},
		{"a decimal _id", num, dec, false},
		{"a decimal ceiling", IDCeiling{Number: rv(t, dec)}, int64(1000), false},
		{"no number ceiling", IDCeiling{ObjectID: rv(t, oid(1))}, int64(1), false},
		{"no ceiling at all", IDCeiling{}, oid(200), false},
		// ObjectIds compare by their bytes.
		{"an ObjectId above", both, oid(11), true},
		{"an ObjectId equal", both, oid(10), false},
		{"an ObjectId below", both, oid(9), false},
		// Another bracket never has a ceiling: a string compares by the
		// collection's collation.
		{"a string", both, "zzz", false},
		{"a document", both, bson.D{{Key: "a", Value: 1000}}, false},
		{"a date", both, bson.DateTime(math.MaxInt64), false},
	}
	for _, tc := range cases {
		if got := tc.c.Above(rv(t, tc.id)); got != tc.want {
			t.Errorf("%s: Above = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// The ceiling rides on the watermark row and is read whether or not the row
// is a claim, as indexGen is: the evictor writes it before anything is claimed.
// A field of the wrong type is no ceiling.
func TestCeilingOfRow(t *testing.T) {
	oid := bson.NewObjectID()
	raw, _ := bson.Marshal(bson.D{
		{Key: "_id", Value: "shop.orders"},
		{Key: "idCeiling", Value: bson.D{{Key: "number", Value: int64(7)}, {Key: "objectId", Value: oid}}},
	})
	m, err := markOf(raw, "shop.orders")
	if err != nil {
		t.Fatal(err)
	}
	if m.Claimed {
		t.Fatal("a row with a ceiling and no completeFrom read as a claim")
	}
	if n, ok := m.Ceiling.Number.Int64OK(); !ok || n != 7 {
		t.Fatalf("number ceiling = %v", m.Ceiling.Number)
	}
	if m.Ceiling.ObjectID.ObjectID() != oid {
		t.Fatalf("ObjectId ceiling = %v", m.Ceiling.ObjectID)
	}

	raw, _ = bson.Marshal(bson.D{
		{Key: "_id", Value: "shop.orders"},
		{Key: "completeFrom", Value: bson.DateTime(0)},
		{Key: "idCeiling", Value: bson.D{{Key: "number", Value: "7"}, {Key: "objectId", Value: int64(3)}}},
	})
	m, err = markOf(raw, "shop.orders")
	if err != nil {
		t.Fatal(err)
	}
	if !m.Claimed || m.Ceiling.Number.Type != 0 || m.Ceiling.ObjectID.Type != 0 {
		t.Fatalf("wrong types read as a ceiling: %+v", m.Ceiling)
	}
}
