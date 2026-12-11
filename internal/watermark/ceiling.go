package watermark

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Every insert into a tiered collection asked the archive whether it already
// held the batch's _ids, because an _id the archive holds and the fast tier
// does not is one mongod cannot refuse. Measured on Hetzner on 2026-12-11 with
// plgm at 64 to 256 workers: that query was 70% of the insert's time through
// the proxy. Under 1ms for 85% of inserts and 50 to 250ms for 6 to 8%, the ones
// that queued behind the archive's own load.
//
// Almost none of those inserts could have clashed. An _id lands in the archive
// alone in two ways only: it was there when the archive was adopted, or the
// evictor removed it from the fast tier. Everything else the archive receives
// is mirrored from the fast tier, which still holds it, and the fast tier's own
// _id index refuses a second copy. So an _id above the largest one that either
// way could have put there is not in the archive alone, and the query has
// nothing to find.
//
// IDCeiling is that bound, per type bracket. The evictor keeps it: before a
// sweep it raises it to the largest _id either tier holds, and it never removes
// a document above it. The router reads it with the completeness claim, in the
// same round trip, and skips the archive for an _id it is sure lies above.
//
// Only numbers and ObjectIds. Those are the _ids an application generates in
// increasing order, so they are the ones a ceiling helps, and mongod compares
// both without a collation. A string _id compares by the collection's
// collation, and the insert check already has to find "A" beside "a" there.
//
// A cached copy of the ceiling is older and so lower, which is the permissive
// direction: a router holding it skips _ids the evictor may by now be allowed
// to remove. So raising it is narrowing a claim, and the evictor waits
// ClaimCacheTTL after a raise before removing anything, as it does for the
// completeness watermark.
type IDCeiling struct {
	// Number is the largest numeric _id, of any numeric type, or the zero
	// RawValue when none is recorded.
	Number bson.RawValue
	// ObjectID is the largest ObjectId _id, or the zero RawValue.
	ObjectID bson.RawValue
}

// ceilingOf reads the idCeiling field of a watermark row. A field of the wrong
// type is no ceiling for its bracket: nothing is skipped on a guess.
func ceilingOf(raw bson.Raw) IDCeiling {
	var c IDCeiling
	doc, ok := raw.Lookup("idCeiling").DocumentOK()
	if !ok {
		return c
	}
	if v, err := doc.LookupErr("number"); err == nil && isNumber(v.Type) {
		c.Number = v
	}
	if v, err := doc.LookupErr("objectId"); err == nil && v.Type == bson.TypeObjectID {
		c.ObjectID = v
	}
	return c
}

func isNumber(t bson.Type) bool {
	switch t {
	case bson.TypeInt32, bson.TypeInt64, bson.TypeDouble, bson.TypeDecimal128:
		return true
	}
	return false
}

// Above reports whether id is certainly greater than the ceiling of its type
// bracket, and so cannot be an _id the archive holds alone.
//
// False whenever that is not certain: no ceiling for the bracket, a bracket
// with no ceiling at all, a NaN, or a Decimal128 on either side. The router
// skips the archive only on true, and the evictor removes only what is not
// above, so one function answering both keeps the two from disagreeing about
// any _id.
func (c IDCeiling) Above(id bson.RawValue) bool {
	switch {
	case id.Type == bson.TypeObjectID:
		if c.ObjectID.Type != bson.TypeObjectID || len(id.Value) != 12 || len(c.ObjectID.Value) != 12 {
			return false
		}
		return bytes.Compare(id.Value, c.ObjectID.Value) > 0
	case isNumber(id.Type):
		if !isNumber(c.Number.Type) {
			return false
		}
		a, ok := exactNumber(id)
		if !ok {
			return false
		}
		b, ok := exactNumber(c.Number)
		if !ok {
			return false
		}
		return a.Cmp(b) > 0
	}
	return false
}

// exactNumber is a numeric value as an exact big.Float. Not for a NaN, which
// mongod sorts below every other number, nor for a Decimal128, which has no
// exact binary form.
func exactNumber(v bson.RawValue) (*big.Float, bool) {
	switch v.Type {
	case bson.TypeInt32:
		n, ok := v.Int32OK()
		return new(big.Float).SetInt64(int64(n)), ok
	case bson.TypeInt64:
		n, ok := v.Int64OK()
		return new(big.Float).SetInt64(n), ok
	case bson.TypeDouble:
		f, ok := v.DoubleOK()
		if !ok || math.IsNaN(f) {
			return nil, false
		}
		return new(big.Float).SetFloat64(f), true
	}
	return nil, false
}

// RaiseIDCeiling raises the namespace's _id ceiling to cover the given _ids,
// the largest of each bracket either tier holds, and returns the ceiling as
// stored. Values of other types, and zero RawValues, are ignored.
//
// raised says the stored ceiling may have changed, a row created included. The
// caller then has to wait ClaimCacheTTL before removing anything the old
// ceiling lay below: see IDCeiling.
//
// The comparison is mongod's, by $max in an update pipeline, so numbers of
// different types compare by value and the ceiling never comes down. Upserted,
// because a namespace has a ceiling before anything has claimed it complete,
// and a row with no completeFrom is no claim. See markOf.
func (s *Store) RaiseIDCeiling(ctx context.Context, ns string, ids ...bson.RawValue) (IDCeiling, bool, error) {
	nums := bson.A{"$idCeiling.number"}
	oids := bson.A{"$idCeiling.objectId"}
	for _, v := range ids {
		switch {
		case isNumber(v.Type):
			nums = append(nums, bson.D{{Key: "$literal", Value: v}})
		case v.Type == bson.TypeObjectID:
			oids = append(oids, bson.D{{Key: "$literal", Value: v}})
		}
	}
	set := bson.D{}
	if len(nums) > 1 {
		set = append(set, bson.E{Key: "idCeiling.number", Value: bson.D{{Key: "$max", Value: nums}}})
	}
	if len(oids) > 1 {
		set = append(set, bson.E{Key: "idCeiling.objectId", Value: bson.D{{Key: "$max", Value: oids}}})
	}
	raised := false
	if len(set) > 0 {
		res, err := s.coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: ns}},
			mongo.Pipeline{{{Key: "$set", Value: set}}}, options.UpdateOne().SetUpsert(true))
		if err != nil {
			return IDCeiling{}, false, fmt.Errorf("raise the _id ceiling for %s: %w", ns, err)
		}
		raised = res.ModifiedCount > 0 || res.UpsertedCount > 0
	}
	var raw bson.Raw
	err := s.coll.FindOne(ctx, bson.D{{Key: "_id", Value: ns}}).Decode(&raw)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return IDCeiling{}, raised, nil
	}
	if err != nil {
		return IDCeiling{}, raised, fmt.Errorf("read the _id ceiling for %s: %w", ns, err)
	}
	return ceilingOf(raw), raised, nil
}

// LargestIDs reads the largest numeric and the largest ObjectId _id of a
// collection, the zero RawValue for a bracket it has none of. Two reads off one
// end of the _id index.
//
// Every document counts, a tombstoned one in the archive too: the ceiling has
// to be above whatever an insert could be refused for, and more is only less
// to skip.
func LargestIDs(ctx context.Context, coll *mongo.Collection) (number, objectID bson.RawValue, err error) {
	last := func(filter bson.D) (bson.RawValue, error) {
		var doc bson.Raw
		ferr := coll.FindOne(ctx, filter, options.FindOne().
			SetSort(bson.D{{Key: "_id", Value: -1}}).
			SetProjection(bson.D{{Key: "_id", Value: 1}})).Decode(&doc)
		if errors.Is(ferr, mongo.ErrNoDocuments) {
			return bson.RawValue{}, nil
		}
		if ferr != nil {
			return bson.RawValue{}, ferr
		}
		v, lerr := doc.LookupErr("_id")
		if lerr != nil {
			return bson.RawValue{}, nil
		}
		return bson.RawValue{Type: v.Type, Value: append([]byte(nil), v.Value...)}, nil
	}
	// Bounded in the bracket, so the index is read from the bracket's top and
	// not from the top of everything. A NaN is not matched, and needs no
	// ceiling: mongod sorts it below every other number.
	if number, err = last(bson.D{{Key: "_id", Value: bson.D{{Key: "$lte", Value: math.Inf(1)}}}}); err != nil {
		return
	}
	objectID, err = last(bson.D{{Key: "_id", Value: bson.D{{Key: "$gte", Value: bson.ObjectID{}}}}})
	return
}
