package router

import (
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// exprBound reads a lower bound out of a $expr, in the field and type the
// namespace ages by, and only where the bound is sound.
//
// It is not the same reading as the plain predicate's, and the difference is
// the whole of this function. {createdAt: {$gte: T}} is bracketed by type:
// mongod matches dates and nothing else. {$expr: {$gte: ["$createdAt", T]}} is
// an aggregation comparison, which orders values of different types by BSON
// type, so it also matches every document whose createdAt is a Timestamp, a
// regex or MaxKey, all of which sort above any date. Measured on 8.0 with
// eight documents: the plain predicate matched [1, 7] (a recent date, and an
// array holding one), the $expr matched [1, 3, 4, 5]. No claim covers those
// types, and in an adoption they live in the archive alone, so reading that
// $gte as a bound would answer short.
//
// What is sound is a comparison that also caps the value from above in the
// same type, because no value of another type sorts between two dates (or two
// ObjectIds): $gte with $lt, $eq, or $in over a list of that type alone.
// Measured the same way, the range matched [1] only. A lower bound with no cap
// stays unbounded and goes to the archive, as every $expr did before.
func exprBound(val bson.RawValue, ageField string, depth int) (time.Time, bool) {
	if strings.Contains(ageField, ".") {
		// A dotted path in an expression walks arrays differently from a
		// dotted path in a predicate. Not read.
		return time.Time{}, false
	}
	want := ageField
	if want == "" {
		want = "_id"
	}
	f := exprFactsOf(val, "$"+want, ageType(ageField), depth)
	if f.hasLow && f.capped {
		return f.low, true
	}
	return time.Time{}, false
}

// exprFacts is what one expression says about the age field: the latest lower
// bound it imposes, and whether it also caps the field from above in the
// age's own type.
type exprFacts struct {
	low    time.Time
	hasLow bool
	capped bool
}

func (f *exprFacts) lower(t time.Time) {
	if !f.hasLow || t.After(f.low) {
		f.low, f.hasLow = t, true
	}
}

func exprFactsOf(val bson.RawValue, ref string, typ bson.Type, depth int) exprFacts {
	var f exprFacts
	if depth > filterDepthLimit {
		return f
	}
	doc, ok := val.DocumentOK()
	if !ok {
		return f
	}
	elems, err := doc.Elements()
	if err != nil || len(elems) != 1 {
		// An expression object holds exactly one operator.
		return f
	}
	op, arg := elems[0].Key(), elems[0].Value()
	args, ok := exprArgs(arg)
	if !ok {
		return f
	}

	switch op {
	case "$and":
		// Every branch holds, so lower bounds and caps from any of them
		// combine.
		for _, a := range args {
			g := exprFactsOf(a, ref, typ, depth+1)
			if g.hasLow {
				f.lower(g.low)
			}
			f.capped = f.capped || g.capped
		}
	case "$or":
		// Any branch may hold, so each has to be bounded and capped on its
		// own, and the bound is the earliest of them.
		if len(args) == 0 {
			return f
		}
		var earliest time.Time
		for i, a := range args {
			g := exprFactsOf(a, ref, typ, depth+1)
			if !g.hasLow || !g.capped {
				return exprFacts{}
			}
			if i == 0 || g.low.Before(earliest) {
				earliest = g.low
			}
		}
		f.low, f.hasLow, f.capped = earliest, true, true
	case "$gte", "$gt", "$lt", "$lte", "$eq":
		if len(args) != 2 {
			return f
		}
		// Either way round: ["$createdAt", T] or [T, "$createdAt"].
		var c bson.RawValue
		fieldFirst := isRef(args[0], ref)
		switch {
		case fieldFirst:
			c = args[1]
		case isRef(args[1], ref):
			c = args[0]
		default:
			return f
		}
		t, ok := timeOf(literal(c), typ)
		if !ok {
			return f
		}
		// Normalise to the field on the left.
		if !fieldFirst {
			op = map[string]string{"$gte": "$lte", "$gt": "$lt", "$lt": "$gt", "$lte": "$gte", "$eq": "$eq"}[op]
		}
		switch op {
		case "$gte", "$gt":
			f.lower(t)
		case "$lt", "$lte":
			f.capped = true
		case "$eq":
			f.lower(t)
			f.capped = true
		}
	case "$in":
		// {$in: ["$createdAt", [T1, T2]]}: bounded at the earliest, and capped
		// because every member is of the age's type.
		if len(args) != 2 || !isRef(args[0], ref) {
			return f
		}
		if t, ok := earliestOf(literal(args[1]), typ); ok {
			f.lower(t)
			f.capped = true
		}
	}
	return f
}

// exprArgs reads an operator's arguments, which are an array.
func exprArgs(v bson.RawValue) ([]bson.RawValue, bool) {
	arr, ok := v.ArrayOK()
	if !ok {
		return nil, false
	}
	vals, err := arr.Values()
	return vals, err == nil
}

// isRef reports whether v is the field reference ref, "$createdAt".
func isRef(v bson.RawValue, ref string) bool {
	s, ok := v.StringValueOK()
	return ok && s == ref
}

// literal unwraps {$literal: v}, which is how an expression writes a constant
// that could otherwise be read as one.
func literal(v bson.RawValue) bson.RawValue {
	doc, ok := v.DocumentOK()
	if !ok {
		return v
	}
	elems, err := doc.Elements()
	if err != nil || len(elems) != 1 || elems[0].Key() != "$literal" {
		return v
	}
	return elems[0].Value()
}
