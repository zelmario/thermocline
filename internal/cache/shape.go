package cache

import (
	"bytes"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// A query has a shape and a set of parameters, and the two have to be told
// apart before anything can be learned.
//
//	db.users.countDocuments({country: "UY"})
//	db.users.countDocuments({country: "AR"})
//
// are one query asked twice, not two queries. The shape is what makes them the
// same: the command, the collection, the fields, the operators and the
// structure, with every value replaced by a placeholder. The parameters are the
// values that were taken out.
//
// This is what lets the router say "this shape is asked a thousand times an hour
// with forty different countries, and for each country the answer holds still
// for about five minutes". Neither half is visible without the split: shapes
// alone cannot measure stability, and whole commands alone never repeat often
// enough to look repetitive.
//
// Values are hashed rather than kept. What a query asked for is the
// application's business, and a report that quotes it is a report nobody can
// leave running.

// Shape returns the fingerprint of a command and a hash of the values it
// carried.
//
// The fingerprint is stable across runs and readable on purpose: it is what a
// report prints, and an operator has to recognise their own query in it.
func Shape(name, ns string, cmd bson.Raw) (shape string, params uint64) {
	var sb strings.Builder
	sb.Grow(len(name) + len(ns) + 96)
	sb.WriteString(name)
	sb.WriteByte(' ')
	sb.WriteString(ns)
	h := newFNV()

	// Every read of the hot path comes through here while the advisor is on,
	// which is the default. Built from bson.Raw.Elements, a map and a sorted
	// key slice, it made 27 allocations a read, and the advisor took 7% of
	// the proxy's CPU on plgm's reads by _id. The same walk without them
	// gives the same bytes; TestShapeMatchesTheReference holds it to that.
	var arr [16]bsoncore.Element
	elems, ok := elements(cmd, arr[:0])
	if !ok {
		return sb.String(), 0
	}
	// Sorted, so two drivers that order the same command differently are
	// recognised as asking the same thing. Insertion sort, stable, on a
	// handful of keys.
	n := 0
	for _, e := range elems {
		k := e.KeyBytes()
		if skipInShape[string(k)] || string(k) == name {
			continue
		}
		elems[n] = e
		n++
	}
	elems = elems[:n]
	for i := 1; i < len(elems); i++ {
		for j := i; j > 0 && bytes.Compare(elems[j].KeyBytes(), elems[j-1].KeyBytes()) < 0; j-- {
			elems[j], elems[j-1] = elems[j-1], elems[j]
		}
	}
	for i, e := range elems {
		k := e.KeyBytes()
		// A key given twice was one map entry, holding the last value, and
		// written once per occurrence.
		last := e
		for _, f := range elems[i+1:] {
			if !bytes.Equal(f.KeyBytes(), k) {
				break
			}
			last = f
		}
		sb.WriteByte(' ')
		sb.Write(k)
		sb.WriteByte('=')
		v := last.Value()
		writeShape(&sb, &h, bson.RawValue{Type: bson.Type(v.Type), Value: v.Data})
	}
	return sb.String(), uint64(h)
}

// elements is bson.Raw.Elements appending to buf: the same checks, in the
// same order, so it fails where Elements fails.
func elements(d []byte, buf []bsoncore.Element) ([]bsoncore.Element, bool) {
	if len(d) == 0 {
		return buf, true
	}
	length, rem, ok := bsoncore.ReadLength(d)
	if !ok {
		return buf, false
	}
	length -= 4
	var elem bsoncore.Element
	for length > 1 {
		elem, rem, ok = bsoncore.ReadElement(rem)
		length -= int32(len(elem))
		if !ok || elem.Validate() != nil {
			return buf, false
		}
		buf = append(buf, elem)
	}
	return buf, true
}

// validValues says bson.RawArray.Values would not fail on a.
func validValues(a []byte) bool {
	length, rem, ok := bsoncore.ReadLength(a)
	if !ok {
		return false
	}
	length -= 4
	var elem bsoncore.Element
	for length > 1 {
		elem, rem, ok = bsoncore.ReadElement(rem)
		length -= int32(len(elem))
		if !ok || elem.Value().Validate() != nil {
			return false
		}
	}
	return true
}

// fnv64a is hash/fnv's 64-bit FNV-1a without the allocation New64a makes.
type fnv64a uint64

func newFNV() fnv64a { return 14695981039346656037 }

func (h *fnv64a) Write(b []byte) (int, error) {
	x := *h
	for _, c := range b {
		x ^= fnv64a(c)
		x *= 1099511628211
	}
	*h = x
	return len(b), nil
}

// skipInShape are the fields that belong to a conversation rather than to the
// question. Two clients asking the same thing in different sessions are asking
// the same thing.
// SkipInShape reports whether a command field is left out when deciding that
// two commands are the same query.
//
// Exported because the router's cache key has to agree with it. The advisor
// recommends caching a shape; a key that separates what the shape joins makes
// that recommendation unactionable, and the application most affected is the
// ordinary one: every APM agent sets a distinct comment per request, and
// drivers compute a per-call maxTimeMS.
func SkipInShape(key string) bool { return skipInShape[key] }

var skipInShape = map[string]bool{
	"lsid": true, "txnNumber": true, "autocommit": true, "startTransaction": true,
	"$clusterTime": true, "$db": true, "$readPreference": true, "apiVersion": true,
	"apiStrict": true, "apiDeprecationErrors": true, "readConcern": true,
	"writeConcern": true, "comment": true, "maxTimeMS": true, "cursor": true,
}

// writeShape appends the structure of a value and feeds its contents to the
// parameter hash.
func writeShape(sb *strings.Builder, h *fnv64a, v bson.RawValue) {
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		doc, ok := v.DocumentOK()
		if !ok {
			sb.WriteString("?")
			return
		}
		// Checked whole before anything is written, as Elements did.
		if _, ok := elements(doc, nil); !ok {
			sb.WriteString("?")
			return
		}
		sb.WriteByte('{')
		_, rem, _ := bsoncore.ReadLength(doc)
		for i := 0; ; i++ {
			elem, next, ok := bsoncore.ReadElement(rem)
			if !ok {
				break
			}
			rem = next
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.Write(elem.KeyBytes())
			sb.WriteByte(':')
			ev := elem.Value()
			writeShape(sb, h, bson.RawValue{Type: bson.Type(ev.Type), Value: ev.Data})
		}
		sb.WriteByte('}')
	case bson.TypeArray:
		arr, ok := v.ArrayOK()
		if !ok || !validValues(arr) {
			sb.WriteString("?")
			return
		}
		sb.WriteByte('[')
		_, rem, _ := bsoncore.ReadLength(arr)
		for i := 0; ; i++ {
			elem, next, ok := bsoncore.ReadElement(rem)
			if !ok {
				break
			}
			rem = next
			if i > 0 {
				sb.WriteByte(',')
			}
			ev := elem.Value()
			writeShape(sb, h, bson.RawValue{Type: bson.Type(ev.Type), Value: ev.Data})
		}
		sb.WriteByte(']')
	default:
		// A leaf. Its type is part of the shape, because 1 and "1" are
		// different questions; its value is a parameter.
		sb.WriteString("?")
		var num [4]byte
		_, _ = h.Write(strconv.AppendInt(num[:0], int64(v.Type), 10))
		_, _ = h.Write(v.Value)
	}
}

// ResultHash is the answer a reply carries, without the envelope it arrived in.
//
// Hashing the whole reply does not work, and the first version of this did.
// Every reply carries a $clusterTime and an operationTime, and a cursor reply
// carries a cursor id, all of which change on every execution. A count that has
// returned the same number for an hour therefore looked like a query changing
// several times a second, and the measured stability came out at a millisecond.
// Nothing was ever worth caching, which is the opposite of the finding.
//
// So the batch is what is hashed, or the fields of a plain reply that are the
// answer rather than the bookkeeping.
func ResultHash(reply bson.Raw) uint64 {
	h := newFNV()
	if cur, err := reply.LookupErr("cursor"); err == nil {
		if doc, ok := cur.DocumentOK(); ok {
			for _, field := range []string{"firstBatch", "nextBatch"} {
				if b, berr := doc.LookupErr(field); berr == nil {
					_, _ = h.Write(b.Value)
					return uint64(h)
				}
			}
		}
	}
	var arr [16]bsoncore.Element
	elems, ok := elements(reply, arr[:0])
	if !ok {
		return 0
	}
	for _, e := range elems {
		k := e.KeyBytes()
		if volatileInReply[string(k)] {
			continue
		}
		_, _ = h.Write(k)
		_, _ = h.Write(e.Value().Data)
	}
	return uint64(h)
}

// volatileInReply changes on every execution and says nothing about the answer.
var volatileInReply = map[string]bool{
	"$clusterTime": true, "operationTime": true, "$configTime": true,
	"$topologyTime": true, "electionId": true, "opTime": true,
	"lastCommittedOpTime": true, "$db": true,
}

// Sampled reports whether a read is one the advisor observes when it samples
// one parameter set in every n: decided by a hash of the command's own fields,
// the same ones Shape reads, so every execution of a parameter set is observed
// or none is. A parameter set's executions are what its stability is measured
// from, and keeping all of them keeps that measurement what it is unsampled.
// Only how many sets a shape has, and how often the shape is asked, are scaled.
//
// It is a byte hash over a few fields, where Shape walks and renders the whole
// command and the reply is hashed on its way back. Measured on the Docker test
// server on 2026-12-15 with the query cache off and plgm's reads by _id: Shape
// 1.72s, hashing the reply 1.28s, cacheableRead 0.91s and Observe 0.40s of
// 83.65s of proxy CPU, 5.7% for advice nobody had asked to act on yet.
func Sampled(cmd bson.Raw, n uint64) bool {
	if n <= 1 {
		return true
	}
	h := newFNV()
	if len(cmd) < 5 {
		return true
	}
	rest := bsoncore.Document(cmd[4 : len(cmd)-1])
	for len(rest) > 0 {
		el, r, ok := bsoncore.ReadElement(rest)
		if !ok {
			return true
		}
		rest = r
		k := el.KeyBytes()
		if skipInShape[string(k)] || string(k) == "batchSize" || string(k) == "singleBatch" {
			continue
		}
		h.Write(k)
		h.Write(el.Value().Data)
	}
	// The low bits of an FNV hash over short inputs are the weak ones: mixed
	// once more so a modulus reads all of it.
	x := uint64(h)
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	return x%n == 0
}
