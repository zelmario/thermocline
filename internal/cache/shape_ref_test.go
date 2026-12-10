package cache

import (
	"hash/fnv"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestShapeMatchesTheReference holds Shape to the version it replaced, which
// built the same string from bson.Raw.Elements, a map and sort.Strings. The
// advisor's tables are keyed by these strings and hashes, and a report quotes
// them, so a rewrite for speed has to give the same bytes for every command,
// including a key given twice, the skipped fields, nesting, and corrupt input.
func TestShapeMatchesTheReference(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	keys := []string{"find", "filter", "sort", "limit", "skip", "projection", "$db", "lsid",
		"comment", "a", "b", "_id", "x.y", "$gte", "$in", "$and", "maxTimeMS", "cursor", "count", "query"}
	var leaf func() any
	leaf = func() any {
		switch rng.Intn(8) {
		case 0:
			return int32(rng.Intn(100))
		case 1:
			return int64(rng.Intn(1000))
		case 2:
			return rng.Float64()
		case 3:
			return strconv.Itoa(rng.Intn(50))
		case 4:
			return rng.Intn(2) == 0
		case 5:
			return nil
		case 6:
			return bson.NewObjectID()
		default:
			return time.Unix(int64(rng.Intn(1e9)), 0)
		}
	}
	var value func(depth int) any
	var doc func(depth int) bson.D
	value = func(depth int) any {
		if depth > 3 {
			return leaf()
		}
		switch rng.Intn(4) {
		case 0:
			return doc(depth + 1)
		case 1:
			n := rng.Intn(4)
			a := bson.A{}
			for i := 0; i < n; i++ {
				a = append(a, value(depth+1))
			}
			return a
		default:
			return leaf()
		}
	}
	doc = func(depth int) bson.D {
		n := rng.Intn(7)
		d := bson.D{}
		for i := 0; i < n; i++ {
			d = append(d, bson.E{Key: keys[rng.Intn(len(keys))], Value: value(depth)})
		}
		return d
	}
	for i := 0; i < 20000; i++ {
		d := doc(0)
		if rng.Intn(3) == 0 {
			// More keys than the stack array holds.
			for j := 0; j < 20; j++ {
				d = append(d, bson.E{Key: "k" + strconv.Itoa(rng.Intn(30)), Value: value(1)})
			}
		}
		b, err := bson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		cmds := []bson.Raw{b, nil, b[:0]}
		// Corrupt copies: a byte flipped, and cut short.
		if len(b) > 6 {
			c := append([]byte(nil), b...)
			c[4+rng.Intn(len(c)-4)] ^= byte(1 + rng.Intn(255))
			cmds = append(cmds, c, b[:len(b)-1-rng.Intn(3)])
		}
		name := []string{"find", "count", "aggregate"}[rng.Intn(3)]
		for _, cmd := range cmds {
			gs, gh := Shape(name, "shop.orders", cmd)
			ws, wh := shapeReference(name, "shop.orders", cmd)
			if gs != ws || gh != wh {
				t.Fatalf("%v:\n got %q %x\nwant %q %x", bson.Raw(cmd), gs, gh, ws, wh)
			}
		}
	}
}

// TestResultHashMatchesTheReference: the same for ResultHash, over replies
// with and without a cursor, volatile fields, and corrupt bytes.
func TestResultHashMatchesTheReference(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	fields := []string{"n", "ok", "$clusterTime", "operationTime", "values", "electionId", "x"}
	for i := 0; i < 20000; i++ {
		d := bson.D{}
		if rng.Intn(2) == 0 {
			batch := bson.A{}
			for j := rng.Intn(4); j > 0; j-- {
				batch = append(batch, bson.D{{Key: "_id", Value: rng.Intn(100)}})
			}
			name := []string{"firstBatch", "nextBatch", "other"}[rng.Intn(3)]
			d = append(d, bson.E{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)}, {Key: name, Value: batch}}})
		}
		for j := rng.Intn(25); j > 0; j-- {
			d = append(d, bson.E{Key: fields[rng.Intn(len(fields))], Value: rng.Intn(10)})
		}
		b, err := bson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		replies := []bson.Raw{b, nil}
		if len(b) > 6 {
			c := append([]byte(nil), b...)
			c[4+rng.Intn(len(c)-4)] ^= byte(1 + rng.Intn(255))
			replies = append(replies, c, b[:len(b)-1])
		}
		for _, r := range replies {
			if got, want := ResultHash(r), resultHashReference(r); got != want {
				t.Fatalf("%v: got %x want %x", r, got, want)
			}
		}
	}
}

// What Shape and ResultHash were before they stopped allocating.
func shapeReference(name, ns string, cmd bson.Raw) (shape string, params uint64) {
	var sb strings.Builder
	sb.WriteString(name)
	sb.WriteByte(' ')
	sb.WriteString(ns)
	h := fnv.New64a()

	elems, err := cmd.Elements()
	if err != nil {
		return sb.String(), 0
	}
	// Sorted, so two drivers that order the same command differently are
	// recognised as asking the same thing.
	keys := make([]string, 0, len(elems))
	byKey := make(map[string]bson.RawValue, len(elems))
	for _, e := range elems {
		k := e.Key()
		if skipInShape[k] || k == name {
			continue
		}
		keys = append(keys, k)
		byKey[k] = e.Value()
	}
	sort.Strings(keys)

	for _, k := range keys {
		sb.WriteByte(' ')
		sb.WriteString(k)
		sb.WriteByte('=')
		writeShapeReference(&sb, h, byKey[k])
	}
	return sb.String(), h.Sum64()
}

func writeShapeReference(sb *strings.Builder, h interface{ Write([]byte) (int, error) }, v bson.RawValue) {
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		doc, ok := v.DocumentOK()
		if !ok {
			sb.WriteString("?")
			return
		}
		elems, err := doc.Elements()
		if err != nil {
			sb.WriteString("?")
			return
		}
		sb.WriteByte('{')
		for i, e := range elems {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(e.Key())
			sb.WriteByte(':')
			writeShapeReference(sb, h, e.Value())
		}
		sb.WriteByte('}')
	case bson.TypeArray:
		arr, ok := v.ArrayOK()
		if !ok {
			sb.WriteString("?")
			return
		}
		vals, err := arr.Values()
		if err != nil {
			sb.WriteString("?")
			return
		}
		sb.WriteByte('[')
		for i, e := range vals {
			if i > 0 {
				sb.WriteByte(',')
			}
			writeShapeReference(sb, h, e)
		}
		sb.WriteByte(']')
	default:
		// A leaf. Its type is part of the shape, because 1 and "1" are
		// different questions; its value is a parameter.
		sb.WriteString("?")
		_, _ = h.Write([]byte(strconv.Itoa(int(v.Type))))
		_, _ = h.Write(v.Value)
	}
}
func resultHashReference(reply bson.Raw) uint64 {
	h := fnv.New64a()
	if cur, err := reply.LookupErr("cursor"); err == nil {
		if doc, ok := cur.DocumentOK(); ok {
			for _, field := range []string{"firstBatch", "nextBatch"} {
				if b, berr := doc.LookupErr(field); berr == nil {
					_, _ = h.Write(b.Value)
					return h.Sum64()
				}
			}
		}
	}
	elems, err := reply.Elements()
	if err != nil {
		return 0
	}
	for _, e := range elems {
		if volatileInReply[e.Key()] {
			continue
		}
		_, _ = h.Write([]byte(e.Key()))
		_, _ = h.Write(e.Value().Value)
	}
	return h.Sum64()
}
