package router

import (
	"encoding/binary"
	"math/rand"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func longID(n int64) bson.RawValue {
	return bson.RawValue{Type: bson.TypeInt64, Value: binary.LittleEndian.AppendUint64(nil, uint64(n))}
}

func oidAt(secs uint32, rest uint64) bson.RawValue {
	var oid bson.ObjectID
	binary.BigEndian.PutUint32(oid[:4], secs)
	binary.BigEndian.PutUint64(oid[4:], rest)
	return bson.RawValue{Type: bson.TypeObjectID, Value: oid[:]}
}

// plgm's shape: _ids up to 20 million, the fast tier holding those above 16
// million, 4% of reads below that and missing, and one copied-up document in
// fifty below the line answered by the fast tier. The line lands near 16
// million although the namespace's miss rate never comes near three in four.
func TestIDLineLearnsWhereReadsMiss(t *testing.T) {
	r := &Router{}
	const ns = "plgmbench.orders"
	rnd := rand.New(rand.NewSource(1))
	for i := 0; i < 20000; i++ {
		var id int64
		if rnd.Float64() < 0.04 {
			id = rnd.Int63n(16_000_000)
		} else {
			id = 16_000_000 + rnd.Int63n(4_000_000)
		}
		missed := id < 16_000_000 && rnd.Intn(50) != 0
		r.notePointRead(ns, missed)
		r.noteIDOutcome(ns, longID(id), missed)
	}
	if speculates(r.specScore(ns).Load()) {
		t.Fatal("the miss rate alone already speculates, so this tests nothing")
	}
	for _, c := range []struct {
		id   int64
		want bool
	}{
		{5, true}, {8_000_000, true}, {15_000_000, true},
		{16_500_000, false}, {19_999_999, false},
	} {
		if got := r.idBelowLine(ns, longID(c.id)); got != c.want {
			t.Errorf("_id %d below the line: %v, want %v", c.id, got, c.want)
		}
	}
	// An int32 and a double are in the same bracket as a long.
	if !r.idBelowLine(ns, bson.RawValue{Type: bson.TypeInt32, Value: binary.LittleEndian.AppendUint32(nil, 7)}) {
		t.Error("an int32 _id below the line was not")
	}
	// A string is in no bracket the line was drawn in.
	if r.idBelowLine(ns, bson.RawValue{Type: bson.TypeString, Value: []byte("\x02\x00\x00\x00a\x00")}) {
		t.Error("a string _id was placed below a line of numbers")
	}
	if r.idBelowLine("plgmbench.other", longID(5)) {
		t.Error("another namespace has this one's line")
	}
}

// _ids that say nothing about age, misses spread over the whole range: no line.
func TestIDLineNoneWhenMissesAreEverywhere(t *testing.T) {
	r := &Router{}
	const ns = "db.c"
	rnd := rand.New(rand.NewSource(2))
	for i := 0; i < 20000; i++ {
		r.noteIDOutcome(ns, longID(rnd.Int63n(1_000_000)), rnd.Float64() < 0.3)
	}
	hits := 0
	for i := int64(0); i < 1000; i++ {
		if r.idBelowLine(ns, longID(i*1000)) {
			hits++
		}
	}
	if hits > 10 {
		t.Errorf("%d of 1000 _ids were below a line when misses are spread evenly", hits)
	}
}

// ObjectIds are placed by their time, and the line moves when eviction does.
func TestIDLineObjectIDsAndMoving(t *testing.T) {
	r := &Router{}
	const ns = "db.events"
	rnd := rand.New(rand.NewSource(3))
	feed := func(edge uint32) {
		for i := 0; i < 4*idLineSamples; i++ {
			secs := 1_000_000 + uint32(rnd.Intn(1_000_000))
			r.noteIDOutcome(ns, oidAt(secs, rnd.Uint64()), secs < edge)
		}
	}
	feed(1_300_000)
	if !r.idBelowLine(ns, oidAt(1_200_000, 0)) || r.idBelowLine(ns, oidAt(1_400_000, 0)) {
		t.Fatal("the line is not at the edge of what was evicted")
	}
	feed(1_600_000)
	if !r.idBelowLine(ns, oidAt(1_500_000, 0)) {
		t.Error("the line did not follow eviction forward")
	}
}

// learnIDLine never places the line between two reads of the same _id, so a
// hit and a miss of one document do not split.
func TestLearnIDLineEqualIDs(t *testing.T) {
	var s []idSample
	for i := 0; i < 40; i++ {
		s = append(s, idSample{x: float64(i), kind: idKindNumber, miss: true})
	}
	// _id 39 also hit three times: covering it costs more than it gains.
	for i := 0; i < 3; i++ {
		s = append(s, idSample{x: 39, kind: idKindNumber, miss: false})
	}
	below, kind, ok := learnIDLine(s)
	if !ok || kind != idKindNumber || below != 38 {
		t.Fatalf("line at %v kind %v ok %v, want 38", below, kind, ok)
	}
}
