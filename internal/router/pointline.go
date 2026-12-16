package router

import (
	"encoding/binary"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// A namespace whose _ids grow with time keeps its newest documents on the fast
// tier and its oldest in the archive, so whether a point read or an update by
// _id misses is mostly a question of how old the _id is.
//
// idLine learns, per namespace, the _id below which point reads miss: the
// line that best separates recent misses from recent hits, with a hit below
// it costing three times what a miss below it gains, the rate speculates
// uses. An update by _id below the line has its document copied up before it
// is sent. See copyupahead.go.
//
// Reads below the line were asked of the archive beside the fast tier too,
// and that was taken out again: it made an old order's read 8% faster
// (13.0ms to 12.0ms on average), because the oplog check after the fast
// tier's answer is the longest part either way, and it cost 4.5% of the
// router's CPU on every operation, the second window of that check. Measured
// on the Docker box on 2026-12-16, plgm w64, two runs each.
//
// An _id that does not grow with time, a UUID or a name, gives no line: its
// misses and hits are mixed over the whole range, and no line scores above
// idLineMinScore.

// idLineSamples is how many recent point reads a line is learned from, and
// idLineEvery how many new ones are taken between two learnings.
const (
	idLineSamples  = 2048
	idLineEvery    = 512
	idLineMinScore = 16
)

// idKind is which of MongoDB's comparison brackets an _id is in. Only _ids of
// one bracket are compared with each other: numbers with numbers, ObjectIds
// with ObjectIds, dates with dates.
type idKind uint8

const (
	idKindNone idKind = iota
	idKindNumber
	idKindObjectID
	idKindDate
)

// idPosition places an _id on a line: its bracket and a number that orders
// _ids of that bracket the way MongoDB does, close enough to learn a boundary
// from. An ObjectId is placed by its first eight bytes, the creation time and
// most of what follows it.
func idPosition(v bson.RawValue) (float64, idKind, bool) {
	switch v.Type {
	case bson.TypeInt32:
		n, ok := v.Int32OK()
		return float64(n), idKindNumber, ok
	case bson.TypeInt64:
		n, ok := v.Int64OK()
		return float64(n), idKindNumber, ok
	case bson.TypeDouble:
		f, ok := v.DoubleOK()
		if !ok || math.IsNaN(f) {
			return 0, idKindNone, false
		}
		return f, idKindNumber, true
	case bson.TypeObjectID:
		oid, ok := v.ObjectIDOK()
		if !ok {
			return 0, idKindNone, false
		}
		return float64(binary.BigEndian.Uint64(oid[:8])), idKindObjectID, true
	case bson.TypeDateTime:
		ms, ok := v.DateTimeOK()
		return float64(ms), idKindDate, ok
	}
	return 0, idKindNone, false
}

type idSample struct {
	x    float64
	kind idKind
	miss bool
}

// idLine is one namespace's recent point reads and the line learned from
// them.
type idLine struct {
	mu      sync.Mutex
	samples [idLineSamples]idSample
	filled  int
	next    int
	fresh   int

	// below is the line as float64 bits, and kind its bracket, zero for no
	// line. A read speculates when its _id is in kind and at most below.
	below atomic.Uint64
	kind  atomic.Uint32
}

func (r *Router) idLineOf(ns string) *idLine {
	if v, ok := r.pointLines.Load(ns); ok {
		return v.(*idLine)
	}
	v, _ := r.pointLines.LoadOrStore(ns, new(idLine))
	return v.(*idLine)
}

// noteIDOutcome records whether a point read of id missed the fast tier.
func (r *Router) noteIDOutcome(ns string, id bson.RawValue, missed bool) {
	x, kind, ok := idPosition(id)
	if !ok {
		return
	}
	l := r.idLineOf(ns)
	// Every point read of the namespace comes through here, from every
	// client connection at once, and waiting for the lock cost 1% of the
	// router's CPU at 64 connections. A sample is one of thousands the
	// line is drawn from, and which ones are dropped while the lock is held
	// has nothing to do with whether they missed, so a busy lock drops it.
	if !l.mu.TryLock() {
		return
	}
	l.samples[l.next] = idSample{x: x, kind: kind, miss: missed}
	l.next = (l.next + 1) % idLineSamples
	if l.filled < idLineSamples {
		l.filled++
	}
	l.fresh++
	learn := l.fresh >= idLineEvery
	var snap []idSample
	if learn {
		l.fresh = 0
		snap = append(snap, l.samples[:l.filled]...)
	}
	l.mu.Unlock()
	if learn {
		below, kind, ok := learnIDLine(snap)
		if !ok {
			l.kind.Store(uint32(idKindNone))
			return
		}
		l.below.Store(math.Float64bits(below))
		l.kind.Store(uint32(kind))
	}
}

// learnIDLine finds the line that best separates misses below it from hits
// above it, in the bracket most of the samples are in. ok false means no line
// is worth speculating on.
func learnIDLine(samples []idSample) (below float64, kind idKind, ok bool) {
	var counts [4]int
	for _, s := range samples {
		counts[s.kind]++
	}
	for k := idKindNumber; k <= idKindDate; k++ {
		if counts[k] > counts[kind] {
			kind = k
		}
	}
	if kind == idKindNone {
		return 0, idKindNone, false
	}
	xs := make([]idSample, 0, counts[kind])
	for _, s := range samples {
		if s.kind == kind {
			xs = append(xs, s)
		}
	}
	sort.Slice(xs, func(i, j int) bool { return xs[i].x < xs[j].x })
	// Walking up the sorted reads, a miss below the line is a round trip
	// saved and a hit below it an archive read wasted, weighed as speculates
	// weighs them: speculating pays once three in four of the reads it covers
	// miss. The line is placed at a read's _id, never between two equal ones.
	score, best := 0, 0
	for i, s := range xs {
		if s.miss {
			score++
		} else {
			score -= 3
		}
		if score > best && (i+1 == len(xs) || xs[i+1].x > s.x) {
			best, below = score, s.x
		}
	}
	if best < idLineMinScore {
		return 0, idKindNone, false
	}
	return below, kind, true
}

// idBelowLine says a point read of id is below the line its namespace's
// recent reads drew, and so will most likely miss the fast tier.
func (r *Router) idBelowLine(ns string, id bson.RawValue) bool {
	v, ok := r.pointLines.Load(ns)
	if !ok {
		return false
	}
	l := v.(*idLine)
	kind := idKind(l.kind.Load())
	if kind == idKindNone {
		return false
	}
	x, k, ok := idPosition(id)
	return ok && k == kind && x <= math.Float64frombits(l.below.Load())
}
