package primarywatch

import (
	"context"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo/address"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/description"
)

func primaryIs(w *Watch, addr string) {
	e := &event.TopologyDescriptionChangedEvent{}
	for _, a := range []string{"a:27017", "b:27017"} {
		kind := description.ServerKindRSSecondary.String()
		if a == addr {
			kind = description.ServerKindRSPrimary.String()
		}
		e.NewDescription.Servers = append(e.NewDescription.Servers,
			event.ServerDescription{Addr: address.Address(a), Kind: kind})
	}
	w.Monitor().TopologyDescriptionChanged(e)
}

func TestOnlyAReplacementIsNews(t *testing.T) {
	w := New()
	var got []string
	w.OnElected(func(old, elected string) { got = append(got, old+">"+elected) })
	primaryIs(w, "a:27017")
	primaryIs(w, "a:27017")
	primaryIs(w, "")
	primaryIs(w, "a:27017")
	if len(got) != 0 {
		t.Fatalf("the first primary, the same one again, or an election under way was news: %v", got)
	}
	primaryIs(w, "b:27017")
	if len(got) != 1 || got[0] != "a:27017>b:27017" {
		t.Fatalf("a replacement was told as %v", got)
	}
}

// A getMore on a member that hangs never returns, and the set electing a new
// primary does nothing to it. Measured on the box on 2026-11-29: the feeder
// published nothing for the whole of a 25 second freeze, the set having
// elected a new primary after 10.
func TestAWaitOnAReplacedPrimaryIsGivenUp(t *testing.T) {
	w := New()
	primaryIs(w, "a:27017")

	stuck, stuckR := w.NewReader(context.Background())
	defer stuckR.Close()
	stuckR.Begin()

	idle, idleR := w.NewReader(context.Background())
	defer idleR.Close()

	late, lateR := w.NewReader(context.Background())
	defer lateR.Close()

	primaryIs(w, "b:27017")
	time.Sleep(10 * time.Millisecond)
	lateR.Begin() // began after the election, so it went to the new primary

	select {
	case <-stuck.Done():
	case <-time.After(Grace + time.Second):
		t.Fatal("a wait begun on the replaced primary was left waiting")
	}
	if !stuckR.Replaced() {
		t.Errorf("given up with cause %v, which a caller cannot tell from being stopped", context.Cause(stuck))
	}
	time.Sleep(100 * time.Millisecond)
	if idle.Err() != nil {
		t.Error("a read with nothing in flight was given up")
	}
	if late.Err() != nil {
		t.Error("a wait begun after the election was given up")
	}
}

func TestAStoppedReadIsNotReplaced(t *testing.T) {
	var none *Watch
	ctx, cancel := context.WithCancel(context.Background())
	rctx, r := none.NewReader(ctx)
	r.Begin()
	cancel()
	<-rctx.Done()
	if r.Replaced() {
		t.Error("a read stopped by its caller read as given up for a replaced primary")
	}
	none.OnElected(func(string, string) {})
}

// A secondary that hangs replaces nothing, so only the stall bound can end a
// wait on it; a wait that finishes in time, or none at all, is left alone.
func TestStallAfterGivesUpOnlyALongWait(t *testing.T) {
	var w *Watch
	ctx, r := w.NewReader(context.Background())
	defer r.Close()
	r.StallAfter(80 * time.Millisecond)

	time.Sleep(200 * time.Millisecond)
	if ctx.Err() != nil {
		t.Fatal("no wait was running, and the bound ended the read")
	}
	for i := 0; i < 5; i++ {
		r.Begin()
		time.Sleep(30 * time.Millisecond)
		r.End()
	}
	if ctx.Err() != nil {
		t.Fatal("short waits, each well inside the bound, ended the read")
	}
	r.Begin()
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("a wait past the bound was never given up")
	}
	if context.Cause(ctx) != ErrStalled || r.Replaced() {
		t.Fatalf("given up with cause %v, replaced=%v", context.Cause(ctx), r.Replaced())
	}
}
