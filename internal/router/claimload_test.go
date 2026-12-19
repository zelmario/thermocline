package router

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zelmario/thermocline/internal/watermark"
)

// Readers that find a claim expired at the same moment share one read of it.
func TestExpiredClaimIsReadOnce(t *testing.T) {
	r := &Router{}
	var loads atomic.Int32
	release := make(chan struct{})
	r.claimLoadForTest = func(context.Context, string) (watermark.Mark, error) {
		loads.Add(1)
		<-release
		return watermark.Mark{Claimed: true}, nil
	}
	var wg sync.WaitGroup
	claimed := atomic.Int32{}
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if m, known, _ := r.completenessClaim(context.Background(), "db.c"); known && m.Claimed {
				claimed.Add(1)
			}
		}()
	}
	for r.Stats.ClaimReads.Load()+r.Stats.ClaimReadsShared.Load() < 32 {
		time.Sleep(time.Millisecond)
	}
	close(release)
	wg.Wait()
	if loads.Load() != 1 || claimed.Load() != 32 {
		t.Fatalf("32 readers made %d reads and %d saw the claim, want 1 and 32", loads.Load(), claimed.Load())
	}
}

// A claim close to expiring is answered from while it is read again, and the
// new reading replaces it.
func TestClaimIsRenewedBeforeItExpires(t *testing.T) {
	r := &Router{}
	got := make(chan struct{}, 1)
	r.claimLoadForTest = func(context.Context, string) (watermark.Mark, error) {
		got <- struct{}{}
		return watermark.Mark{Claimed: true, IndexGen: 2}, nil
	}
	r.wmCache.entries = map[string]watermarkEntry{"db.c": {
		mark: watermark.Mark{Claimed: true, IndexGen: 2}, known: true,
		fetched: time.Now().Add(-claimRefreshAt - time.Millisecond)}}
	if _, known, _ := r.completenessClaim(context.Background(), "db.c"); !known {
		t.Fatal("a claim in date was not answered from")
	}
	select {
	case <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("a claim past claimRefreshAt was not read again")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.wmCache.mu.RLock()
		e := r.wmCache.entries["db.c"]
		r.wmCache.mu.RUnlock()
		if time.Since(e.fetched) < claimRefreshAt {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the renewed claim was not remembered")
		}
		time.Sleep(time.Millisecond)
	}
}

// A read in flight when the claim is forgotten, because this router forwarded
// a drop, does not bring the forgotten claim back.
func TestForgottenClaimIsNotReinstalledByARead(t *testing.T) {
	r := &Router{}
	release := make(chan struct{})
	var first atomic.Bool
	r.claimLoadForTest = func(context.Context, string) (watermark.Mark, error) {
		if first.CompareAndSwap(false, true) {
			<-release
			return watermark.Mark{Claimed: true}, nil
		}
		return watermark.Mark{}, nil
	}
	l := r.startClaimLoad(context.Background(), "db.c")
	r.forgetCompleteness("db.c")
	close(release)
	<-l.done
	r.wmCache.mu.RLock()
	_, ok := r.wmCache.entries["db.c"]
	r.wmCache.mu.RUnlock()
	if ok {
		t.Fatal("a claim read before the drop was remembered after it")
	}
	if m, _, _ := r.completenessClaim(context.Background(), "db.c"); m.Claimed {
		t.Fatal("the next reader was given the claim from before the drop")
	}
}
