package router

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A bound of one lets one read through, makes the next wait, gives up at the
// caller's deadline, and lets the next one through once the first is done.
func TestArchiveReadSlots(t *testing.T) {
	r := &Router{archiveReads: make(chan struct{}, 1)}
	release, err := r.acquireArchiveRead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := r.acquireArchiveRead(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a second read with the slot taken: err %v, want the deadline", err)
	}
	if n := r.Stats.ArchiveReadsQueued.Load(); n != 1 {
		t.Fatalf("queued %d, want 1", n)
	}
	if ns := r.Stats.ArchiveReadQueueNanos.Load(); ns < int64(20*time.Millisecond) {
		t.Fatalf("queue time %v, want the ~30ms it waited", time.Duration(ns))
	}
	got := make(chan error, 1)
	go func() {
		rel, err := r.acquireArchiveRead(context.Background())
		if err == nil {
			rel()
		}
		got <- err
	}()
	time.Sleep(20 * time.Millisecond)
	release()
	select {
	case err := <-got:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("a waiting read did not get the slot after it was given back")
	}
}

// With no bound nothing is held, however many reads are in flight.
func TestArchiveReadSlotsUnbounded(t *testing.T) {
	r := &Router{}
	for i := 0; i < 1000; i++ {
		if _, err := r.acquireArchiveRead(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if n := r.Stats.ArchiveReadsQueued.Load(); n != 0 {
		t.Fatalf("queued %d with no bound", n)
	}
}
