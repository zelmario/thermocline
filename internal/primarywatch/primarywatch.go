// Package primarywatch tells the components that wait on a tier when its
// driver has seen the primary replaced, so a read or a write waiting on the old
// one can be given up rather than wait for it.
//
// A primary that hangs, rather than stepping down or dying, answers nothing
// and closes nothing: its kernel still accepts connections and acknowledges
// packets, so a socket waiting on it waits for as long as it stays hung.
// Measured on the box on 2026-11-29 with the fast tier's primary frozen by
// docker pause for 90 seconds: the set elected a new primary 11 seconds in,
// and the feeder's change stream, the router's oplog read and every client
// connection the router held stayed on the frozen member, some until it was
// thawed. The driver heard the election from the other members within
// milliseconds; nothing asked it.
package primarywatch

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/description"
)

// Grace is how long something already at a replaced member has to come back
// before it is given up. A member that stepped down answers at once: mongod
// interrupts its writes, a getMore returns within its await time, and an
// awaitable hello returns when the topology changes. Only a member that has
// stopped answering is still silent after this.
const Grace = 2 * time.Second

// Watch follows the primary in one client's topology.
type Watch struct {
	mu       sync.Mutex
	primary  string
	replaced chan struct{}
	at       time.Time
	notify   []func(old, elected string)
}

// New returns a watch that has seen no primary yet.
func New() *Watch { return &Watch{replaced: make(chan struct{})} }

// Monitor is passed to the client's options.
func (w *Watch) Monitor() *event.ServerMonitor {
	return &event.ServerMonitor{TopologyDescriptionChanged: w.changed}
}

func (w *Watch) changed(e *event.TopologyDescriptionChangedEvent) {
	elected := ""
	for _, s := range e.NewDescription.Servers {
		if s.Kind == description.ServerKindRSPrimary.String() {
			elected = s.Addr.String()
			break
		}
	}
	// No primary is an election under way. Only a primary that is not the one
	// before is news, and the first one the driver hears of replaces nothing.
	if elected == "" {
		return
	}
	w.mu.Lock()
	old := w.primary
	w.primary = elected
	if old == "" || strings.EqualFold(old, elected) {
		w.mu.Unlock()
		return
	}
	close(w.replaced)
	w.replaced = make(chan struct{})
	w.at = time.Now()
	notify := append([]func(string, string){}, w.notify...)
	w.mu.Unlock()
	for _, f := range notify {
		f(old, elected)
	}
}

// OnElected calls f, on the driver's monitoring goroutine, each time the
// primary is replaced. f must not block.
func (w *Watch) OnElected(f func(old, elected string)) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.notify = append(w.notify, f)
	w.mu.Unlock()
}

// next returns a channel closed at the next replacement, and when the last
// one happened.
func (w *Watch) next() (<-chan struct{}, time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.replaced, w.at
}

// Reader bounds a wait on a server, such as a change stream's getMore or a
// flush of writes, by the primary it went to. Each wait on the server is
// wrapped in Begin and End; a wait still running Grace after the primary was
// replaced, and begun before that, cancels the context Context returned.
//
// The read is then given up whole, because a cursor lives on one member, and
// the caller reopens it, which reaches whichever member the driver now selects.
// A nil Watch bounds nothing.
type Reader struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	since  atomic.Int64 // unix nanoseconds the wait in flight began, 0 when none
}

// ErrReplaced is the cause of a Reader's cancellation.
var ErrReplaced = errReplaced{}

type errReplaced struct{}

func (errReplaced) Error() string {
	return "the primary was replaced while this was waiting on it, " +
		"and the member did not answer within the grace a stepped-down member needs"
}

// NewReader returns a context for the read and the Reader that may cancel it.
// The Reader ends with ctx.
func (w *Watch) NewReader(ctx context.Context) (context.Context, *Reader) {
	rctx, cancel := context.WithCancelCause(ctx)
	r := &Reader{ctx: rctx, cancel: cancel}
	if w == nil {
		return rctx, r
	}
	// Taken here rather than in the goroutine, which may first run after a
	// replacement that this read was already waiting through.
	ch, _ := w.next()
	go func() {
		for {
			select {
			case <-rctx.Done():
				return
			case <-ch:
			}
			var at time.Time
			ch, at = w.next()
			select {
			case <-rctx.Done():
				return
			case <-time.After(Grace):
			}
			if s := r.since.Load(); s != 0 && s < at.UnixNano() {
				cancel(ErrReplaced)
				return
			}
		}
	}()
	return rctx, r
}

// ErrStalled is the cause of a Reader's cancellation by StallAfter.
var ErrStalled = errStalled{}

type errStalled struct{}

func (errStalled) Error() string {
	return "the member this was waiting on did not answer within the stall bound, " +
		"although nothing says it was replaced"
}

// StallAfter also gives up a wait still running d after it began, whatever
// the topology says.
//
// For a read from a secondary. Nothing replaces a secondary that hangs: the
// primary is where it was, so the bound above never fires, and a change
// stream's getMore on it waits for as long as it stays hung. Measured on the
// Docker test box on 2026-12-01 with feeder.stream_from secondary and that
// secondary frozen by docker pause for 60 seconds: the feeder mirrored
// nothing for the whole 60 seconds and its lag read 1m0.1s at the thaw.
//
// d must be well above what an answering member takes, the await time of the
// wait included, because a wait given up is reopened.
func (r *Reader) StallAfter(d time.Duration) {
	go func() {
		tick := time.NewTicker(d / 4)
		defer tick.Stop()
		for {
			select {
			case <-r.ctx.Done():
				return
			case <-tick.C:
			}
			if s := r.since.Load(); s != 0 && time.Since(time.Unix(0, s)) > d {
				r.cancel(ErrStalled)
				return
			}
		}
	}()
}

// Begin marks a wait on the server as started.
func (r *Reader) Begin() { r.since.Store(time.Now().UnixNano()) }

// End marks it as finished.
func (r *Reader) End() { r.since.Store(0) }

// Replaced reports whether the read was given up because the primary was
// replaced, as opposed to ending with its parent context.
func (r *Reader) Replaced() bool {
	return context.Cause(r.ctx) == ErrReplaced
}

// Close releases the Reader.
func (r *Reader) Close() { r.cancel(context.Canceled) }
