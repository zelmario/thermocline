package router

import (
	"strings"
	"time"

	"github.com/zelmario/thermocline/internal/primarywatch"
)

// fastPrimaryElected moves the router's pin when the fast tier's driver sees a
// new primary elected.
//
// The pin moved only when something told the router it was wrong: a dial that
// failed, or a member answering "not primary". A primary that hangs says
// neither. Its kernel still completes the TCP handshake, so a dial succeeds,
// and it answers nothing, so no refusal ever arrives. Measured on the box on
// 2026-11-29 with the fast tier's primary frozen by docker pause for 90
// seconds: the set elected a new primary 11 seconds in, a Go client talking to
// the set directly was writing again 27 seconds in, and the same client
// through the router failed every command until the frozen member was thawed
// at 90 seconds. A primary on a host that drops off the network without
// closing anything would have held the router for as long as it stayed away.
//
// The driver already knows: its monitors heard the election from the other
// members. This hands that to the same re-resolution a refusal starts, so the
// pin moves to whichever member the driver now selects as primary.
func (r *Router) fastPrimaryElected(elected string) {
	pinned := r.currentPrimary()
	if pinned == "" || strings.EqualFold(elected, pinned) {
		return
	}
	r.log.Info("the fast tier's driver saw a new primary elected, moving off the pinned member",
		"pinned", pinned, "elected", elected)
	// The pinned member is the one being replaced, so it is recorded the way a
	// refusal from it would be: a lookup naming it again is a view that has
	// not heard of the election, unless it answers for itself that it is the
	// writable primary.
	r.primaryMoved(pinned)
	go r.safely("leaving a replaced fast tier member", func() { r.leaveReplacedMember(pinned) })
}

// leaveReplacedMember ends every client connection whose own upstream goes to
// a member the fast tier has replaced, busy or not, once primarywatch.Grace has
// passed and the pin has not come back to it.
//
// Moving the pin fixes new connections. The ones already open stay with the
// member they were dialed to, because each carries its client's identity, and
// against a hung member every one of them waits for ever: the command in
// flight, and the driver's own monitor, whose hello the router forwards. The
// driver sees one server and that server never times out, so it neither
// clears its pool nor opens a connection while those it holds are busy.
// Measured on the box on 2026-11-29 with the pin moving 10 seconds into a
// 90 second freeze: the client still failed every command until its monitor
// gave up on its own at 35 seconds. A driver talking to the set directly ends
// a timed-out server's busy connections, which is what this does for it.
//
// The connection ends rather than its command being answered, so a write in
// flight has an unknown outcome, which is exactly what it had: it went to a
// member that may or may not have applied it. A retryable write or read goes
// again on a new connection, whose handshake goes to the new primary.
func (r *Router) leaveReplacedMember(old string) {
	time.Sleep(primarywatch.Grace)
	if strings.EqualFold(r.currentPrimary(), old) {
		return
	}
	n := 0
	r.connsMu.Lock()
	for c := range r.conns {
		if c.dialed == "" || !strings.EqualFold(c.dialed, old) {
			continue
		}
		busy := c.busy.Load()
		if !busy {
			// Its cursors outlive it, as closeIdleSiblings keeps them.
			c.parkOnClose.Store(true)
		}
		_ = c.client.Close()
		if busy && c.upstream != nil {
			// The handler is blocked reading the reply, and only closing the
			// socket it reads releases it.
			_ = c.upstream.Close()
		}
		n++
	}
	r.connsMu.Unlock()
	if n > 0 {
		r.log.Info("closed the client connections still on a fast tier member that was replaced",
			"member", old, "connections", n,
			"why", "the member did not answer within the grace a stepped-down member needs, and nothing else would end them")
	}
}

// WatchFastPrimary gives the router what the fast tier client's monitor saw:
// it moves the pin, and bounds the router's own long reads of the fast tier.
func (r *Router) WatchFastPrimary(w *primarywatch.Watch) *Router {
	r.fastPrimary = w
	w.OnElected(func(_, elected string) { r.fastPrimaryElected(elected) })
	return r
}
