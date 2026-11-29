package router

import (
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	driverevent "go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo/address"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/description"

	"github.com/zelmario/thermocline/internal/primarywatch"
)

func elected(servers map[string]string) *driverevent.TopologyDescriptionChangedEvent {
	e := &driverevent.TopologyDescriptionChangedEvent{}
	for addr, kind := range servers {
		e.NewDescription.Servers = append(e.NewDescription.Servers,
			driverevent.ServerDescription{Addr: address.Address(addr), Kind: kind})
	}
	return e
}

// A hung primary never refuses and never fails a dial, so the driver seeing
// the election is the only thing that can move the pin. Measured on the box on
// 2026-11-29: with the primary frozen for 90 seconds the router answered
// nothing until it was thawed, while the set had a new primary 11 seconds in.
func TestANewPrimaryTheDriverSawMovesThePin(t *testing.T) {
	primary := description.ServerKindRSPrimary.String()
	secondary := description.ServerKindRSSecondary.String()
	unknown := description.ServerKind(description.Unknown).String()
	w := primarywatch.New()
	changed := w.Monitor().TopologyDescriptionChanged
	// A probe already running stands in for the lookup, which needs a client.
	r := (&Router{primary: "old:27017", primaryProbing: make(chan struct{}),
		log: slog.New(slog.NewTextHandler(io.Discard, nil))}).WatchFastPrimary(w)

	changed(elected(map[string]string{"old:27017": primary, "b:27017": secondary}))
	if !r.primaryKnown() {
		t.Fatal("the pinned member reported as primary made the pin doubtful")
	}
	changed(elected(map[string]string{"old:27017": unknown, "b:27017": secondary}))
	if !r.primaryKnown() {
		t.Fatal("an election under way made the pin doubtful before anyone won it")
	}

	changed(elected(map[string]string{"old:27017": unknown, "b:27017": primary}))
	if r.primaryKnown() {
		t.Fatal("a new primary the driver saw left the pin on the old member")
	}
	if !r.namesTheRefuser("old:27017", time.Now()) {
		t.Error("a lagging view naming the replaced member would be pinned again")
	}
	if r.namesTheRefuser("b:27017", time.Now()) {
		t.Error("the elected member was turned away")
	}
}

// Connections already open stay with the member they were dialed to, so a
// hung one holds every command in flight and the driver's monitor too. The
// client sees one healthy server and never gives up on them: measured, it
// failed every command until its monitor timed out at 35 seconds.
func TestConnectionsOnAReplacedMemberAreEnded(t *testing.T) {
	r := &Router{primary: "new:27017", log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		conns: map[*conn]struct{}{}}
	type pair struct {
		c                *conn
		client, upstream net.Conn
	}
	open := func(member string, busy bool) pair {
		cl, clFar := net.Pipe()
		up, upFar := net.Pipe()
		t.Cleanup(func() { clFar.Close(); upFar.Close() })
		c := &conn{r: r, client: cl, upstream: up, dialed: member}
		c.busy.Store(busy)
		r.conns[c] = struct{}{}
		return pair{c, clFar, upFar}
	}
	busyOld := open("old:27017", true)
	idleOld := open("old:27017", false)
	onNew := open("new:27017", true)

	r.leaveReplacedMember("old:27017")

	closed := func(p net.Conn) bool {
		_ = p.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		_, err := p.Read(make([]byte, 1))
		return err == io.EOF
	}
	if !closed(busyOld.client) || !closed(busyOld.upstream) {
		t.Error("a busy connection on the replaced member was left waiting on it")
	}
	if !closed(idleOld.client) {
		t.Error("an idle connection on the replaced member was left open")
	}
	if !idleOld.c.parkOnClose.Load() || busyOld.c.parkOnClose.Load() {
		t.Error("parking: an idle connection keeps its cursors, a busy one has a reply unread")
	}
	if closed(onNew.client) || closed(onNew.upstream) {
		t.Error("a connection on the new primary was ended")
	}
}

// A member re-elected within the grace is the primary again, and its
// connections are the ones the router should be using.
func TestAMemberElectedAgainKeepsItsConnections(t *testing.T) {
	r := &Router{primary: "old:27017", log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		conns: map[*conn]struct{}{}}
	cl, far := net.Pipe()
	defer far.Close()
	r.conns[&conn{r: r, client: cl, dialed: "old:27017"}] = struct{}{}
	r.leaveReplacedMember("old:27017")
	_ = far.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if _, err := far.Read(make([]byte, 1)); err == io.EOF {
		t.Error("connections were ended on a member that is primary again")
	}
}
