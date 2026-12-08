package router

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/zelmario/thermocline/internal/config"
	"github.com/zelmario/thermocline/internal/wire"
)

// fastTier answers the gate's probes the way mongod would for one client, and
// counts them, on the other end of a pipe.
type fastTier struct {
	users      bson.A
	privileges bson.A
	authOff    bool
	probes     []string
}

func (f *fastTier) serve(t *testing.T, conn net.Conn) {
	for {
		msg, err := wire.Read(conn)
		if err != nil {
			return
		}
		name, _, _ := msg.CommandName()
		f.probes = append(f.probes, name)
		var out bson.D
		switch name {
		case "connectionStatus":
			out = bson.D{
				{Key: "authInfo", Value: bson.D{
					{Key: "authenticatedUsers", Value: f.users},
					{Key: "authenticatedUserRoles", Value: bson.A{}},
					{Key: "authenticatedUserPrivileges", Value: f.privileges},
				}},
				{Key: "ok", Value: 1.0},
			}
		case "listCollections":
			if f.authOff {
				out = bson.D{{Key: "cursor", Value: bson.D{{Key: "id", Value: int64(0)},
					{Key: "ns", Value: "admin.$cmd.listCollections"}, {Key: "firstBatch", Value: bson.A{}}}},
					{Key: "ok", Value: 1.0}}
			} else {
				out = bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "command listCollections requires authentication"},
					{Key: "code", Value: int32(13)}, {Key: "codeName", Value: "Unauthorized"}}
			}
		default:
			t.Errorf("the gate sent %q to the fast tier", name)
			return
		}
		reply, err := wire.NewMsg(0, msg.Header.RequestID, out)
		if err != nil {
			t.Errorf("reply: %v", err)
			return
		}
		if err := wire.Write(conn, reply); err != nil {
			return
		}
	}
}

func gatedConn(t *testing.T, f *fastTier) *conn {
	t.Helper()
	mine, theirs := net.Pipe()
	t.Cleanup(func() { _ = mine.Close(); _ = theirs.Close() })
	go f.serve(t, theirs)
	r := &Router{cfg: config.RouterConfig{}, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	return &conn{r: r, upstream: mine, log: r.log}
}

func command(t *testing.T, doc bson.D) *wire.Message {
	t.Helper()
	m, err := wire.NewMsg(1, 0, doc)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func refusalText(t *testing.T, m *wire.Message) string {
	t.Helper()
	doc, err := m.ReplyDoc()
	if err != nil {
		t.Fatal(err)
	}
	s, _ := doc.Lookup("errmsg").StringValueOK()
	return s
}

var insertOrders = bson.D{{Key: "insert", Value: "orders"},
	{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: 1}}}}, {Key: "$db", Value: "shop"}}

func privilege(db, coll string, actions ...string) bson.D {
	acts := bson.A{}
	for _, a := range actions {
		acts = append(acts, a)
	}
	return bson.D{{Key: "resource", Value: bson.D{{Key: "db", Value: db}, {Key: "collection", Value: coll}}},
		{Key: "actions", Value: acts}}
}

var alice = bson.A{bson.D{{Key: "user", Value: "alice"}, {Key: "db", Value: "admin"}}}

// The shape of the findings: a client the fast tier would refuse reaches a
// guard that acts with the router's credentials. Here it is refused first.
func TestProxiedGateRefusesAWriteTheClientMayNotDo(t *testing.T) {
	f := &fastTier{users: alice, privileges: bson.A{privilege("shop", "", "find")}}
	c := gatedConn(t, f)
	out, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop")
	if !denied {
		t.Fatal("an insert by a read-only user reached the guards")
	}
	if msg := refusalText(t, out); !strings.Contains(msg, "not authorized on shop") {
		t.Fatalf("refusal %q is not mongod's shape", msg)
	}
}

func TestProxiedGateLetsAnAllowedWriteThrough(t *testing.T) {
	f := &fastTier{users: alice, privileges: bson.A{privilege("shop", "orders", "insert")}}
	c := gatedConn(t, f)
	if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); denied {
		t.Fatal("an insert the user is granted was refused")
	}
}

// The parse of an answer is remembered, the answer is not. A role revoked
// between two writes on one connection, which mongod applies to the open
// connection, is applied here to the second write, and the fast tier is asked
// both times.
func TestProxiedGateAsksAgainAfterARevoke(t *testing.T) {
	f := &fastTier{users: alice, privileges: bson.A{privilege("shop", "orders", "insert")}}
	c := gatedConn(t, f)
	for i := 0; i < 2; i++ {
		if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); denied {
			t.Fatalf("write %d: an insert the user is granted was refused", i+1)
		}
	}
	f.privileges = bson.A{privilege("shop", "", "find")}
	if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); !denied {
		t.Fatal("an insert after the role was revoked reached the guards")
	}
	f.privileges = bson.A{privilege("shop", "orders", "insert")}
	if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); denied {
		t.Fatal("an insert after the role was granted again was refused")
	}
	if got := len(f.probes); got != 4 {
		t.Fatalf("the fast tier was asked %d times for 4 writes, want 4: %v", got, f.probes)
	}
}

// A write to a collection nothing tiers reaches no guard, so the fast tier is
// not asked about it even when its database holds a tiered one. A write to the
// tiered one beside it is still judged, and so is a drop of the untiered one,
// which is DDL and judged by database.
func TestProxiedGateSkipsWritesNoGuardActsOn(t *testing.T) {
	f := &fastTier{users: alice, privileges: bson.A{privilege("shop", "", "find")}}
	c := gatedConn(t, f)
	c.r.cfg.Managed = []string{"shop.orders"}
	carts := bson.D{{Key: "update", Value: "carts"}, {Key: "updates", Value: bson.A{bson.D{
		{Key: "q", Value: bson.D{{Key: "_id", Value: "c1"}}},
		{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "items", Value: bson.A{}}}}}}}}},
		{Key: "$db", Value: "shop"}}
	if _, denied := c.proxiedGate(command(t, carts), "update", "shop"); denied {
		t.Fatal("an update of an untiered collection was refused before the fast tier saw it")
	}
	if len(f.probes) != 0 {
		t.Fatalf("the fast tier was asked %v about a write no guard acts on", f.probes)
	}
	if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); !denied {
		t.Fatal("an insert into the tiered collection by a read-only user reached the guards")
	}
	drop := bson.D{{Key: "drop", Value: "carts"}, {Key: "$db", Value: "shop"}}
	if _, denied := c.proxiedGate(command(t, drop), "drop", "shop"); !denied {
		t.Fatal("a drop by a read-only user in a database with a tiered collection reached the guards")
	}
}

// An upsert needs insert as well as update, so update alone is not enough.
func TestProxiedGateJudgesAnUpsertAsAnInsertToo(t *testing.T) {
	upsert := bson.D{{Key: "update", Value: "orders"}, {Key: "updates", Value: bson.A{bson.D{
		{Key: "q", Value: bson.D{{Key: "_id", Value: 1}}},
		{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}},
		{Key: "upsert", Value: true}}}}, {Key: "$db", Value: "shop"}}
	f := &fastTier{users: alice, privileges: bson.A{privilege("shop", "orders", "update")}}
	if _, denied := gatedConn(t, f).proxiedGate(command(t, upsert), "update", "shop"); !denied {
		t.Fatal("an upsert by a user without insert reached the guards")
	}
}

func TestProxiedGateRefusesAnUnauthenticatedClient(t *testing.T) {
	f := &fastTier{}
	c := gatedConn(t, f)
	out, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop")
	if !denied {
		t.Fatal("an unauthenticated insert reached the guards")
	}
	if msg := refusalText(t, out); !strings.Contains(msg, "requires authentication") {
		t.Fatalf("refusal %q is not mongod's shape", msg)
	}
	if c.r.authDisabled.Load() {
		t.Fatal("access control was recorded as off")
	}
}

// With access control off every connection has no users and no privileges,
// and refusing them would refuse every write a deployment without auth makes.
func TestProxiedGateWithAccessControlOff(t *testing.T) {
	f := &fastTier{authOff: true}
	c := gatedConn(t, f)
	if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); denied {
		t.Fatal("an insert was refused on a fast tier with access control off")
	}
	if !c.r.authDisabled.Load() {
		t.Fatal("access control off was not remembered")
	}
	f.probes = nil
	if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); denied {
		t.Fatal("the second insert was refused")
	}
	for _, p := range f.probes {
		if p == "listCollections" {
			t.Fatal("asked again whether access control is off, after it was seen off")
		}
	}
}

// A find reaches the fast tier before anything acts on it, so it pays nothing.
func TestProxiedGateDoesNotAskForReads(t *testing.T) {
	f := &fastTier{}
	c := gatedConn(t, f)
	find := bson.D{{Key: "find", Value: "orders"}, {Key: "$db", Value: "shop"}}
	if _, denied := c.proxiedGate(command(t, find), "find", "shop"); denied {
		t.Fatal("a find was refused by the write gate")
	}
	if len(f.probes) != 0 {
		t.Fatalf("a find cost probes %v", f.probes)
	}
}

func TestProxiedGateFailsClosedWithoutAnAnswer(t *testing.T) {
	mine, theirs := net.Pipe()
	_ = theirs.Close()
	r := &Router{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	c := &conn{r: r, upstream: mine, log: r.log}
	out, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop")
	if !denied {
		t.Fatal("an insert reached the guards although the fast tier could not be asked")
	}
	if msg := refusalText(t, out); !strings.Contains(msg, "could not ask the fast tier") {
		t.Fatalf("refusal %q does not say why", msg)
	}
}

// filemd5 counts chunks on both tiers, so it is judged on the chunks
// collection, which is where mongod judges it.
func TestProxiedGateJudgesFilemd5OnTheChunks(t *testing.T) {
	cmd := bson.D{{Key: "filemd5", Value: 1}, {Key: "root", Value: "photos"}, {Key: "$db", Value: "shop"}}
	f := &fastTier{users: alice, privileges: bson.A{privilege("shop", "photos.files", "find")}}
	if _, denied := gatedConn(t, f).proxiedGate(command(t, cmd), "filemd5", "shop"); !denied {
		t.Fatal("filemd5 by a user who may not read the chunks reached the guard")
	}
	f = &fastTier{users: alice, privileges: bson.A{privilege("shop", "photos.chunks", "find")}}
	if _, denied := gatedConn(t, f).proxiedGate(command(t, cmd), "filemd5", "shop"); denied {
		t.Fatal("filemd5 by a user who may read the chunks was refused")
	}
}

// mayRun clears and refills a $out or $merge target with the router's own
// credentials. An explain that failed for a reason other than authorization
// was read as permission, so only an explain that succeeds may let it run.
func TestMayRunAllowsOnlyAnExplainThatSucceeds(t *testing.T) {
	cmd := bson.D{{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$out", Value: "copy"}}}},
		{Key: "cursor", Value: bson.D{}}, {Key: "$db", Value: "shop"}}
	for _, c := range []struct {
		name    string
		reply   bson.D
		allowed bool
	}{
		{"explain succeeded", bson.D{{Key: "ok", Value: 1.0}}, true},
		{"explain refused as unauthorized", bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "not authorized"},
			{Key: "code", Value: int32(13)}, {Key: "codeName", Value: "Unauthorized"}}, false},
		{"explain failed for another reason", bson.D{{Key: "ok", Value: 0.0}, {Key: "errmsg", Value: "bad field"},
			{Key: "code", Value: int32(40415)}, {Key: "codeName", Value: "Location40415"}}, false},
	} {
		mine, theirs := net.Pipe()
		go func(reply bson.D) {
			msg, err := wire.Read(theirs)
			if err != nil {
				return
			}
			out, _ := wire.NewMsg(0, msg.Header.RequestID, reply)
			_ = wire.Write(theirs, out)
		}(c.reply)
		r := &Router{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
		conn := &conn{r: r, upstream: mine, log: r.log}
		m := command(t, cmd)
		raw, _ := m.CommandDoc()
		_, ok := conn.mayRun(context.Background(), m, raw, "shop")
		if ok != c.allowed {
			t.Errorf("%s: allowed = %v, want %v", c.name, ok, c.allowed)
		}
		_ = mine.Close()
		_ = theirs.Close()
	}

	mine, theirs := net.Pipe()
	_ = theirs.Close()
	r := &Router{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	conn := &conn{r: r, upstream: mine, log: r.log}
	m := command(t, cmd)
	raw, _ := m.CommandDoc()
	if _, ok := conn.mayRun(context.Background(), m, raw, "shop"); ok {
		t.Error("an aggregate ran although the fast tier could not be asked")
	}
}

// The explain goes out on the client's own connection, so a member that has
// just stepped down refuses it as it would the command. That refusal has to
// end the connection and move the pin, or the driver's retry goes out on the
// same member and is refused again.
func TestMayRunEndsTheConnectionWhenTheExplainSaysNotPrimary(t *testing.T) {
	cmd := bson.D{{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: bson.A{bson.D{{Key: "$count", Value: "n"}}}},
		{Key: "cursor", Value: bson.D{}}, {Key: "$db", Value: "shop"}}
	mine, theirs := net.Pipe()
	defer mine.Close()
	defer theirs.Close()
	go func() {
		msg, err := wire.Read(theirs)
		if err != nil {
			return
		}
		out, _ := wire.NewMsg(0, msg.Header.RequestID, bson.D{{Key: "ok", Value: 0.0},
			{Key: "errmsg", Value: "not primary and secondaryOk=false"},
			{Key: "code", Value: int32(13435)}, {Key: "codeName", Value: "NotPrimaryNoSecondaryOk"}})
		_ = wire.Write(theirs, out)
	}()
	r := &Router{log: slog.New(slog.NewTextHandler(io.Discard, nil)), primary: "old:27017"}
	// Keeps the background lookup from running: there is no fast tier to ask.
	r.primaryProbeAt = time.Now()
	conn := &conn{r: r, upstream: mine, log: r.log, dialed: "old:27017"}
	m := command(t, cmd)
	raw, _ := m.CommandDoc()
	out, ok := conn.mayRun(context.Background(), m, raw, "shop")
	if ok {
		t.Fatal("the aggregate ran although its explain was refused")
	}
	if msg := refusalText(t, out); !strings.Contains(msg, "not primary") {
		t.Fatalf("refusal %q is not the fast tier's own", msg)
	}
	if !conn.closeAfterReply {
		t.Error("the connection stays open, pinned to a member that is no longer primary")
	}
	if r.primaryKnown() {
		t.Error("the pin was not marked doubtful")
	}
}

// MONGODB-X509 takes the identity from the connection's certificate, and the
// connection to the fast tier carries the router's. Through the proxy it can
// only ever authenticate a client as the router.
func TestX509IsRecognisedWhereverItIsAsked(t *testing.T) {
	x509 := bson.D{{Key: "mechanism", Value: "MONGODB-X509"}}
	for _, c := range []struct {
		name string
		cmd  bson.D
		want bool
	}{
		{"authenticate", append(bson.D{{Key: "authenticate", Value: 1}}, x509...), true},
		{"saslStart", append(bson.D{{Key: "saslStart", Value: 1}}, x509...), true},
		{"hello", bson.D{{Key: "hello", Value: 1}, {Key: "speculativeAuthenticate",
			Value: append(bson.D{{Key: "authenticate", Value: 1}}, x509...)}}, true},
		{"isMaster", bson.D{{Key: "isMaster", Value: 1}, {Key: "speculativeAuthenticate",
			Value: bson.D{{Key: "authenticate", Value: 1}, {Key: "mechanism", Value: "mongodb-x509"}}}}, true},
		{"saslStart", bson.D{{Key: "saslStart", Value: 1}, {Key: "mechanism", Value: "SCRAM-SHA-256"}}, false},
		{"hello", bson.D{{Key: "hello", Value: 1}, {Key: "speculativeAuthenticate",
			Value: bson.D{{Key: "saslStart", Value: 1}, {Key: "mechanism", Value: "SCRAM-SHA-256"}}}}, false},
		{"hello", bson.D{{Key: "hello", Value: 1}}, false},
	} {
		if got := takesIdentityFromTransport(c.name, rawDoc(t, c.cmd)); got != c.want {
			t.Errorf("%s %v: %v, want %v", c.name, c.cmd, got, c.want)
		}
	}
}

// A driver sends an update's statements as a payload sequence, and an upsert
// among them needs insert as well as update, however it arrived.
func TestUpsertInASequenceNeedsInsert(t *testing.T) {
	msg, err := wire.NewMsgSequenced(1, 0, bson.D{{Key: "update", Value: "orders"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: 1}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}},
			{Key: "upsert", Value: true}}}},
		{Key: "$db", Value: "shop"}}, "updates")
	if err != nil {
		t.Fatal(err)
	}
	f := &fastTier{users: alice, privileges: bson.A{privilege("shop", "orders", "update")}}
	if _, denied := gatedConn(t, f).proxiedGate(msg, "update", "shop"); !denied {
		t.Fatal("an upsert sent as a sequence passed with update alone")
	}
}

// A read ahead on the archive runs with the router's credentials before the
// fast tier has judged the find, so under proxied authentication it waits
// until the fast tier has named a user, unless access control is off.
func TestSpeculationWaitsForAUser(t *testing.T) {
	f := &fastTier{}
	c := gatedConn(t, f)
	if c.maySpeculate() {
		t.Fatal("an unauthenticated connection had the archive read ahead")
	}
	c.observedUser = "alice@admin"
	f.probes = nil
	if !c.maySpeculate() || len(f.probes) != 0 {
		t.Fatalf("a named user was not allowed, or cost a probe: %v", f.probes)
	}
	off := gatedConn(t, &fastTier{authOff: true})
	if !off.maySpeculate() {
		t.Fatal("with access control off, reads ahead stopped")
	}
}

// mongod lists the same privileges in a different order on every call, so the
// key that decides whether a parse is reused ignores their order and nothing
// else: a changed action, resource, user or role is a different key.
func TestAuthInfoKeyIgnoresOnlyPrivilegeOrder(t *testing.T) {
	info := func(users bson.A, roles bson.A, privs ...bson.D) bson.RawValue {
		ps := bson.A{}
		for _, p := range privs {
			ps = append(ps, p)
		}
		raw, err := bson.Marshal(bson.D{{Key: "authInfo", Value: bson.D{
			{Key: "authenticatedUsers", Value: users},
			{Key: "authenticatedUserRoles", Value: roles},
			{Key: "authenticatedUserPrivileges", Value: ps},
		}}})
		if err != nil {
			t.Fatal(err)
		}
		return bson.Raw(raw).Lookup("authInfo")
	}
	key := func(v bson.RawValue) [32]byte {
		k, ok := authInfoKey(v)
		if !ok {
			t.Fatal("no key for a well formed authInfo")
		}
		return k
	}
	a := privilege("shop", "orders", "insert", "find")
	b := privilege("shop", "carts", "update")
	reader := bson.A{bson.D{{Key: "role", Value: "read"}, {Key: "db", Value: "shop"}}}
	base := key(info(alice, reader, a, b))
	if key(info(alice, reader, b, a)) != base {
		t.Fatal("the same privileges in another order gave another key")
	}
	for name, other := range map[string]bson.RawValue{
		"an action less":   info(alice, reader, privilege("shop", "orders", "find"), b),
		"another resource": info(alice, reader, a, privilege("shop", "carts2", "update")),
		"a privilege less": info(alice, reader, a),
		"another user":     info(bson.A{bson.D{{Key: "user", Value: "bob"}, {Key: "db", Value: "admin"}}}, reader, a, b),
		"another role":     info(alice, bson.A{}, a, b),
	} {
		if key(other) == base {
			t.Errorf("%s gave the same key", name)
		}
	}
}

// With router.privileges_ttl the fast tier is asked once per window, not once
// per write. A role revoked inside the window reaches the guards when it ends,
// and a connection that starts authenticating again forgets what it was told.
func TestProxiedGateRemembersPrivilegesForTheirTTL(t *testing.T) {
	f := &fastTier{users: alice, privileges: bson.A{privilege("shop", "orders", "insert")}}
	c := gatedConn(t, f)
	c.r.cfg.PrivilegesTTL = config.Duration(time.Hour)
	for i := 0; i < 3; i++ {
		if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); denied {
			t.Fatalf("write %d: an insert the user is granted was refused", i+1)
		}
	}
	if got := len(f.probes); got != 1 {
		t.Fatalf("the fast tier was asked %d times for 3 writes inside the window, want 1: %v", got, f.probes)
	}
	if got := c.r.Stats.PrivilegesRemembered.Load(); got != 2 {
		t.Fatalf("privileges_remembered %d, want 2", got)
	}

	f.privileges = bson.A{privilege("shop", "", "find")}
	c.proxAt = time.Now().Add(-2 * time.Hour)
	if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); !denied {
		t.Fatal("an insert after the window ended was judged on the privileges from before the revoke")
	}

	f.privileges = bson.A{privilege("shop", "orders", "insert")}
	c.proxAt = time.Now()
	c.forgetPrivilegesOn("saslStart")
	if _, denied := c.proxiedGate(command(t, insertOrders), "insert", "shop"); denied {
		t.Fatal("after authenticating again the connection was judged on what it was told before")
	}
	if got := len(f.probes); got != 3 {
		t.Fatalf("the fast tier was asked %d times, want 3 (first, after the window, after saslStart): %v", got, f.probes)
	}
	for _, name := range []string{"saslContinue", "authenticate", "logout", "hello", "isMaster", "ismaster"} {
		c.proxAt = time.Now()
		c.forgetPrivilegesOn(name)
		if !c.proxAt.IsZero() {
			t.Errorf("%s did not forget the remembered privileges", name)
		}
	}
	c.proxAt = time.Now()
	c.forgetPrivilegesOn("insert")
	if c.proxAt.IsZero() {
		t.Error("an insert forgot the remembered privileges")
	}
}
