package router

import (
	"testing"

	"github.com/zelmario/thermocline/internal/authz"
)

// Two users of one name in two databases are two users, and the query
// cache must not give one the other's answers.
func TestCacheIdentityKeepsTheUsersDatabase(t *testing.T) {
	a := &conn{grants: &authz.Grants{User: "alice", DB: "admin"}}
	b := &conn{grants: &authz.Grants{User: "alice", DB: "app"}}
	if a.identity() == b.identity() {
		t.Fatalf("alice@admin and alice@app share the cache key %q", a.identity())
	}
	p := &conn{observedUser: "alice@admin"}
	if a.identity() != p.identity() {
		t.Fatalf("one user keyed %q under terminate_auth and %q proxied", a.identity(), p.identity())
	}
}
