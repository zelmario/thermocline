package lease

import (
	"context"
	"reflect"
	"testing"
	"time"
)

// TestOverlap pins the reading of an empty list as every namespace, on both
// sides, which is how feeder.namespaces reads it.
func TestOverlap(t *testing.T) {
	cases := []struct {
		name   string
		mine   []string
		theirs scope
		shared []string
		ok     bool
	}{
		{"both everything", nil, scope{Everything: true}, nil, true},
		{"mine everything", nil, scope{Namespaces: []string{"a.b"}}, []string{"a.b"}, true},
		{"theirs everything", []string{"a.b", "c.d"}, scope{Everything: true}, []string{"a.b", "c.d"}, true},
		{"disjoint", []string{"a.b"}, scope{Namespaces: []string{"c.d"}}, nil, false},
		{"one shared", []string{"a.b", "c.d"}, scope{Namespaces: []string{"c.d", "e.f"}}, []string{"c.d"}, true},
		{"theirs empty list", nil, scope{}, nil, false},
	}
	for _, c := range cases {
		shared, ok := overlap(c.mine, &c.theirs)
		if ok != c.ok || !reflect.DeepEqual(shared, c.shared) {
			t.Errorf("%s: got %v %v, want %v %v", c.name, shared, ok, c.shared, c.ok)
		}
	}
}

// TestOverlappingPeers runs the comparison against a real archive: two holders
// under different ids that share a namespace see each other, the later one is
// told the other is older, and a disjoint holder or one that recorded no scope
// is not reported.
func TestOverlappingPeers(t *testing.T) {
	cold, done := testCold(t)
	defer done()
	ctx := context.Background()

	first := New(cold, "tctest", "one")
	first.SetScope([]string{"shop.orders", "shop.carts"})
	if err := first.Take(ctx); err != nil {
		t.Fatalf("first take: %v", err)
	}
	time.Sleep(20 * time.Millisecond) // so the two since instants differ
	second := New(cold, "tctest", "two")
	second.SetScope([]string{"shop.carts", "shop.users"})
	if err := second.Take(ctx); err != nil {
		t.Fatalf("second take: %v", err)
	}
	apart := New(cold, "tctest", "three")
	apart.SetScope([]string{"other.things"})
	if err := apart.Take(ctx); err != nil {
		t.Fatalf("third take: %v", err)
	}
	unscoped := New(cold, "tctest", "four")
	if err := unscoped.Take(ctx); err != nil {
		t.Fatalf("fourth take: %v", err)
	}

	peers, err := second.Overlapping(ctx)
	if err != nil {
		t.Fatalf("overlapping: %v", err)
	}
	if len(peers) != 1 || peers[0].ID != "one" || !peers[0].Older ||
		!reflect.DeepEqual(peers[0].Shared, []string{"shop.carts"}) {
		t.Fatalf("the later holder sees %+v, want one older peer sharing shop.carts", peers)
	}
	peers, err = first.Overlapping(ctx)
	if err != nil {
		t.Fatalf("overlapping: %v", err)
	}
	if len(peers) != 1 || peers[0].ID != "two" || peers[0].Older {
		t.Fatalf("the earlier holder sees %+v, want one newer peer", peers)
	}
	if peers, _ := apart.Overlapping(ctx); len(peers) != 0 {
		t.Errorf("a disjoint holder sees %+v", peers)
	}

	// A released lease is no longer a peer.
	if err := first.Release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if peers, _ := second.Overlapping(ctx); len(peers) != 0 {
		t.Errorf("a released holder is still reported: %+v", peers)
	}
}
