package httpguard

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLoopbackOnly(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	for _, c := range []struct {
		addr, host string
		want       int
	}{
		{"127.0.0.1:27812", "127.0.0.1:27812", 200},
		{"127.0.0.1:27812", "localhost:27812", 200},
		{"127.0.0.1:27812", "[::1]:27812", 200},
		{"127.0.0.1:27812", "attacker.example:27812", http.StatusMisdirectedRequest},
		{"localhost:6060", "rebind.example", http.StatusMisdirectedRequest},
		{"[::1]:6060", "evil.example:6060", http.StatusMisdirectedRequest},
		{"0.0.0.0:27812", "node0.internal:27812", 200},
		{":27812", "prometheus-target:27812", 200},
	} {
		req := httptest.NewRequest("GET", "/api/snapshot", nil)
		req.Host = c.host
		rec := httptest.NewRecorder()
		LoopbackOnly(c.addr, ok).ServeHTTP(rec, req)
		if rec.Code != c.want {
			t.Errorf("bound %s, Host %s: %d, want %d", c.addr, c.host, rec.Code, c.want)
		}
	}
}
