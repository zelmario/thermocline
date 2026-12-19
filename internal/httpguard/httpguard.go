// Package httpguard holds what the HTTP endpoints this system serves check
// before they answer.
package httpguard

import (
	"net"
	"net/http"
	"strings"
)

// IsLoopback reports whether a host, without its port, names this machine
// only: localhost or a loopback address.
func IsLoopback(host string) bool {
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// LoopbackOnly wraps h, when addr is bound to loopback, so it answers only a
// request that names a loopback host.
//
// Bound to loopback, an endpoint is still reachable from a browser on the same
// machine, and a page anywhere on the web can make that browser ask it: the
// page's own domain is pointed at 127.0.0.1 after it loads, DNS rebinding, and
// the browser then treats the answer as the page's own. The request still says
// which name it was sent to, and that name is the attacker's domain rather than
// localhost. Bound anywhere else the endpoint is reachable without any of that,
// and Prometheus may scrape it by any name, so nothing is checked.
func LoopbackOnly(addr string, h http.Handler) http.Handler {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || !IsLoopback(host) {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		name := req.Host
		if hn, _, err := net.SplitHostPort(name); err == nil {
			name = hn
		}
		if !IsLoopback(name) {
			http.Error(w, "this endpoint is bound to loopback and answers only requests for localhost",
				http.StatusMisdirectedRequest)
			return
		}
		h.ServeHTTP(w, req)
	})
}
