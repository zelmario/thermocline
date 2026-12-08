package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"sync"
	"time"
)

// servePprof runs Go's profiler on addr until ctx is done. See
// router.pprof.
//
// Measured before optimising: a sorted slice that replaced a map, on reasoning
// alone, allocated 26% more and ran slower. The profiler is how the router's
// per-command cost is read instead of guessed.
func servePprof(ctx context.Context, addr string, log *slog.Logger) {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.Handle("/debug/pprof/block", sampledWhileAsked("block"))
	mux.Handle("/debug/pprof/mutex", sampledWhileAsked("mutex"))
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	if host, _, err := net.SplitHostPort(addr); err == nil {
		if ip := net.ParseIP(host); host == "" || (ip != nil && !ip.IsLoopback()) {
			log.Warn("the profiler is bound beyond localhost", "addr", addr,
				"why", "a profile exposes command shapes and internals, and collecting one costs CPU")
		}
	}
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	log.Info("profiler listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Error("profiler stopped", "err", err)
	}
}

// The lock and blocking profiles are what a contended mutex shows up in, and
// they are not free: with the blocking profile on for the life of the
// process, recording a stack for every wait of a millisecond or more took
// 7.8% of the router's CPU at 256 clients on 2026-12-08 (runtime.saveblockevent
// in its CPU profile). So they record only while one is being collected.
var sampling struct {
	sync.Mutex
	block, mutex int
}

// sampledWhileAsked serves the named profile over a window: it turns its
// sampling on, lets pprof take the delta over ?seconds= (30 when not given),
// and turns it off again once no other request for it is collecting.
func sampledWhileAsked(name string) http.Handler {
	h := pprof.Handler(name)
	set := func(on bool) {
		sampling.Lock()
		defer sampling.Unlock()
		n := &sampling.block
		if name == "mutex" {
			n = &sampling.mutex
		}
		if on {
			*n++
		} else {
			*n--
		}
		switch {
		case name == "mutex" && *n > 0:
			runtime.SetMutexProfileFraction(100)
		case name == "mutex":
			runtime.SetMutexProfileFraction(0)
		case *n > 0:
			runtime.SetBlockProfileRate(int(time.Millisecond))
		default:
			runtime.SetBlockProfileRate(0)
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		if q.Get("seconds") == "" {
			q.Set("seconds", "30")
			req.URL.RawQuery = q.Encode()
		}
		set(true)
		defer set(false)
		h.ServeHTTP(w, req)
	})
}
