package main

import (
	"log/slog"
	"os"
	"runtime/debug"
)

// routerGCPercent is the garbage collector's target for a process running the
// router, in place of Go's default of 100.
//
// The router allocates for every command it reads and forwards and keeps very
// little: its live heap is tens of megabytes. At the default, the collector ran
// every time that much more was allocated, which at thousands of commands a
// second is many times a second, and its marking and the allocation it slows
// were CPU taken from the proxy and, on a shared host, from mongod. Measured on
// the Docker box on 2026-12-16 with plgm at 64 workers, interleaved with the
// default, two runs each: the router's CPU per command went from 399us (both
// runs) to 373us and 346us with GOGC=400, and its resident memory at most from
// 57 MB to 112 MB.
//
// GOGC in the environment still wins, so a deployment that wants the default
// back, or a memory limit instead, sets it there.
const routerGCPercent = 400

// tuneRouterGC applies routerGCPercent unless GOGC says otherwise.
func tuneRouterGC(log *slog.Logger) {
	if _, set := os.LookupEnv("GOGC"); set {
		return
	}
	debug.SetGCPercent(routerGCPercent)
	log.Debug("garbage collector target set for a proxy", "gogc", routerGCPercent)
}
