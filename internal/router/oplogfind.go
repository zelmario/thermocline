package router

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

// oplogFind runs a find on the fast tier's oplog within budget, and is not
// stopped by the caller going away.
//
// The checks ran on the caller's context. The tail read is started beside the
// archive read and its answer is often not needed by the time it arrives, and
// a read that returned early cancelled it mid-flight. The driver closes a
// connection whose operation is cancelled while it waits for the reply, so the
// next check dialled and authenticated a new one. Measured on the Docker rig
// on 2026-12-03 under the Percona load generator at 32 workers, with the fast
// tier's primary at its two-CPU limit: the router opened 45 connections a
// second to it, each with a SCRAM exchange, and mongod logged 13 finds a second
// on local.oplog.rs interrupted because their client disconnected. A plain
// primary under the same load opened 67 in two minutes.
//
// The budget is still kept: the driver sends a context deadline to the server
// as maxTimeMS, so a slow read ends there with an error and the connection
// goes back to the pool. One left to finish costs at most its budget.
func (r *Router) oplogFind(ctx context.Context, cmd bson.D, budget time.Duration, out any) error {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	return r.hot.Database("local").RunCommand(cctx, cmd,
		options.RunCmd().SetReadPreference(readpref.Primary())).Decode(out)
}
