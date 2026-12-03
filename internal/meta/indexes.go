package meta

import (
	"context"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// CreateIndex builds one index committed by a majority of the set's voting
// members, rather than mongod's default of every one of them.
//
// With the default, a member that cannot vote stops the build for ever: no
// error and no timeout, the command sitting in currentOp with waitingForLock
// false while everything else on the set carries on. promote.Indexer learned
// this first and every other index this system builds was still sent the
// default. Measured on the Docker rig on 2026-12-03: a fast tier secondary
// killed by the kernel for memory, and eight copy-ups of a load generator's
// first second each waited 57 minutes in createIndexes for the session
// register's expiry index. The load generator ran 60 operations and then none.
//
// A server that refuses the option is asked again without it, as
// promote.Indexer does: an index nobody builds is a regression that hides.
func CreateIndex(ctx context.Context, iv mongo.IndexView, model mongo.IndexModel) (string, error) {
	name, err := iv.CreateOne(ctx, model, options.CreateIndexes().SetCommitQuorumMajority())
	if err == nil || !rejectsCommitQuorum(err) {
		return name, err
	}
	return iv.CreateOne(ctx, model)
}

// rejectsCommitQuorum reports a server refusing the option rather than the
// index. Matched on the message because the codes differ by version.
func rejectsCommitQuorum(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "commitquorum") || strings.Contains(msg, "commit quorum")
}
