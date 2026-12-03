package meta

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// An index on a collection that holds documents takes the two-phase build,
// which waits for its commit quorum. CreateIndex asks for a majority, so a
// set with one member away still finishes the build.
//
// With TC_TEST_MEMBER_DOWN=1 the set is expected to have a voting member down,
// and the test first proves that this is the state that stalls: the same
// build with the server's default quorum must not return in five seconds.
func TestCreateIndexFinishesWithAMemberDown(t *testing.T) {
	hotURI := os.Getenv("TC_TEST_HOT")
	if hotURI == "" {
		t.Skip("set TC_TEST_HOT to a replica set to run the index build test")
	}
	hot, err := mongo.Connect(options.Client().ApplyURI(hotURI))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hot.Disconnect(context.Background()) }()

	coll := hot.Database("tc_test_indexes").Collection(fmt.Sprintf("c%d", time.Now().UnixNano()))
	defer func() { _ = coll.Drop(context.Background()) }()
	docs := make([]any, 1000)
	for i := range docs {
		docs[i] = bson.D{{Key: "_id", Value: i}, {Key: "a", Value: i}, {Key: "b", Value: i}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatal(err)
	}

	if os.Getenv("TC_TEST_MEMBER_DOWN") == "1" {
		sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := coll.Indexes().CreateOne(sctx, mongo.IndexModel{
			Keys: bson.D{{Key: "b", Value: 1}}, Options: options.Index().SetName("by_default_quorum"),
		})
		scancel()
		if err == nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the default quorum's build returned (%v): no member is down, so this proves nothing", err)
		}
	}

	start := time.Now()
	name, err := CreateIndex(ctx, coll.Indexes(), mongo.IndexModel{
		Keys: bson.D{{Key: "a", Value: 1}}, Options: options.Index().SetName("by_majority"),
	})
	if err != nil {
		t.Fatalf("CreateIndex: %v after %v", err, time.Since(start))
	}
	if name != "by_majority" {
		t.Fatalf("CreateIndex built %q", name)
	}
	t.Logf("built in %v", time.Since(start).Round(time.Millisecond))
}
