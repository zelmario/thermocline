package meta

import (
	"context"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// The driver behaviour Spoil exists for: after a commit that failed as a
// timeout, a transaction of one statement in the same session reports success
// and is never committed. If this starts failing, the driver no longer does
// it, and Spoil, the pool's check and feeder.replaceFlushSession can be
// reconsidered.
func TestDriverLosesTheNextTransactionAfterACommitTimeout(t *testing.T) {
	hot, ctx := spoiledTestClient(t)
	coll := hot.Database("tc_spoiled").Collection("docs")
	t.Cleanup(func() { _ = coll.Drop(context.Background()) })
	_ = coll.Drop(ctx)
	if err := hot.Database("tc_spoiled").CreateCollection(ctx, "docs"); err != nil {
		t.Fatal(err)
	}
	sess, err := hot.StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(context.Background())
	// What the lost transaction left open holds the collection, and the drop
	// above with it, until transactionLifetimeLimitSeconds. Retire's reason.
	t.Cleanup(func() { (&OwnSession{S: sess}).Retire(hot) })

	spoil(t, ctx, sess, coll)
	_, err = sess.WithTransaction(ctx, func(sc context.Context) (any, error) {
		_, err := coll.InsertOne(sc, bson.D{{Key: "_id", Value: "after"}})
		return nil, err
	})
	n, _ := coll.CountDocuments(ctx, bson.D{{Key: "_id", Value: "after"}})
	if err != nil || n != 0 {
		t.Skipf("the driver now commits after a commit timeout (err %v, found %d): Spoil may no longer be needed", err, n)
	}
	t.Log("as expected: the transaction after a commit timeout reported success and wrote nothing")
}

// A session a transaction spoiled is not lent again, and its place in the
// bound is free for a new one.
func TestPoolDoesNotLendASpoiledSession(t *testing.T) {
	hot, ctx := spoiledTestClient(t)
	p := NewSessionPool(hot, "copyup", 1, nil, nil)
	a, err := p.Get(ctx)
	if err != nil || a == nil {
		t.Fatalf("first session: %v %v", a, err)
	}
	if a.Spoil(context.Canceled) {
		t.Error("a cancelled transaction spoiled the session; only a timeout does")
	}
	if !a.Spoil(context.DeadlineExceeded) {
		t.Fatal("a timeout did not spoil the session")
	}
	p.Put(a)
	b, err := p.Get(ctx)
	if err != nil || b == nil {
		t.Fatalf("after a spoiled session was returned the pool lent nothing: %v", err)
	}
	if b == a || string(b.S.ID()) == string(a.S.ID()) {
		t.Fatal("the pool lent the spoiled session again")
	}
	p.Put(b)
}

func spoiledTestClient(t *testing.T) (*mongo.Client, context.Context) {
	hotURI := os.Getenv("TC_TEST_HOT")
	if hotURI == "" {
		t.Skip("set TC_TEST_HOT to a fast tier to run the spoiled session tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	hot, err := mongo.Connect(options.Client().ApplyURI(hotURI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hot.Disconnect(context.Background()) })
	return hot, ctx
}

// spoil leaves sess the way a commit retry that timed out does: the
// transaction committed, then a second commit failed as a timeout.
func spoil(t *testing.T, ctx context.Context, sess *mongo.Session, coll *mongo.Collection) {
	t.Helper()
	expired, stop := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer stop()
	err := mongo.WithSession(ctx, sess, func(sc context.Context) error {
		if err := sess.StartTransaction(); err != nil {
			return err
		}
		if _, err := coll.InsertOne(sc, bson.D{{Key: "_id", Value: "before"}}); err != nil {
			return err
		}
		if err := sess.CommitTransaction(sc); err != nil {
			return err
		}
		if err := sess.CommitTransaction(mongo.NewSessionContext(expired, sess)); !mongo.IsTimeout(err) {
			t.Fatalf("the commit retry past its deadline returned %v, want a timeout", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
