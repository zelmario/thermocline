package meta

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// Any user may open a session with the warmer's id: mongod keys it by id and
// uid, so it is that user's own, and its inserts carry the warmer's id. A
// record that names the warmer's uid matches only that uid; one from before
// uids were recorded still matches by id.
func TestRegisterMatchesTheUIDItRecorded(t *testing.T) {
	hotURI := os.Getenv("TC_TEST_HOT")
	if hotURI == "" {
		t.Skip("set TC_TEST_HOT to a fast tier to run the session register test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	hot, err := mongo.Connect(options.Client().ApplyURI(hotURI))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hot.Disconnect(context.Background()) }()

	sess, err := hot.StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(context.Background())

	uid := SessionUID(ctx, hot, sess)
	if len(uid) != 64 {
		t.Fatalf("SessionUID = %q, want the hex of a 32-byte uid", uid)
	}
	if err := RegisterSession(ctx, hot, sess.ID(), "test", uid); err != nil {
		t.Fatal(err)
	}
	id := SessionHex(sess.ID())
	defer func() {
		_, _ = hot.Database(DB).Collection(Sessions).DeleteOne(context.Background(), bson.D{{Key: "_id", Value: id}})
	}()

	reg := NewSessionRegister(hot)
	if yes, err := reg.Ours(ctx, id, uid); err != nil || !yes {
		t.Fatalf("the registered session with its own uid is not ours (%v)", err)
	}
	other := "00" + uid[2:]
	if yes, _ := reg.Ours(ctx, id, other); yes {
		t.Fatal("another user's session with the same id was taken for ours")
	}

	// A record with no uid, as an older warmer wrote it, matches by id.
	old := SessionHex(sess.ID())[:30] + "ff"
	// At majority, as RegisterSession writes: Ours reads at majority, and an
	// insert acknowledged by the primary alone was not there yet for it.
	if _, err := hot.Database(DB).Collection(Sessions,
		options.Collection().SetWriteConcern(writeconcern.Majority())).InsertOne(ctx,
		bson.D{{Key: "_id", Value: old}, {Key: "kind", Value: "warmer"}}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = hot.Database(DB).Collection(Sessions).DeleteOne(context.Background(), bson.D{{Key: "_id", Value: old}})
	}()
	if yes, _ := NewSessionRegister(hot).Ours(ctx, old, other); !yes {
		t.Fatal("a record without a uid stopped matching by id")
	}
}

// A warmer or router killed inside a transaction of its registered session
// left it open, and an insert of the same _id, which is what a copy-up is,
// waited for mongod to give it up: 72 seconds on the box. The next process on
// the host ends the sessions a dead one registered.
func TestEndDeadSessionsFreesWhatAKilledProcessHeld(t *testing.T) {
	hotURI := os.Getenv("TC_TEST_HOT")
	if hotURI == "" {
		t.Skip("set TC_TEST_HOT to a fast tier to run the dead session test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	hot, err := mongo.Connect(options.Client().ApplyURI(hotURI))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hot.Disconnect(context.Background()) }()
	coll := hot.Database("tc_deadsess").Collection("docs")
	_ = coll.Drop(ctx)
	defer func() { _ = coll.Drop(context.Background()) }()
	if err := hot.Database("tc_deadsess").CreateCollection(ctx, "docs"); err != nil {
		t.Fatal(err)
	}

	// A pid that ran and is gone.
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Skipf("cannot run a child to get a dead pid: %v", err)
	}
	dead := cmd.Process.Pid

	sess, err := hot.StartSession()
	if err != nil {
		t.Fatal(err)
	}
	if err := RegisterSession(ctx, hot, sess.ID(), "test", ""); err != nil {
		t.Fatal(err)
	}
	id := SessionHex(sess.ID())
	reg := hot.Database(DB).Collection(Sessions)
	defer func() { _, _ = reg.DeleteOne(context.Background(), bson.D{{Key: "_id", Value: id}}) }()
	if _, err := reg.UpdateOne(ctx, bson.D{{Key: "_id", Value: id}}, bson.D{{Key: "$set", Value: bson.D{{Key: "pid", Value: dead}}}}); err != nil {
		t.Fatal(err)
	}
	// The killed process's insert, never committed and never ended.
	if err := sess.StartTransaction(); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertOne(mongo.NewSessionContext(ctx, sess), bson.D{{Key: "_id", Value: 5}, {Key: "by", Value: "killed"}}); err != nil {
		t.Fatal(err)
	}

	n, err := EndDeadSessions(ctx, hot)
	if err != nil {
		t.Fatal(err)
	}
	if n < 1 {
		t.Errorf("EndDeadSessions ended %d sessions, want the dead process's", n)
	}
	ictx, icancel := context.WithTimeout(ctx, 10*time.Second)
	defer icancel()
	t0 := time.Now()
	if _, err := coll.InsertOne(ictx, bson.D{{Key: "_id", Value: 5}, {Key: "by", Value: "copy-up"}}); err != nil {
		t.Fatalf("an insert of the _id a dead process held failed after %s: %v; it waits until mongod "+
			"ends the transaction, a minute by default", time.Since(t0).Round(time.Millisecond), err)
	}
	var rec SessionRecord
	if err := reg.FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	if rec.PID != 0 || rec.Host != "" {
		t.Errorf("the ended session still names host %q pid %d, so every start would end it again", rec.Host, rec.PID)
	}

	// And a live process's session, this one's, is left alone.
	live, err := hot.StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer live.EndSession(context.Background())
	if err := RegisterSession(ctx, hot, live.ID(), "test", ""); err != nil {
		t.Fatal(err)
	}
	lid := SessionHex(live.ID())
	defer func() { _, _ = reg.DeleteOne(context.Background(), bson.D{{Key: "_id", Value: lid}}) }()
	if err := reg.FindOne(ctx, bson.D{{Key: "_id", Value: lid}, {Key: "pid", Value: os.Getpid()}}).Err(); err != nil {
		t.Errorf("a registration does not name this process: %v", err)
	}
}
