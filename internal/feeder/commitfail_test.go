package feeder

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/zelmario/thermocline/internal/lease"
	"github.com/zelmario/thermocline/internal/meta"
)

// A commit the driver fails as a timeout leaves the session marked as
// committing, and the next transaction on it sends startTransaction with every
// statement, so its second one is refused. The flush session is replaced after
// a failed commit; see replaceFlushSession.
func TestFlushAfterACommitThatTimedOut(t *testing.T) {
	coldURI := os.Getenv("TC_TEST_COLD")
	if coldURI == "" {
		t.Skip("set TC_TEST_COLD to run the failed commit test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cold, err := mongo.Connect(options.Client().ApplyURI(coldURI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cold.Disconnect(context.WithoutCancel(ctx)) })
	const db = "tc_commitfail"
	nss := []string{db + ".a", db + ".b"}
	markers := cold.Database(meta.DB).Collection(meta.Markers)
	row := bson.D{{Key: "_id", Value: "lease:feeder:commit-fail"}}
	t.Cleanup(func() {
		c := context.WithoutCancel(ctx)
		_ = cold.Database(db).Drop(c)
		_, _ = markers.DeleteOne(c, row)
	})
	_ = cold.Database(db).Drop(ctx)
	_, _ = markers.DeleteOne(ctx, row)
	for _, c := range []string{"a", "b"} {
		if err := cold.Database(db).CreateCollection(ctx, c); err != nil {
			t.Fatal(err)
		}
	}

	hold := lease.New(cold, "feeder", "commit-fail")
	if err := hold.Take(ctx); err != nil {
		t.Fatal(err)
	}
	f := &Feeder{cold: cold, hold: hold, log: slog.New(slog.NewTextHandler(io.Discard, nil))}

	flush := func(id int) error {
		models := map[string][]mongo.WriteModel{}
		ops := map[string][]pendingOp{}
		for _, ns := range nss {
			doc := bson.D{{Key: "_id", Value: id}, {Key: "v", Value: ns}}
			models[ns] = []mongo.WriteModel{mongo.NewReplaceOneModel().
				SetFilter(bson.D{{Key: "_id", Value: id}}).SetReplacement(doc).SetUpsert(true)}
			raw, _ := bson.Marshal(doc)
			ops[ns] = []pendingOp{{ns: ns, id: bson.Raw(raw).Lookup("_id"), doc: raw, kind: actionUpsert}}
		}
		_, err := f.writeFlush(ctx, nss, models, ops, time.Now().UTC())
		return err
	}

	// Both ways the driver can be left: a commit that times out on its first
	// try, and one whose retry does after a first try that went through.
	for _, tc := range []struct {
		name  string
		first bool
	}{{"first try", true}, {"retry", false}} {
		t.Run(tc.name, func(t *testing.T) {
			sess, err := cold.StartSession()
			if err != nil {
				t.Fatal(err)
			}
			hold.RecordSession(sess.ID())
			f.flushSess = sess
			defer func() { f.flushSess.EndSession(context.WithoutCancel(ctx)) }()
			expired, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer stop()
			commitContext = func(sc context.Context) context.Context {
				if !tc.first {
					// The first try lands, then the label-free retry the
					// driver allows on a committed transaction times out.
					if err := mongo.SessionFromContext(sc).CommitTransaction(sc); err != nil {
						t.Fatalf("the commit that should land: %v", err)
					}
				}
				return mongo.NewSessionContext(expired, mongo.SessionFromContext(sc))
			}
			err = flush(100)
			commitContext = func(ctx context.Context) context.Context { return ctx }
			if err == nil {
				t.Fatal("the flush whose commit timed out reported no error")
			}
			if err := flush(200); err != nil {
				t.Fatalf("the next flush, after a commit that timed out: %v", err)
			}
			for _, ns := range nss {
				d, c := splitNS(ns)
				if n, _ := cold.Database(d).Collection(c).CountDocuments(ctx, bson.D{{Key: "_id", Value: 200}}); n != 1 {
					t.Errorf("%s holds %d copies of the next flush's document, want 1", ns, n)
				}
			}
		})
	}
}
