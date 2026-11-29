package warmer

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// A warm that failed as a timeout can leave the driver's session unable to
// commit, so the next batch is warmed in another. See meta.OwnSession.Spoil.
func TestWarmerReplacesASpoiledSession(t *testing.T) {
	hotURI := os.Getenv("TC_TEST_HOT")
	if hotURI == "" {
		t.Skip("set TC_TEST_HOT to run the spoiled session test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	hot, err := mongo.Connect(options.Client().ApplyURI(hotURI))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hot.Disconnect(context.Background()) }()
	w := &Warmer{hot: hot, log: slog.New(slog.NewTextHandler(io.Discard, nil))}

	a, err := w.session(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w.spoilSession(a, context.Canceled)
	if again, _ := w.session(ctx); again != a {
		t.Fatal("a cancelled warm replaced the session; only a timeout spoils it")
	}
	w.spoilSession(a, context.DeadlineExceeded)
	b, err := w.session(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if b == a {
		t.Fatal("the warmer kept a session a timeout spoiled")
	}
}
