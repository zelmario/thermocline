package checkpoint

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/zelmario/thermocline/internal/meta"
)

// A beat renews savedAt and leaves the position alone, so it can never move
// the position backwards past a publication made beside it, and it creates
// nothing for a publisher that has published nothing.
func TestBeatRenewsOnlySavedAt(t *testing.T) {
	coldURI := os.Getenv("TC_TEST_COLD")
	if coldURI == "" {
		t.Skip("set TC_TEST_COLD to a replica set")
	}
	ctx := context.Background()
	cold, err := mongo.Connect(options.Client().ApplyURI(coldURI))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cold.Disconnect(ctx) }()
	p := NewPositions(cold)
	id := fmt.Sprintf("beattest-%d", time.Now().UnixNano())
	coll := cold.Database(meta.DB).Collection(meta.PositionsColl)
	defer func() { _, _ = coll.DeleteMany(context.Background(), bson.D{{Key: "_id", Value: id}}) }()

	if err := p.Beat(ctx, id); err != nil {
		t.Fatal(err)
	}
	if n, err := coll.CountDocuments(ctx, bson.D{{Key: "_id", Value: id}}); err != nil || n != 0 {
		t.Fatalf("a beat with no position created a record: n=%d err=%v", n, err)
	}

	at := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	ts := bson.Timestamp{T: uint32(at.Unix()), I: 7}
	if err := p.Save(ctx, id, at, ts, 5*time.Millisecond, 0, true); err != nil {
		t.Fatal(err)
	}
	before, ok, err := p.At(ctx, id)
	if err != nil || !ok {
		t.Fatalf("read after save: ok=%v err=%v", ok, err)
	}
	time.Sleep(20 * time.Millisecond)
	if err := p.Beat(ctx, id); err != nil {
		t.Fatal(err)
	}
	after, ok, err := p.At(ctx, id)
	if err != nil || !ok {
		t.Fatalf("read after beat: ok=%v err=%v", ok, err)
	}
	if !after.SavedAt.After(before.SavedAt) {
		t.Fatalf("savedAt not renewed: before %v after %v", before.SavedAt, after.SavedAt)
	}
	if !after.At.Equal(before.At) || after.TS != before.TS || after.EveryMS != before.EveryMS {
		t.Fatalf("a beat changed the position: before at=%v ts=%v every=%d, after at=%v ts=%v every=%d",
			before.At, before.TS, before.EveryMS, after.At, after.TS, after.EveryMS)
	}
	if (after.SkewMS == nil) != (before.SkewMS == nil) {
		t.Fatalf("a beat changed the skew: before %v after %v", before.SkewMS, after.SkewMS)
	}
}
