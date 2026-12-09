package router

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/zelmario/thermocline/internal/config"
)

// A point read goes to a secondary only when it is configured, when the time to
// wait for is known, and when the read carries no read concern or transaction
// of its own; it then carries afterClusterTime at that time.
func TestArchivePointCommandSendsToASecondaryOnlyWhenItMay(t *testing.T) {
	at := bson.Timestamp{T: 100, I: 3}
	find := bson.D{{Key: "find", Value: "orders"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: 7}}}}
	r := &Router{cfg: config.RouterConfig{}}

	if _, opts, sec := r.archivePointCommand(find, at); sec || opts != nil {
		t.Fatal("the default sent a point read to a secondary")
	}
	r.cfg.ArchiveReadsFrom = "secondary"
	if _, _, sec := r.archivePointCommand(find, bson.Timestamp{}); sec {
		t.Fatal("a read with no archive time to wait for went to a secondary")
	}
	for _, k := range []string{"readConcern", "txnNumber", "startTransaction", "autocommit"} {
		cmd := append(append(bson.D(nil), find...), bson.E{Key: k, Value: 1})
		if _, _, sec := r.archivePointCommand(cmd, at); sec {
			t.Errorf("a read carrying %s went to a secondary", k)
		}
	}
	out, opts, sec := r.archivePointCommand(find, at)
	if !sec || opts == nil {
		t.Fatal("a plain point read did not go to a secondary")
	}
	if len(find) != 2 {
		t.Fatal("the caller's command was changed in place")
	}
	rc, ok := out[len(out)-1].Value.(bson.D)
	if out[len(out)-1].Key != "readConcern" || !ok {
		t.Fatalf("no read concern on the command sent: %v", out)
	}
	var got bson.Timestamp
	for _, e := range rc {
		if e.Key == "afterClusterTime" {
			got, _ = e.Value.(bson.Timestamp)
		}
	}
	if got != at {
		t.Fatalf("afterClusterTime %v, want %v", got, at)
	}
}
