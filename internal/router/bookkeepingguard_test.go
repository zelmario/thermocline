package router

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/zelmario/thermocline/internal/meta"
	"github.com/zelmario/thermocline/internal/wire"
)

// Every way a client command can name the bookkeeping is refused, and a
// command that only carries the name as data is not.
func TestTouchesBookkeeping(t *testing.T) {
	M := meta.DB
	cases := []struct {
		name  string
		doc   bson.D
		seq   string
		touch bool
	}{
		{"find in it", bson.D{{Key: "find", Value: "sessions"}, {Key: "$db", Value: M}}, "", true},
		{"insert into it", bson.D{{Key: "insert", Value: "sessions"}, {Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: "ab"}}}}, {Key: "$db", Value: M}}, "documents", true},
		{"$out into it", bson.D{{Key: "aggregate", Value: "orders"}, {Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$out", Value: bson.D{{Key: "db", Value: M}, {Key: "coll", Value: "sessions"}}}}}},
			{Key: "cursor", Value: bson.D{}}, {Key: "$db", Value: "shop"}}, "", true},
		{"$merge into it", bson.D{{Key: "aggregate", Value: "orders"}, {Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$merge", Value: bson.D{{Key: "into", Value: bson.D{{Key: "db", Value: M}, {Key: "coll", Value: "keys"}}}}}}}},
			{Key: "cursor", Value: bson.D{}}, {Key: "$db", Value: "shop"}}, "", true},
		{"rename into it", bson.D{{Key: "renameCollection", Value: "shop.orders"}, {Key: "to", Value: M + ".sessions"}, {Key: "$db", Value: "admin"}}, "", true},
		{"bulkWrite nsInfo sequence", bson.D{{Key: "bulkWrite", Value: int32(1)},
			{Key: "ops", Value: bson.A{bson.D{{Key: "delete", Value: int32(0)}, {Key: "filter", Value: bson.D{}}, {Key: "multi", Value: true}}}},
			{Key: "nsInfo", Value: bson.A{bson.D{{Key: "ns", Value: M + ".keys"}}}}, {Key: "$db", Value: "admin"}}, "nsInfo", true},
		{"its name as data", bson.D{{Key: "insert", Value: "notes"}, {Key: "documents", Value: bson.A{bson.D{{Key: "text", Value: "see " + M + ".keys"}}}}, {Key: "$db", Value: "shop"}}, "documents", false},
		{"an application read", bson.D{{Key: "find", Value: "orders"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: int64(1)}}}, {Key: "$db", Value: "shop"}}, "", false},
	}
	for _, tc := range cases {
		var msg *wire.Message
		var err error
		if tc.seq != "" {
			msg, err = wire.NewMsgSequenced(1, 0, tc.doc, tc.seq)
		} else {
			msg, err = wire.NewMsg(1, 0, tc.doc)
		}
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		name, db, nerr := msg.CommandName()
		if nerr != nil {
			t.Fatalf("%s: %v", tc.name, nerr)
		}
		if got := touchesBookkeeping(msg, name, db); got != tc.touch {
			t.Errorf("%s: touchesBookkeeping = %v, want %v", tc.name, got, tc.touch)
		}
	}
}
