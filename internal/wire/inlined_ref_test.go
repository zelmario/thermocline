package wire

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestInlinedMatchesTheReference holds Inlined and CommandName, rewritten to
// stop allocating, to the versions they replaced: the same bytes and the same
// failures, for bodies with and without sequences, a sequence named like a
// body field, more than one sequence, and corrupt bodies.
func TestInlinedMatchesTheReference(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	keys := []string{"insert", "find", "update", "documents", "updates", "ordered", "$db", "lsid", "filter", "x"}
	ids := []string{"documents", "updates", "deletes", "ops", "nsInfo", "ordered"}
	for i := 0; i < 20000; i++ {
		d := bson.D{}
		for j := rng.Intn(6); j > 0; j-- {
			var v any = int32(rng.Intn(9))
			if rng.Intn(3) == 0 {
				v = bson.D{{Key: "a", Value: strconv.Itoa(rng.Intn(9))}}
			}
			d = append(d, bson.E{Key: keys[rng.Intn(len(keys))], Value: v})
		}
		cmd, err := bson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		if i%7 == 0 {
			// A string with no terminator, which only Validate notices: the
			// lengths all still fit.
			if at := bytes.Index(cmd, []byte("\x00\x00\x00")); at > 0 {
				cmd = append([]byte(nil), cmd...)
				if k := bytes.LastIndexByte(cmd[:len(cmd)-1], 0); k > 4 {
					cmd[k] = 'z'
				}
			}
		} else if rng.Intn(5) == 0 && len(cmd) > 6 {
			cmd = append([]byte(nil), cmd...)
			cmd[4+rng.Intn(len(cmd)-4)] ^= byte(1 + rng.Intn(255))
		}
		var body []byte
		body = binary.LittleEndian.AppendUint32(body, 0)
		body = append(body, 0)
		body = append(body, cmd...)
		for n := rng.Intn(4); n > 0; n-- {
			s := make([]byte, 4)
			s = append(s, ids[rng.Intn(len(ids))]...)
			s = append(s, 0)
			for k := rng.Intn(4); k > 0; k-- {
				doc, _ := bson.Marshal(bson.D{{Key: "_id", Value: rng.Intn(100)}})
				s = append(s, doc...)
			}
			binary.LittleEndian.PutUint32(s[0:4], uint32(len(s)))
			body = append(body, 1)
			body = append(body, s...)
		}
		raw := make([]byte, HeaderLen)
		binary.LittleEndian.PutUint32(raw[0:4], uint32(HeaderLen+len(body)))
		binary.LittleEndian.PutUint32(raw[12:16], uint32(OpMsg))
		raw = append(raw, body...)
		m := &Message{Header: Header{Length: int32(len(raw)), OpCode: OpMsg}, Raw: raw}

		got, gerr := m.Inlined()
		want, werr := inlinedReference(m)
		if (gerr == nil) != (werr == nil) || !bytes.Equal(got, want) {
			t.Fatalf("Inlined of %x:\n got %v %v\nwant %v %v", raw, bson.Raw(got), gerr, bson.Raw(want), werr)
		}
		gn, gdb, gerr := m.CommandName()
		wn, wdb, werr := commandNameReference(m)
		if gn != wn || gdb != wdb || (gerr == nil) != (werr == nil) {
			t.Fatalf("CommandName of %x: got %q %q %v, want %q %q %v", raw, gn, gdb, gerr, wn, wdb, werr)
		}
	}
}

// What Inlined and CommandName were before they stopped allocating.
func inlinedReference(m *Message) (bson.Raw, error) {
	doc, err := m.CommandDoc()
	if err != nil {
		return nil, err
	}
	payloads := m.Payloads()
	if len(payloads) == 0 {
		return doc, nil
	}
	elems, err := doc.Elements()
	if err != nil {
		return nil, err
	}
	out := make(bson.D, 0, len(elems)+len(payloads))
	for _, e := range elems {
		out = append(out, bson.E{Key: e.Key(), Value: e.Value()})
	}
	names := make([]string, 0, len(payloads))
	for name := range payloads {
		if _, lerr := doc.LookupErr(name); lerr == nil {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		arr := make(bson.A, 0, len(payloads[name]))
		for _, d := range payloads[name] {
			arr = append(arr, d)
		}
		out = append(out, bson.E{Key: name, Value: arr})
	}
	return bson.Marshal(out)
}

func commandNameReference(m *Message) (name, db string, err error) {
	doc, err := m.CommandDoc()
	if err != nil {
		return "", "", err
	}
	elems, err := doc.Elements()
	if err != nil || len(elems) == 0 {
		return "", "", ErrNotCommand
	}
	name = elems[0].Key()

	if v, lookupErr := doc.LookupErr("$db"); lookupErr == nil {
		db, _ = v.StringValueOK()
	}
	// A legacy OP_QUERY does not carry $db. It names the database in the
	// collection instead, as "shop.$cmd", and reading only $db therefore left
	// the database empty for every command that arrived that way.
	//
	// That matters because the router builds a namespace as db + "." + coll and
	// asks whether it is tiered. An empty database makes that ".orders", which
	// is managed by nothing, so the completeness guard, the copy-up and the
	// unique key checks were all skipped and the fast tier's partial answer went
	// back as success. The authorization check fails closed on the same input,
	// which is the right way round but hides the problem rather than showing it.
	if db == "" && m.Header.OpCode == OpQuery {
		if full, ok := m.OpQueryCollection(); ok {
			if i := strings.IndexByte(full, '.'); i > 0 {
				db = full[:i]
			}
		}
	}
	return name, db, nil
}
