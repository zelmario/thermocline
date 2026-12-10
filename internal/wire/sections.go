package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sort"
	"strconv"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Payloads returns the kind 1 document sequences, keyed by identifier.
//
// Drivers move bulk arrays out of the command document and into these
// sequences: the documents of an insert, the updates of an update, the deletes
// of a delete. A proxy that only reads the command document sees an update
// command with no updates in it, so anything inspecting a write has to look in
// both places.
func (m *Message) Payloads() map[string][]bson.Raw {
	if m.Header.OpCode != OpMsg {
		return nil
	}
	body := m.Body()
	if len(body) < 4 {
		return nil
	}
	flags := binary.LittleEndian.Uint32(body[0:4])

	end := len(body)
	if flags&flagChecksumPresent != 0 {
		if end < 8 {
			return nil
		}
		end -= 4
	}

	var out map[string][]bson.Raw
	pos := 4
	for pos < end {
		kind := body[pos]
		pos++
		switch kind {
		case 0:
			doc, err := readDoc(body, pos, end)
			if err != nil {
				return out
			}
			pos += len(doc)
		case 1:
			if pos+4 > end {
				return out
			}
			size := int(int32(binary.LittleEndian.Uint32(body[pos : pos+4])))
			if size < 4 || pos+size > end {
				return out
			}
			secEnd := pos + size
			p := pos + 4

			nul := bytes.IndexByte(body[p:secEnd], 0)
			if nul < 0 {
				return out
			}
			id := string(body[p : p+nul])
			p += nul + 1

			var docs []bson.Raw
			for p < secEnd {
				doc, err := readDoc(body, p, secEnd)
				if err != nil {
					break
				}
				docs = append(docs, doc)
				p += len(doc)
			}
			if out == nil {
				out = make(map[string][]bson.Raw, 1)
			}
			// One identifier, one sequence. A second sequence with the same
			// name replaces the first here rather than adding to it, which
			// would matter if a client could split a write's documents across
			// two of them and have the guards judge only half. It cannot: the
			// spec says "each identifier MUST be unique per message", and
			// measured against mongod 6.0 the server refuses such a message
			// outright with 40431 "Duplicate document sequence: documents". The
			// router forwards it and the client gets that error, so nothing
			// lands on either tier.
			out[id] = docs
			pos = secEnd
		default:
			return out
		}
	}
	return out
}

// FirstOf returns the first document of a bulk array, whether the driver put it
// in the command document or in a kind 1 sequence.
func (m *Message) FirstOf(field string) (bson.Raw, bool) {
	if payloads := m.Payloads(); payloads != nil {
		if docs, ok := payloads[field]; ok && len(docs) > 0 {
			return docs[0], true
		}
	}

	doc, err := m.CommandDoc()
	if err != nil {
		return nil, false
	}
	val, err := doc.LookupErr(field)
	if err != nil {
		return nil, false
	}
	arr, ok := val.ArrayOK()
	if !ok {
		return nil, false
	}
	vals, err := arr.Values()
	if err != nil || len(vals) == 0 {
		return nil, false
	}
	sub, ok := vals[0].DocumentOK()
	if !ok {
		return nil, false
	}
	return sub, true
}

// AllOf returns every document of a bulk array, from wherever the driver put
// it. Needed by anything that has to inspect a whole batch rather than decide
// on its first statement, such as checking a multi-document insert for keys
// that are already taken.
func (m *Message) AllOf(field string) []bson.Raw {
	if payloads := m.Payloads(); payloads != nil {
		if docs, ok := payloads[field]; ok {
			return docs
		}
	}

	doc, err := m.CommandDoc()
	if err != nil {
		return nil
	}
	val, err := doc.LookupErr(field)
	if err != nil {
		return nil
	}
	arr, ok := val.ArrayOK()
	if !ok {
		return nil
	}
	vals, err := arr.Values()
	if err != nil {
		return nil
	}
	out := make([]bson.Raw, 0, len(vals))
	for _, v := range vals {
		if sub, ok := v.DocumentOK(); ok {
			out = append(out, sub)
		}
	}
	return out
}

// CountOf reports how many documents a bulk array holds, from either place.
func (m *Message) CountOf(field string) int {
	if payloads := m.Payloads(); payloads != nil {
		if docs, ok := payloads[field]; ok {
			return len(docs)
		}
	}
	doc, err := m.CommandDoc()
	if err != nil {
		return 0
	}
	val, err := doc.LookupErr(field)
	if err != nil {
		return 0
	}
	arr, ok := val.ArrayOK()
	if !ok {
		return 0
	}
	vals, err := arr.Values()
	if err != nil {
		return 0
	}
	return len(vals)
}

// Inlined returns the command document with every payload sequence the
// message carries added to it as an array field, so code that reads a command
// as one document sees all of it.
//
// A driver sends a bulkWrite's ops and nsInfo as payload sequences, which the
// bulkWrite specification requires, and CommandDoc returns the body alone.
// Read from the body, a driver's bulkWrite had no nsInfo, so it went through
// with no guard at all; only mongosh, which inlines both, was ever checked.
// A field the body already has is left as it is.
func (m *Message) Inlined() (bson.Raw, error) {
	doc, err := m.CommandDoc()
	if err != nil {
		return nil, err
	}
	payloads := m.Payloads()
	if len(payloads) == 0 {
		return doc, nil
	}
	// Written as bytes: the body's own elements, then each sequence as an
	// array. Built as a bson.D and marshalled, it cost 1.6% of the proxy's
	// CPU on plgm's mix, every insert a driver sends being a sequence.
	// TestInlinedMatchesTheReference holds it to the bytes that gave.
	body, ok := elementBytes(doc)
	if !ok {
		return nil, errCorruptCommand
	}
	names := make([]string, 0, len(payloads))
	size := len(doc)
	for name, docs := range payloads {
		if _, lerr := doc.LookupErr(name); lerr == nil {
			continue
		}
		names = append(names, name)
		size += len(name) + 16
		for _, d := range docs {
			size += len(d) + 8
		}
	}
	sort.Strings(names)
	out := make([]byte, 4, size+5)
	out = append(out, body...)
	var key [20]byte
	for _, name := range names {
		var at int32
		at, out = bsoncore.AppendArrayElementStart(out, name)
		for i, d := range payloads[name] {
			out = bsoncore.AppendDocumentElement(out, string(strconv.AppendInt(key[:0], int64(i), 10)), d)
		}
		out, err = bsoncore.AppendArrayEnd(out, at)
		if err != nil {
			return nil, err
		}
	}
	out = append(out, 0)
	binary.LittleEndian.PutUint32(out, uint32(len(out)))
	return out, nil
}

// elementBytes returns the bytes of the elements bson.Raw.Elements would
// return for doc, end to end, and false where it would fail: the same reads
// and checks, without the slice.
func elementBytes(doc []byte) ([]byte, bool) {
	if len(doc) == 0 {
		return nil, true
	}
	length, rem, ok := bsoncore.ReadLength(doc)
	if !ok {
		return nil, false
	}
	length -= 4
	used := 0
	var elem bsoncore.Element
	for length > 1 {
		elem, rem, ok = bsoncore.ReadElement(rem)
		length -= int32(len(elem))
		if !ok || elem.Validate() != nil {
			return nil, false
		}
		used += len(elem)
	}
	return doc[4 : 4+used], true
}

// errCorruptCommand is a command document whose elements do not read.
var errCorruptCommand = errors.New("wire: command document is corrupt")
