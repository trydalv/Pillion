package session

import (
	"bytes"
	"encoding/hex"
	"testing"
)

func TestWire(t *testing.T) {
	for _, x := range []struct {
		id   uint32
		data []byte
		hex  string
	}{
		{0, nil, ""}, {41, []byte{}, "0000000029"}, {41, []byte{14, 144, 3}, "00000000290e9003"},
		{42, []byte{14, 144, 3, 6, 69, 85, 82}, "000000002a0e900306455552"},
	} {
		wire, err := Frame(x.id, x.data)
		if err != nil || hex.EncodeToString(wire) != x.hex {
			t.Fatal(err, wire)
		}
		id, data, err := Unframe(wire)
		if err != nil || id != x.id || !bytes.Equal(x.data, data) || (x.data == nil) != (data == nil) {
			t.Fatal(id, data, err)
		}
	}
	for _, b := range [][]byte{{}, {0, 0, 0, 1}, {1, 0, 0, 0, 1}, {0, 0, 0, 0, 0}} {
		if _, _, err := Unframe(b); err == nil {
			t.Fatal(b)
		}
	}
	if _, err := Frame(41, nil); err == nil {
		t.Fatal("writer on tombstone")
	}
	if _, err := Frame(0, []byte{}); err == nil {
		t.Fatal("missing writer")
	}
}

func FuzzPrefix(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0, 1})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, in []byte) {
		id, p, err := Unframe(in)
		if err != nil {
			return
		}
		out, err := Frame(id, p)
		if err != nil || !bytes.Equal(in, out) {
			t.Fatal(err)
		}
	})
}
