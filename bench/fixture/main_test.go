package main

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestEncoding(t *testing.T) {
	for _, size := range []int{128, 256, 512, 1024, 4096} {
		for _, id := range []int64{0, 1, 63, 64, 8191, 8192, 999999} {
			a, b := make([]byte, size), bytes.Repeat([]byte{255}, size)
			fill(a, id)
			fill(b, id)
			got, n := binary.Varint(a)
			length, m := binary.Varint(a[n:])
			if got != id || m != 2 || int(length)+n+m != size || !bytes.Equal(a, b) {
				t.Fatalf("size %d id %d", size, id)
			}
		}
	}
	// id=1, body length 253, encoded as Avro zig-zag varints.
	a := make([]byte, 256)
	fill(a, 1)
	if !bytes.Equal(a[:3], []byte{2, 250, 3}) {
		t.Fatal(a[:3])
	}
}

func BenchmarkFill256(b *testing.B) {
	buf := make([]byte, 256)
	b.SetBytes(256)
	for i := 0; i < b.N; i++ {
		fill(buf, int64(i))
	}
}
