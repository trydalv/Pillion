// Generate fixed-size binary Avro Sample datums without a registry prefix.
package main

import (
	"bufio"
	"encoding/binary"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
)

func fill(dst []byte, id int64) {
	// Avro longs use zig-zag varints. For the supported sizes the body
	// length always occupies two bytes, regardless of the ID length.
	n := binary.PutVarint(dst, id)
	n += binary.PutVarint(dst[n:], int64(len(dst)-n-2))
	rng := rand.NewPCG(42, uint64(id))
	for len(dst)-n >= 8 {
		binary.LittleEndian.PutUint64(dst[n:], rng.Uint64())
		n += 8
	}
	tail := rng.Uint64()
	for ; n < len(dst); n++ {
		dst[n] = byte(tail)
		tail >>= 8
	}
}

func main() {
	count := flag.Int("count", 10000, "record count")
	size := flag.Int("size", 256, "Avro bytes per record")
	flag.Parse()
	if *size < 128 || *size > 4096 || *count < 1 || *count > 1000000 || int64(*count)*int64(*size) > 256<<20 {
		fmt.Fprintln(os.Stderr, "require 128..4096 bytes, 1..1000000 records, at most 256 MiB")
		os.Exit(2)
	}
	out := bufio.NewWriter(os.Stdout)
	buf := make([]byte, *size)
	for i := 0; i < *count; i++ {
		fill(buf, int64(i))
		if _, err := out.Write(buf); err != nil {
			panic(err)
		}
	}
	if err := out.Flush(); err != nil {
		panic(err)
	}
}
