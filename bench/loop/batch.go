package main

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
)

type submit func(context.Context, []byte, []byte, func(error))

// Each submit must call its callback exactly once, including admission failures.
// A buffered completion prevents Kafka's callback thread blocking on gRPC.
func publishBatch(ctx context.Context, send submit, first, schema uint32, data [][]byte) <-chan error {
	result := make(chan error, 1)
	var left atomic.Int32
	left.Store(int32(len(data)))
	var once sync.Once
	var failure error
	done := func(err error) {
		if err != nil {
			once.Do(func() { failure = err })
		}
		if left.Add(-1) == 0 {
			result <- failure
		}
	}
	for i, datum := range data {
		key, value := record(first+uint32(i), schema, datum)
		send(ctx, key, value, done)
	}
	return result
}

func record(id, schema uint32, datum []byte) ([]byte, []byte) {
	key := make([]byte, 4)
	binary.BigEndian.PutUint32(key, id%1024)
	value := make([]byte, 5+len(datum))
	binary.BigEndian.PutUint32(value[1:], schema)
	copy(value[5:], datum)
	return key, value
}
