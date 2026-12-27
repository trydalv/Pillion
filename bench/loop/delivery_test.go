package main

import (
	"errors"
	"testing"
)

func TestRoundBoundary(t *testing.T) {
	for _, limit := range []uint32{64, 256} {
		for _, round := range []uint32{1, limit - 1, limit, limit + 1, 500000} {
			var delivered uint32
			b := deliveryBatch{limit: limit, round: round, send: func(k, v [][]byte) error {
				if len(k) != len(v) || len(k) > int(limit) || len(k) == 0 {
					t.Fatal("bad frame")
				}
				delivered += uint32(len(v))
				return nil
			}}
			for i := uint32(1); i <= 2*round; i++ {
				if err := b.add(i, nil, nil); err != nil {
					t.Fatal(err)
				}
				if i%round == 0 && delivered != i {
					t.Fatalf("round %d delivered %d at %d", round, delivered, i)
				}
			}
		}
	}
}

func TestSendFailure(t *testing.T) {
	failure := errors.New("closed")
	b := deliveryBatch{limit: 64, round: 1, send: func(k, v [][]byte) error { return failure }}
	if b.add(1, nil, nil) != failure {
		t.Fatal("lost send failure")
	}
}
