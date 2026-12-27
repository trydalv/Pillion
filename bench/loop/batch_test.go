package main

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func TestBatch(t *testing.T) {
	var pending []func(error)
	send := func(_ context.Context, k, v []byte, cb func(error)) {
		if !bytes.Equal(k, []byte{0, 0, 0, byte(len(pending))}) || !bytes.Equal(v, []byte{0, 0, 0, 1, 2, 42}) {
			t.Fatal(k, v)
		}
		pending = append(pending, cb)
	}
	got := publishBatch(context.Background(), send, 1024, 258, [][]byte{{42}, {42}, {42}})
	failed := errors.New("broker failure")
	pending[2](nil)
	pending[0](failed)
	select {
	case <-got:
		t.Fatal("premature result")
	default:
	}
	pending[1](nil)
	if <-got != failed {
		t.Fatal("failure lost")
	}
}

func TestImmediateCallbacks(t *testing.T) {
	send := func(_ context.Context, k, v []byte, cb func(error)) { cb(nil) }
	if err := <-publishBatch(context.Background(), send, 0, 1, [][]byte{{1}, {2}}); err != nil {
		t.Fatal(err)
	}
}
