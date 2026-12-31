package main

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Strict order allows one unfinished event per partition or key. With a backlog, the
// client returns records from one partition until its buffer for it is empty, so
// a page would hold one partition with few or no independent events. Read a
// bounded amount ahead and build each page from every waiting partition.
//
// Only the subscription's goroutine calls add and take, and only while a poll
// blocks rebalances. The client calls drop between pages, before a partition can
// move to another member. Waiting records are neither delivered nor committed,
// so their new owner reads them again.
type lookahead struct {
	waiting map[int32][]*kgo.Record
	turns   []int32 // partitions with waiting records, next one first
	bytes   int
	left    bool // the last page left records behind
}

const (
	lookaheadBytes = 16 << 20
	// Approximate memory for a record besides its data. Without it, a limit in
	// bytes would allow a very large number of small records.
	recordOverhead = 256
)

func newLookahead() *lookahead { return &lookahead{waiting: map[int32][]*kgo.Record{}} }

func (a *lookahead) options() []kgo.Opt {
	drop := func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
		for _, partitions := range lost {
			a.drop(partitions)
		}
	}
	return []kgo.Opt{kgo.OnPartitionsRevoked(drop), kgo.OnPartitionsLost(drop)}
}

func cost(r *kgo.Record) int {
	n := recordOverhead + len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		n += len(h.Key) + len(h.Value)
	}
	return n
}

// add reports false if a partition went back to an earlier offset.
func (a *lookahead) add(records []*kgo.Record) bool {
	for _, r := range records {
		q := a.waiting[r.Partition]
		if len(q) == 0 {
			a.turns = append(a.turns, r.Partition)
		} else if r.Offset <= q[len(q)-1].Offset {
			return false
		}
		a.waiting[r.Partition] = append(q, r)
		a.bytes += cost(r)
	}
	return true
}

// more reports whether the last page left records behind. Unlike the other
// fields, drop does not touch it, so it can be read between pages. The records
// may be gone by the next poll.
func (a *lookahead) more() bool { return a.left }

// take removes up to limit records, one per partition in turn.
func (a *lookahead) take(limit int) []*kgo.Record {
	var out []*kgo.Record
	for len(out) < limit && len(a.turns) > 0 {
		part := a.turns[0]
		a.turns = a.turns[1:]
		q := a.waiting[part]
		out = append(out, q[0])
		a.bytes -= cost(q[0])
		q[0] = nil
		if len(q) == 1 {
			delete(a.waiting, part)
			continue
		}
		a.waiting[part] = q[1:]
		a.turns = append(a.turns, part)
	}
	a.left = len(a.turns) > 0
	return out
}

func (a *lookahead) drop(partitions []int32) {
	for _, part := range partitions {
		for _, r := range a.waiting[part] {
			a.bytes -= cost(r)
		}
		delete(a.waiting, part)
	}
	var turns []int32
	for _, part := range a.turns {
		if _, ok := a.waiting[part]; ok {
			turns = append(turns, part)
		}
	}
	a.turns = turns
}
