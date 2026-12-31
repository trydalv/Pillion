package delivery

import (
	"errors"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"maps"
	"math/rand/v2"
	"testing"
	"time"
)

func window(n uint32) *session.Window {
	w := session.New([16]byte{})
	w.Set(n, session.MaxBytes)
	return w
}
func TestPollTail(t *testing.T) {
	items := make([]Item, 500)
	for i := range items {
		items[i] = Item{0, int64(i), 10}
	}
	p, err := New(items, window(100), false)
	if err != nil {
		t.Fatal(err)
	}
	for step := 1; step <= 5; step++ {
		batch, err := p.Next(time.Time{}, 500)
		if err != nil || len(batch) != 100 {
			t.Fatal(err, len(batch))
		}
		if more, _ := p.Next(time.Time{}, 500); len(more) != 0 {
			t.Fatal("credit exceeded")
		}
		for _, x := range batch {
			p.Resolve(x.Token, Success, time.Time{})
		}
		next := 0
		p.Commit(func(i []int) error { next = i[0] + 1; return nil })
		if next != 100*step {
			t.Fatal("lost tail", next)
		}
	}
	if !p.Done() {
		t.Fatal("unfinished")
	}
	if _, err := New(append(items, Item{}), window(1), false); err == nil {
		t.Fatal("count")
	}
	for i := range items {
		items[i].Size = session.MaxEvent
	}
	// Accept records that are already in memory, but never put more than the
	// byte window in flight. Refusing the page would replay it forever.
	p, err = New(items, window(500), false)
	if err != nil {
		t.Fatal(err)
	}
	sent := 0
	for {
		batch, err := p.Next(time.Time{}, 500)
		if err != nil {
			t.Fatal(err)
		}
		if len(batch) == 0 {
			break
		}
		sent += len(batch)
	}
	if sent != session.MaxBytes/session.MaxEvent {
		t.Fatal("byte window", sent)
	}
	items[0].Size++
	if _, err := New(items, window(1), false); err == nil {
		t.Fatal("event bytes")
	}
}

// Random keys, finishing orders, retries, returned records and failures. Records
// that wait for each other never overlap, and a commit never passes a gap.
func TestRandomPrefix(t *testing.T) {
	r := rand.New(rand.NewPCG(32, 71))
	stopped := 0
	for trial := 0; trial < 300; trial++ {
		items := make([]Item, 100)
		for i := range items {
			items[i] = Item{r.Int32N(5), int64(i * 3), uint64(1 + r.IntN(200))}
		}
		keys := make([][]byte, len(items))
		for i := range keys {
			keys[i] = [][]byte{nil, {}, []byte("a"), []byte("b")}[r.IntN(4)]
		}
		mode := trial % 3 // none, partition, key
		// The later of two such records waits for the earlier one.
		waits := func(a, b int) bool {
			return mode > 0 && items[a].Partition == items[b].Partition &&
				(mode == 1 || (keys[a] == nil) == (keys[b] == nil) && string(keys[a]) == string(keys[b]))
		}
		p, err := New(items, window(15), mode == 1)
		if mode == 2 {
			p, err = NewKeyed(items, keys, window(15))
		}
		if err != nil {
			t.Fatal(err)
		}
		done := make([]bool, len(items))
		var active []Dispatch
		last := map[int32]int64{}
		failed := map[int32]int{} // the first failure in a partition
		var now time.Time
		for !p.Done() && !p.Stalled() {
			now = now.Add(time.Hour) // every retry is due
			batch, err := p.Next(now, 64)
			if err != nil {
				t.Fatal(err)
			}
			for _, x := range batch {
				if first, ok := failed[items[x.Index].Partition]; ok && x.Index >= first {
					t.Fatal("sent behind a failure")
				}
				for k := range x.Index {
					if waits(k, x.Index) && !done[k] {
						t.Fatal("reordered")
					}
				}
			}
			active = append(active, batch...)
			if len(active) == 0 || len(active) > 15 {
				t.Fatal("progress or capacity")
			}
			j := r.IntN(len(active))
			x := active[j]
			active = append(active[:j], active[j+1:]...)
			outcome := Success
			switch n := r.IntN(100); {
			case n < 20:
				outcome = Retry
			case n < 25:
				outcome = Unstarted
			case n < 26 && mode > 0:
				outcome = Reject
			}
			switch err := p.Resolve(x.Token, outcome, now); {
			case err == nil:
				done[x.Index] = outcome == Success
			case mode > 0:
				p.Block(x.Token)
				part := items[x.Index].Partition
				if first, ok := failed[part]; !ok || x.Index < first {
					failed[part] = x.Index
				}
			default: // out of tries, which would end the stream without order
				done[x.Index] = true
				p.Resolve(x.Token, Success, now)
			}
			p.Resolve(x.Token, Reject, now) // a spent token changes nothing
			p.Commit(func(indices []int) error {
				for _, i := range indices {
					item := items[i]
					if item.Offset+1 <= last[item.Partition] {
						t.Fatal("regression")
					}
					for j := 0; j <= i; j++ {
						if items[j].Partition == item.Partition && !done[j] {
							t.Fatal("skipped")
						}
					}
					last[item.Partition] = item.Offset + 1
				}
				return nil
			})
		}
		if p.Stalled() {
			stopped++
		}
		if len(active) > 0 || p.Stalled() != (len(failed) > 0) {
			t.Fatal("ended early", active, failed)
		}
		// Everything up to the first gap is committed, and only failures leave gaps.
		want := map[int32]int64{}
		gap := map[int32]bool{}
		for i, item := range items {
			if !done[i] {
				if first, ok := failed[item.Partition]; !ok || i < first {
					t.Fatal("abandoned", i)
				}
				gap[item.Partition] = true
			}
			if !gap[item.Partition] {
				want[item.Partition] = item.Offset + 1
			}
		}
		if !maps.Equal(last, want) {
			t.Fatal("wrong commits", last, want)
		}
	}
	if stopped < 50 {
		t.Fatal("too few failures", stopped)
	}
}
func TestRetryAndFailure(t *testing.T) {
	now := time.Now()
	p, _ := New([]Item{{0, 5, 1}, {0, 9, 1}}, window(2), true)
	a, _ := p.Next(now, 2)
	p.Resolve(a[0].Token, Retry, now)
	if b, _ := p.Next(now, 2); len(b) != 0 {
		t.Fatal("bypass")
	}
	b, _ := p.Next(now.Add(time.Second), 2)
	if len(b) != 1 || b[0].Index != 0 || a[0].Token == b[0].Token {
		t.Fatal("retry")
	}
	p.Resolve(a[0].Token, Success, now)
	if p.Pending() != 1 {
		t.Fatal("stale")
	}
	p.Resolve(b[0].Token, Success, now)
	failure := errors.New("coordinator unavailable")
	if p.Commit(func([]int) error { return failure }) != failure || len(p.committed) != 0 {
		t.Fatal("unsafe advance")
	}
	c, _ := p.Next(now, 2)
	if p.Resolve(c[0].Token, Reject, now) == nil || p.Done() {
		t.Fatal("false success")
	}
}
