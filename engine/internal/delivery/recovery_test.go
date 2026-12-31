package delivery

import (
	"testing"
	"time"
)

func TestBlockedPartition(t *testing.T) {
	w := window(2)
	p, _ := New([]Item{{0, 0, 1}, {0, 1, 1}, {1, 4, 1}, {1, 7, 1}}, w, true)
	sent, _ := p.Next(time.Time{}, 2)
	p.Block(sent[0].Token)
	if p.Stalled() {
		t.Fatal("unrelated partition abandoned")
	}
	p.Resolve(sent[0].Token, Success, time.Time{})
	p.Resolve(sent[1].Token, Success, time.Time{})
	more, _ := p.Next(time.Time{}, 2)
	if len(more) != 1 || more[0].Index != 3 {
		t.Fatal("wrong partition")
	}
	p.Resolve(more[0].Token, Success, time.Time{})
	if !p.Stalled() || p.Done() {
		t.Fatal("poison must block")
	}
	commits := 0
	p.Commit(func(idx []int) error {
		commits++
		if len(idx) != 1 || idx[0] != 3 {
			t.Fatal(idx)
		}
		return nil
	})
	if commits != 1 {
		t.Fatal("healthy partition did not commit")
	}
}
func TestBreaker(t *testing.T) {
	var b Breaker
	now := time.Now()
	for i := 0; i < 20; i++ {
		if b.Fail(Position{1, 1}, now) {
			t.Fatal("one poison record")
		}
	}
	for i := int64(0); i < 5; i++ {
		if b.Fail(Position{2, i}, now.Add(11*time.Second)) != (i == 4) {
			t.Fatal("failure threshold")
		}
	}
	if !b.Open(now.Add(40*time.Second)) || b.Open(now.Add(41*time.Second)) {
		t.Fatal("cooldown")
	}
	if b.Fail(Position{2, 1}, now.Add(41*time.Second)) {
		t.Fatal("never recovered")
	}
}

func TestReturn(t *testing.T) {
	w := window(2)
	p, err := New([]Item{{Partition: 0, Offset: 0, Size: 1}, {Partition: 0, Offset: 1, Size: 1}}, w, false)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	batch, err := p.Next(now, 64)
	if err != nil || len(batch) != 2 {
		t.Fatal(batch, err)
	}
	if p.Return(batch[1].Token) {
		t.Fatal("returned an event outside a drain")
	}
	w.Drain()
	if err := p.Resolve(batch[0].Token, Success, now); err != nil {
		t.Fatal(err)
	}
	if !p.Return(batch[1].Token) || !p.Return("stale") {
		t.Fatal("return refused during a drain")
	}
	if !w.Drained() || p.Done() || p.Pending() != 0 || p.entries[1].tries != 0 {
		t.Fatal("returned event must stay unfinished without using a try")
	}
	var committed []int
	if err := p.Commit(func(i []int) error { committed = i; return nil }); err != nil || len(committed) != 1 || committed[0] != 0 {
		t.Fatal(committed, err)
	}
}
