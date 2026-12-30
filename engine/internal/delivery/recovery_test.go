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
