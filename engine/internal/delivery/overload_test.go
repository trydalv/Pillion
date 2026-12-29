package delivery

import (
	"testing"
	"time"

	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
)

func TestStalledWindow(t *testing.T) {
	w := window(100)
	items := make([]Item, MaxPoll)
	for i := range items {
		items[i] = Item{Partition: 0, Offset: int64(i), Size: 1024}
	}
	p, err := New(items, w, false)
	if err != nil {
		t.Fatal(err)
	}
	first, err := p.Next(time.Time{}, 100)
	if err != nil || len(first) != 100 {
		t.Fatal("initial dispatch", err)
	}
	// A stalled handler must never enqueue a second copy of the tail.
	allocations := testing.AllocsPerRun(10000, func() {
		batch, err := p.Next(time.Time{}, 64)
		if err != nil || len(batch) != 0 || p.Pending() != 100 || len(p.entries) != MaxPoll {
			t.Fatal("growth")
		}
	})
	if allocations != 0 {
		t.Fatalf("stalled dispatch allocated %v times", allocations)
	}
	if err := w.Set(0, 0); err != nil {
		t.Fatal(err)
	}
	w.Invalidate()
	// New assignment reuses the same window with a fresh page.
	w.Set(1, session.MaxEvent)
	next, err := New(items, w, true)
	if err != nil {
		t.Fatal(err)
	}
	sent, err := next.Next(time.Time{}, 64)
	if err != nil || len(sent) != 1 {
		t.Fatal("reassignment")
	}
	for _, old := range first {
		next.Resolve(old.Token, Success, time.Time{})
	}
	if next.Pending() != 1 || next.Done() {
		t.Fatal("retired token escaped ownership")
	}
	next.Commit(func([]int) error { t.Fatal("premature commit"); return nil })
}

func TestRetryBudget(t *testing.T) {
	p, _ := New([]Item{{0, 1, 22}, {0, 2, 22}}, window(2), true)
	now := time.Now()
	for i := 1; i <= 3; i++ {
		batch, err := p.Next(now, 2)
		if err != nil || len(batch) != 1 || batch[0].Index != 0 {
			t.Fatal("ordered head overtaken")
		}
		err = p.Resolve(batch[0].Token, Retry, now)
		if (err == ErrBlocked) != (i == 3) {
			t.Fatal("retry budget", i, err)
		}
		now = now.Add(time.Second)
	}
	p.Commit(func([]int) error { t.Fatal("unresolved head committed"); return nil })
}
