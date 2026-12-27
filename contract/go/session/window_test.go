package session

import (
	"math/rand/v2"
	"testing"
)

func TestCreditAndDrain(t *testing.T) {
	w := New([16]byte{1})
	if _, err := w.Issue(1); err != ErrPaused {
		t.Fatal(err)
	}
	if w.Set(MaxRecords+1, 20) != ErrLimit || w.Set(1, MaxBytes+1) != ErrLimit {
		t.Fatal("ceiling")
	}
	if err := w.Set(2, 10); err != nil {
		t.Fatal(err)
	}
	a, err := w.Issue(7)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = w.Issue(4); err != ErrPaused {
		t.Fatal(err)
	}
	b, err := w.Issue(3)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Set(1, 5); err != nil {
		t.Fatal(err)
	}
	if !w.Release(b) || w.Release(b) {
		t.Fatal("duplicate")
	}
	if _, err = w.Issue(1); err != ErrPaused {
		t.Fatal("shrink overcommitted")
	}
	if !w.Release(a) {
		t.Fatal("lost outstanding")
	}
	if _, err = w.Issue(6); err != ErrLimit {
		t.Fatal("cannot ever fit")
	}
	c, err := w.Issue(5)
	if err != nil || a == c {
		t.Fatal(err)
	}
	w.Drain()
	if w.Drained() || w.Set(1, 2) != ErrDraining {
		t.Fatal("early drain")
	}
	if _, err = w.Issue(1); err != ErrDraining {
		t.Fatal(err)
	}
	if !w.Release(c) || !w.Drained() {
		t.Fatal("stuck")
	}
}

func TestInvalidationAndReconnect(t *testing.T) {
	old := New([16]byte{1})
	old.Set(1, MaxBytes)
	a, _ := old.Issue(8)
	old.Invalidate()
	b, _ := old.Issue(8)
	fresh := New([16]byte{2})
	fresh.Set(1, 8)
	c, _ := fresh.Issue(8)
	if a == b || a == c || old.Release(a) || fresh.Release(b) || fresh.Release(a) {
		t.Fatal("stale token accepted")
	}
	if !fresh.Release(c) || !old.Release(b) {
		t.Fatal("lost valid token")
	}
}

func TestRandomCapacityChanges(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	w := New([16]byte{1})
	var tokens []string
	for i := 0; i < 10000; i++ {
		switch r.IntN(5) {
		case 0:
			w.Set(uint32(r.IntN(9)), uint64(r.IntN(100)))
		case 1:
			if len(tokens) > 0 {
				w.Release(tokens[r.IntN(len(tokens))])
			}
		case 2:
			if r.IntN(10) == 0 {
				w.Invalidate()
			}
		default:
			token, err := w.Issue(uint64(1 + r.IntN(30)))
			if err == nil {
				tokens = append(tokens, token)
				if len(w.pending) > int(w.records) || w.used > w.bytes {
					t.Fatal("overcommit")
				}
			}
		}
		var sum uint64
		for _, n := range w.pending {
			sum += n
		}
		if sum != w.used {
			t.Fatal("credit leak")
		}
	}
}
