package delivery

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// Isolate page composition from broker timing. Resolve a complete frame
// before asking for more, as in the successful SDK batch response path.
func TestPartitionMix(t *testing.T) {
	for _, tc := range []struct {
		name       string
		ordered    bool
		partitions int
		grouped    bool
		wantFrames int
	}{
		{"unordered single partition", false, 1, false, 8},
		{"ordered single partition", true, 1, false, 500},
		{"ordered balanced partitions", true, 12, false, 42},
		// Same mix in contiguous runs inside one page. Shuffling a page
		// cannot help when the missing partitions are in later polls.
		{"ordered grouped partitions", true, 12, true, 42},
	} {
		t.Run(tc.name, func(t *testing.T) {
			items := make([]Item, 500)
			for i := range items {
				partition := i % tc.partitions
				if tc.grouped {
					partition = i * tc.partitions / len(items)
				}
				items[i] = Item{Partition: int32(partition), Offset: int64(i), Size: 10}
			}
			p, err := New(items, window(64), tc.ordered)
			if err != nil {
				t.Fatal(err)
			}
			frames := 0
			for !p.Done() {
				batch, err := p.Next(time.Time{}, 64)
				if err != nil || len(batch) == 0 {
					t.Fatalf("dispatch stalled after %d frames: %v", frames, err)
				}
				frames++
				for _, d := range batch {
					if err := p.Resolve(d.Token, Success, time.Time{}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if frames != tc.wantFrames {
				t.Fatalf("got %d frames, want %d", frames, tc.wantFrames)
			}
		})
	}
}

func keyed(t *testing.T, w uint32, records ...string) *Page {
	t.Helper()
	var items []Item
	var keys [][]byte
	for i, r := range records {
		items = append(items, Item{Partition: int32(r[0] - '0'), Offset: int64(i), Size: 10})
		switch key := r[1:]; key {
		case "-":
			keys = append(keys, nil)
		default:
			keys = append(keys, []byte(key))
		}
	}
	p, err := NewKeyed(items, keys, window(w))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestKeyLanes(t *testing.T) {
	// A partition number followed by a key. A dash means no key, which differs
	// from an empty key. The same key in another partition is independent.
	p := keyed(t, 64, "0a", "0a", "0b", "0-", "0", "0-", "1a", "0b")
	next := func(want ...int) []Dispatch {
		t.Helper()
		batch, err := p.Next(time.Time{}, 64)
		if err != nil || len(batch) != len(want) {
			t.Fatal(batch, want, err)
		}
		for i, d := range batch {
			if d.Index != want[i] {
				t.Fatal(batch, want)
			}
		}
		return batch
	}
	first := next(0, 2, 3, 4, 6)
	next()
	p.Resolve(first[1].Token, Success, time.Time{})
	next(7)
	// A retry keeps its place. The next event of the key waits for it.
	p.Resolve(first[0].Token, Retry, time.Now().Add(time.Hour))
	next()
	if _, err := NewKeyed([]Item{{Size: 1}}, nil, window(1)); err == nil {
		t.Fatal("missing keys accepted")
	}
}

func TestBlockedKey(t *testing.T) {
	p := keyed(t, 64, "0b", "0a", "0a", "0b", "0c", "1a", "1a")
	now, later := time.Now(), time.Now().Add(time.Hour)
	next := func(want ...int) []Dispatch {
		t.Helper()
		batch, err := p.Next(later, 64)
		if err != nil || len(batch) != len(want) {
			t.Fatal(batch, want, err)
		}
		for i, d := range batch {
			if d.Index != want[i] {
				t.Fatal(batch, want)
			}
		}
		return batch
	}
	first := next(0, 1, 4, 5)
	p.Block(first[1].Token)
	// The partition cannot commit anything behind the failure, so nothing more
	// starts there, not even a retry. The other partition continues.
	p.Resolve(first[2].Token, Retry, now)
	p.Resolve(first[3].Token, Success, now)
	other := next(6)
	p.Resolve(other[0].Token, Success, now)
	// A record before the failure still counts, also while it waits for a retry.
	p.Resolve(first[0].Token, Retry, now)
	if p.Stalled() {
		t.Fatal("abandoned an earlier record")
	}
	before := next(0)
	p.Resolve(before[0].Token, Success, now)
	next()
	if !p.Stalled() || p.Done() {
		t.Fatal("blocked key must stop the page")
	}
	p.Commit(func(i []int) error {
		slices.Sort(i)
		if !slices.Equal(i, []int{0, 6}) {
			t.Fatal("wrong commit", i)
		}
		return nil
	})
}

// A second failure earlier in the partition moves the limit back.
func TestTwoBlockedKeys(t *testing.T) {
	p := keyed(t, 64, "0a", "0b", "0c", "0a")
	batch, _ := p.Next(time.Time{}, 64)
	p.Block(batch[2].Token)
	p.Block(batch[1].Token)
	p.Resolve(batch[0].Token, Success, time.Time{})
	if more, _ := p.Next(time.Time{}, 64); len(more) != 0 || !p.Stalled() {
		t.Fatal("started behind a failure", more)
	}
}

// Handlers behind a failure may still run. The stream has to wait for them, or
// another pod could start the same key at the same time.
func TestRunningBehindFailure(t *testing.T) {
	p := keyed(t, 64, "0a", "0b")
	batch, _ := p.Next(time.Time{}, 64)
	p.Block(batch[0].Token)
	if p.Stalled() {
		t.Fatal("stopped while a later key still runs")
	}
	p.Resolve(batch[1].Token, Success, time.Time{})
	if !p.Stalled() {
		t.Fatal("did not stop")
	}
}
func TestStalledKeys(t *testing.T) {
	records := make([]string, MaxPoll)
	for i := range records {
		records[i] = fmt.Sprint(0, i/2) // every key twice
	}
	p := keyed(t, MaxPoll, records...)
	first, err := p.Next(time.Time{}, MaxPoll)
	if err != nil || len(first) != MaxPoll/2 {
		t.Fatal(len(first), err)
	}
	if n := testing.AllocsPerRun(1000, func() {
		if batch, err := p.Next(time.Time{}, 64); err != nil || len(batch) != 0 {
			t.Fatal("second record of a busy key", err)
		}
	}); n != 0 {
		t.Fatalf("stalled dispatch allocated %v times", n)
	}
}
