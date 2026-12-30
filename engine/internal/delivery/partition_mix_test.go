package delivery

import (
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
