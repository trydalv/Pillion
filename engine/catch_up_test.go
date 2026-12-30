//go:build pollbench

package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	catchBacklog = 65536
	catchLive    = 98304
	catchBurst   = 64
	catchRate    = 5000
)

// Each invocation uses a fresh loopback broker and a topic per target.
func TestOrderedCatchUp(t *testing.T) {
	cfg := simulatorConfig(t)
	order := []int{2048, 8, 2}
	if os.Getenv("POLL_MIX_REVERSE") == "1" {
		slices.Reverse(order)
	}
	for _, kib := range order {
		t.Run(strconv.Itoa(kib), func(t *testing.T) {
			measureCatchUp(t, cfg, kib)
		})
	}
}

type catchPoint struct {
	at   time.Time
	ends [12]int64
}

func liveDue(first time.Time, i int) time.Time {
	return first.Add(time.Duration(i/catchBurst*catchBurst) * time.Second / catchRate)
}

func measureCatchUp(t *testing.T, cfg Config, kib int) {
	t.Setenv("PARTITION_FETCH_KIB", strconv.Itoa(kib))
	topic := fmt.Sprintf("catch-%d", kib)
	group := topic + "-ledger"
	cfg.Subscriptions = map[string]Subscription{"ledger": {Topic: topic, Group: group, Ordering: "partition", MissingOffset: "earliest"}}
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	s, err := start(cfg, ctx.Done())
	check(t, err)
	defer s.producer.Close()

	// Precompute positions from the first key cycle so a delivery may race
	// its producer acknowledgement. Check every prediction on publication.
	positions := make([]mixLocation, catchBacklog+catchLive)
	var ends, initial [12]int64
	for i := range positions {
		if i == catchBacklog {
			initial = ends
		}
		if i%catchBurst == 0 && i < catchBacklog {
			batch, err := mixBatch(s, topic, i, catchBurst, false)
			check(t, err)
			check(t, s.producer.ProduceSync(ctx, batch...).FirstErr())
			for j, r := range batch {
				positions[i+j] = mixLocation{r.Partition, r.Offset}
			}
		}
		p := positions[i%256].partition
		want := mixLocation{p, ends[p]}
		if i < catchBacklog && positions[i] != want {
			t.Fatal("unexpected backlog position")
		}
		positions[i] = want
		ends[p]++
	}

	// Observe successful Kafka commits, never delivery or poll positions.
	commit := s.commit
	var mu sync.Mutex
	points := []catchPoint{{}}
	s.commit = func(c *kgo.Client, ctx context.Context, records ...*kgo.Record) error {
		if err := commit(c, ctx, records...); err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		p := catchPoint{time.Now(), points[len(points)-1].ends}
		for _, r := range records {
			if r.Offset+1 <= p.ends[r.Partition] {
				return fmt.Errorf("non-advancing commit on partition %d", r.Partition)
			}
			p.ends[r.Partition] = r.Offset + 1
		}
		points = append(points, p)
		return nil
	}

	var first time.Time
	published := make([]catchPoint, catchLive/catchBurst)
	latency := make([]time.Duration, catchLive)
	ready := make(chan time.Time, 1)
	done := make(chan struct{})
	var publishErr error
	go func() {
		defer close(done)
		publishErr = publishLive(ctx, s, topic, ready, positions[catchBacklog:], initial, published)
		if publishErr != nil {
			cancel()
		}
	}()
	defer func() {
		cancel()
		<-done
		if publishErr != nil {
			t.Errorf("live producer: %v", publishErr)
		}
	}()
	frames, elapsed := receiveMix(t, ctx, s, positions, ends, func(id int, at time.Time) {
		if first.IsZero() {
			first = at
			ready <- first
		}
		if id >= catchBacklog {
			i := id - catchBacklog
			latency[i] = at.Sub(liveDue(first, i))
		}
	})
	checkMixOffsets(t, ctx, s, topic, group, ends)
	mu.Lock()
	trace := slices.Clone(points)
	mu.Unlock()
	if trace[len(trace)-1].ends != ends {
		t.Fatal("incomplete commit trace")
	}
	// The publisher may still be recording the final successful callback.
	<-done
	if publishErr != nil {
		return
	}
	slices.Sort(latency)
	metrics := mixCounters(t, s, "ledger")
	if metrics["largest_sum"] != frames || metrics["polled_records"] != len(positions) {
		t.Fatal("delivery and poll counts disagree")
	}
	cleared, caught, lag, worst := recoveryTimes(first, initial, published, trace)
	t.Logf("CATCH kib=%d backlog_ms=%d caught_ms=%d end_lag=%d worst_end_partition=%d input_ms=%d elapsed_ms=%d live_p99_ms=%d frames=%d fetches=%d commits=%d",
		kib, cleared, caught, lag, worst, published[len(published)-1].at.Sub(first).Milliseconds(), elapsed.Milliseconds(),
		latency[(len(latency)*99+99)/100-1].Milliseconds(), frames, metrics["fetch_requests"], len(trace)-1)
}

func publishLive(ctx context.Context, s *server, topic string, ready <-chan time.Time, positions []mixLocation, ends [12]int64, published []catchPoint) error {
	var first time.Time
	select {
	case first = <-ready:
	case <-ctx.Done():
		return ctx.Err()
	}
	for i := range published {
		start := i * catchBurst
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(liveDue(first, start))):
		}
		batch, err := mixBatch(s, topic, catchBacklog+start, catchBurst, false)
		if err != nil {
			return err
		}
		if err := s.producer.ProduceSync(ctx, batch...).FirstErr(); err != nil {
			return err
		}
		for j, r := range batch {
			if positions[start+j] != (mixLocation{r.Partition, r.Offset}) {
				return fmt.Errorf("unexpected live record position")
			}
			ends[r.Partition]++
		}
		published[i] = catchPoint{time.Now(), ends}
	}
	return nil
}

// Report the start of the last uninterrupted stretch within 100 ms of
// input (500 records), sampled at burst acknowledgements for at least 1 s.
// -1 means no such stretch before publication ended.
func recoveryTimes(first time.Time, initial [12]int64, published, commits []catchPoint) (cleared, caught int64, lag, worst int64) {
	cleared, caught = -1, -1
	for _, p := range commits {
		ok := true
		for part, end := range initial {
			ok = ok && p.ends[part] >= end
		}
		if ok {
			cleared = p.at.Sub(first).Milliseconds()
			break
		}
	}
	var since time.Time
	for _, p := range published {
		for len(commits) > 1 && !commits[1].at.After(p.at) {
			commits = commits[1:]
		}
		lag, worst = 0, 0
		for part, end := range p.ends {
			gap := end - commits[0].ends[part]
			lag += gap
			worst = max(worst, gap)
		}
		if lag > catchRate/10 {
			since = time.Time{}
		} else if since.IsZero() {
			since = p.at
		}
	}
	if !since.IsZero() && published[len(published)-1].at.Sub(since) >= time.Second {
		caught = since.Sub(first).Milliseconds()
	}
	return
}
