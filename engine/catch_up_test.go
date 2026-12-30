//go:build pollbench

package main

import (
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	catchBurst = 64
	catchRate  = 5000
)

type catchPlan struct {
	topic         string
	backlog, live int
	kib, slots    int
	waitMS        int // broker wait, 0 for the client default
	pad           int // extra payload bytes
	keys          []uint32
	limit         time.Duration
	// Record a consumer that cannot finish within limit instead of failing.
	partial bool
}

// Each invocation uses a fresh loopback broker and a topic per target.
func TestOrderedCatchUp(t *testing.T) {
	cfg := simulatorConfig(t)
	order := []int{2048, 8, 2}
	if os.Getenv("POLL_MIX_REVERSE") == "1" {
		slices.Reverse(order)
	}
	for _, kib := range order {
		t.Run(strconv.Itoa(kib), func(t *testing.T) {
			measureCatchUp(t, cfg, catchPlan{topic: fmt.Sprintf("catch-%d", kib), backlog: 65536, live: 98304,
				kib: kib, slots: 1, keys: allKeys(), limit: 55 * time.Second})
		})
	}
}

// Three brokers, the client's default broker wait and pinned leaders. Partition
// p belongs to broker p%3, so the idle profile leaves two of three brokers with
// nothing to return. Each case gets its own topic and group.
func TestBrokerCatchUp(t *testing.T) {
	cfg := simulatorConfig(t)
	profile := os.Getenv("CATCH_PROFILE")
	keys := profileKeys()
	if len(keys[profile]) == 0 {
		t.Fatalf("unknown profile %q", profile)
	}
	for _, slots := range []int{1, 3} {
		for _, kib := range []int{2048, 8, 2} {
			t.Run(fmt.Sprintf("%s/slots=%d/%dKiB", profile, slots, kib), func(t *testing.T) {
				topic := fmt.Sprintf("%s-%d-%d", profile, slots, kib)
				checkLeaders(t, cfg, topic)
				measureCatchUp(t, cfg, catchPlan{topic: topic, backlog: 16384, live: 40960,
					kib: kib, slots: slots, keys: keys[profile], limit: 30 * time.Second, partial: true})
			})
		}
	}
}

func profileKeys() map[string][]uint32 {
	keys := map[string][]uint32{"balanced": allKeys(), "idle": nil, "hot": {0}}
	placement := kgo.StickyKeyPartitioner(nil).ForTopic("")
	for _, key := range allKeys() {
		r := &kgo.Record{Key: binary.BigEndian.AppendUint32(nil, key)}
		if placement.Partition(r, 12)%3 == 0 {
			keys["idle"] = append(keys["idle"], key)
		}
	}
	return keys
}

func checkLeaders(t *testing.T, cfg Config, topic string) {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(cfg.Broker))
	check(t, err)
	defer c.Close()
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(topic)}}
	m, err := req.RequestWith(t.Context(), c)
	check(t, err)
	if len(m.Brokers) != 3 || len(m.Topics) != 1 || len(m.Topics[0].Partitions) != 12 {
		t.Fatal("expected three brokers and twelve partitions")
	}
	// Simulated nodes start at 0 and Kafka nodes at 1.
	lowest := min(m.Brokers[0].NodeID, m.Brokers[1].NodeID, m.Brokers[2].NodeID)
	for _, p := range m.Topics[0].Partitions {
		if p.Leader != lowest+p.Partition%3 {
			t.Fatalf("partition %d led by %d", p.Partition, p.Leader)
		}
	}
}

type catchPoint struct {
	at   time.Time
	ends [12]int64
}

func liveDue(first time.Time, i int) time.Time {
	return first.Add(time.Duration(i/catchBurst*catchBurst) * time.Second / catchRate)
}

func measureCatchUp(t *testing.T, cfg Config, plan catchPlan) {
	t.Setenv("PARTITION_FETCH_KIB", strconv.Itoa(plan.kib))
	t.Setenv("FETCH_SLOTS", strconv.Itoa(plan.slots))
	if plan.waitMS > 0 {
		t.Setenv("FETCH_WAIT_MS", strconv.Itoa(plan.waitMS))
	}
	topic := plan.topic
	group := topic + "-ledger"
	cfg.Subscriptions = map[string]Subscription{"ledger": {Topic: topic, Group: group, Ordering: "partition", MissingOffset: "earliest"}}
	s, err := start(cfg, t.Context().Done())
	check(t, err)
	defer s.producer.Close()

	// Precompute positions from the first key cycle so a delivery may race
	// its producer acknowledgement. Check every prediction on publication.
	positions := make([]mixLocation, plan.backlog+plan.live)
	var ends, initial [12]int64
	for i := range positions {
		if i == plan.backlog {
			initial = ends
		}
		if i%catchBurst == 0 && i < plan.backlog {
			batch, err := mixBatch(s, topic, i, catchBurst, plan.keys, plan.pad)
			check(t, err)
			check(t, s.producer.ProduceSync(t.Context(), batch...).FirstErr())
			for j, r := range batch {
				positions[i+j] = mixLocation{r.Partition, r.Offset}
			}
		}
		p := positions[i%len(plan.keys)].partition
		want := mixLocation{p, ends[p]}
		if i < plan.backlog && positions[i] != want {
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

	// Preloading is excluded from the limit.
	ctx, cancel := context.WithTimeout(t.Context(), plan.limit)
	defer cancel()
	baseRSS := resetPeakRSS()
	benchBuffered.Store(0)
	benchBufferedPeak.Store(0)
	var first time.Time
	published := make([]catchPoint, plan.live/catchBurst)
	latency := make([]time.Duration, plan.live)
	ready := make(chan time.Time, 1)
	done := make(chan struct{})
	var publishErr error
	go func() {
		defer close(done)
		publishErr = publishLive(ctx, s, plan, ready, positions[plan.backlog:], initial, published)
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
	opened := time.Now()
	frames, next, elapsed := receiveMix(t, ctx, s, positions, plan.partial, func(id int, at time.Time) {
		if first.IsZero() {
			first = at
			ready <- first
		}
		if id >= plan.backlog {
			i := id - plan.backlog
			latency[i] = at.Sub(liveDue(first, i))
		}
	})
	complete := next == ends
	if complete {
		checkMixOffsets(t, ctx, s, topic, group, ends)
	} else if !plan.partial {
		t.Fatalf("stream ended at %v, expected %v", next, ends)
	}
	mu.Lock()
	trace := slices.Clone(points)
	mu.Unlock()
	committed := trace[len(trace)-1].ends
	if complete && committed != ends {
		t.Fatal("incomplete commit trace")
	}
	var unread int64
	for part, end := range committed {
		if end > next[part] {
			t.Fatal("commit passed the delivered prefix")
		}
		unread += ends[part] - next[part]
	}
	// The publisher may still be recording the final successful callback.
	<-done
	if publishErr != nil {
		return
	}
	// An unfinished run has no p99. Undelivered records would hide the worst.
	p99 := int64(-1)
	if complete {
		slices.Sort(latency)
		p99 = latency[(len(latency)*99+99)/100-1].Milliseconds()
	}
	metrics := mixCounters(t, s, "ledger")
	if complete && (metrics["largest_sum"] != frames || metrics["polled_records"] != len(positions)) {
		t.Fatal("delivery and poll counts disagree")
	}
	cleared, caught, lag, worst := recoveryTimes(first, initial, published, trace)
	t.Logf("CATCH topic=%s kib=%d slots=%d wait_ms=%d complete=%t undelivered=%d startup_ms=%d backlog_ms=%d caught_ms=%d end_lag=%d worst_end_partition=%d input_ms=%d elapsed_ms=%d live_p99_ms=%d frames=%d fetches=%d polls=%d commits=%d buffered_peak_kib=%d rss_base_kib=%d rss_peak_kib=%d",
		topic, plan.kib, plan.slots, cmp.Or(plan.waitMS, 5000), complete, unread, first.Sub(opened).Milliseconds(), cleared, caught, lag, worst, published[len(published)-1].at.Sub(first).Milliseconds(), elapsed.Milliseconds(),
		p99, frames, metrics["fetch_requests"], metrics["polls"], len(trace)-1,
		benchBufferedPeak.Load()>>10, baseRSS, statusKiB("VmHWM:"))
}

func publishLive(ctx context.Context, s *server, plan catchPlan, ready <-chan time.Time, positions []mixLocation, ends [12]int64, published []catchPoint) error {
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
		batch, err := mixBatch(s, plan.topic, plan.backlog+start, catchBurst, plan.keys, plan.pad)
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
