package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
)

func run(partition int32, first, count, size int) []*kgo.Record {
	var out []*kgo.Record
	for i := range count {
		out = append(out, &kgo.Record{Partition: partition, Offset: int64(first + i), Value: make([]byte, size)})
	}
	return out
}

func positions(records []*kgo.Record) []string {
	var out []string
	for _, r := range records {
		out = append(out, fmt.Sprintf("%d:%d", r.Partition, r.Offset))
	}
	return out
}

func TestLookahead(t *testing.T) {
	a := newLookahead()
	if !a.add(run(3, 10, 4, 100)) || !a.add(run(1, 0, 1, 100)) || !a.add(run(2, 7, 2, 100)) {
		t.Fatal("ascending records refused")
	}
	if got, want := positions(a.take(5)), []string{"3:10", "1:0", "2:7", "3:11", "2:8"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// A partition keeps its place in offset order after a refill.
	if !a.add(run(1, 1, 1, 100)) || !a.add(run(3, 14, 1, 100)) {
		t.Fatal("refill refused")
	}
	a.drop([]int32{1, 9})
	if got, want := positions(a.take(10)), []string{"3:12", "3:13", "3:14"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if a.bytes != 0 || len(a.waiting) != 0 || len(a.turns) != 0 || a.take(1) != nil {
		t.Fatalf("not empty: %+v", a)
	}
	// After a drop, the partition can start again at the committed offset.
	if !a.add(run(1, 0, 2, 100)) {
		t.Fatal("restart refused")
	}
	if a.add(run(1, 1, 1, 100)) {
		t.Fatal("accepted an offset twice")
	}
}

// Between pages, the client can drop records while the subscription decides
// whether to wait for new ones. The race detector checks that they share nothing.
func TestLookaheadDropBetweenPages(t *testing.T) {
	a := newLookahead()
	if !a.add(run(1, 0, 2, 100)) || !a.add(run(2, 0, 2, 100)) {
		t.Fatal("ascending records refused")
	}
	a.take(2)
	var wg sync.WaitGroup
	wg.Go(func() { a.drop([]int32{1, 2}) })
	if !a.more() {
		t.Fatal("forgot the records left behind")
	}
	wg.Wait()
	if len(a.take(2)) != 0 || a.more() {
		t.Fatal("kept dropped records")
	}
}

type handed struct {
	member    string
	partition int32
	offset    int64
}

// Two sidecars share an ordered backlog. The second joins while the first has
// events waiting, takes over partitions and leaves again. Every event must be
// delivered once and in partition order, so waiting events may not survive the
// loss of their partition.
func TestOrderedHandover(t *testing.T) {
	testHandover(t, "leaders-handover", 1, "partition", "partition")
}

// The same with order per key, where each partition holds three keys.
func TestKeyedHandover(t *testing.T) { testHandover(t, "leaders-keyed-handover", 3, "key", "key") }

// A rollout from strict order to order per key has pods with both settings.
func TestMixedHandover(t *testing.T) {
	testHandover(t, "leaders-mixed-handover", 3, "partition", "key")
}

func testHandover(t *testing.T, topic string, keys int, first, second string) {
	const partitions, each = 16, 1200
	if os.Getenv("LEADER_SIMULATOR") == "" {
		t.Skip("requires engine/simulator")
	}
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, one := leaderServerWith(t, ctx, topic, first)
	_, two := leaderServerWith(t, ctx, topic, second)
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(t, err)
	defer c.Close()
	for i := range partitions * each {
		r, reason := s.encode(topic, &pb.Event{Id: fmt.Sprint(i), Writer: "transfer/2", Payload: []byte{1}})
		if reason != "" {
			t.Fatal(reason)
		}
		r.Partition = int32(i / each)
		r.Key = []byte{byte(i % each % keys)}
		c.Produce(ctx, r, nil)
	}
	check(t, c.Flush(ctx))

	var mu sync.Mutex
	var log []handed
	lane := func(h handed) [2]int64 { return [2]int64{int64(h.partition), h.offset % int64(keys)} }
	busy := map[[2]int64]handed{} // delivered and not yet answered, by partition and key
	total := func() int { mu.Lock(); defer mu.Unlock(); return len(log) }
	// Receive until stop reports true, then drain. A test helper that fails must
	// run on the test's goroutine, so return errors instead.
	member := func(name, ordering string, cl pb.EventServiceClient, stop func(own int) bool) error {
		pause := 5 * time.Millisecond // the backlog must outlive two rebalances
		if ordering == "key" {
			pause *= time.Duration(keys)
		}
		sub, err := cl.Subscribe(ctx)
		if err != nil {
			return err
		}
		send := func(m *pb.SubscribeRequest) error { return sub.Send(m) }
		if err := send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Open{Open: &pb.Subscription{Binding: open("ledger"),
			Capacity: &pb.Window{Records: 64, BytesLimit: 16 << 20}}}}); err != nil {
			return err
		}
		own, draining := 0, false
		// Without deliveries, Recv would not notice that the test is over.
		quit := make(chan struct{})
		defer close(quit)
		var sending sync.Mutex
		finish := func() error {
			sending.Lock()
			defer sending.Unlock()
			if draining {
				return nil
			}
			draining = true
			return send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Drain{Drain: &pb.Drain{}}})
		}
		go func() {
			for {
				select {
				case <-quit:
					return
				case <-time.After(20 * time.Millisecond):
					if total() >= partitions*each {
						finish()
						return
					}
				}
			}
		}()
		for {
			m, err := sub.Recv()
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			if m.GetDrained() != nil {
				return nil
			}
			results := &pb.Results{}
			var held [][2]int64
			var overlap error
			mu.Lock()
			for _, d := range m.GetBatch().GetRecords() {
				var id int
				fmt.Sscan(d.Event.Id, &id)
				h := handed{name, int32(id / each), int64(id % each)}
				if other, ok := busy[lane(h)]; ok {
					overlap = fmt.Errorf("%v delivered while %v is unfinished", h, other)
				}
				busy[lane(h)] = h
				held = append(held, lane(h))
				log = append(log, h)
				own++
				results.Records = append(results.Records, &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS})
			}
			mu.Unlock()
			if overlap != nil {
				return overlap
			}
			if len(results.Records) == 0 {
				continue
			}
			time.Sleep(pause)
			mu.Lock()
			for _, l := range held {
				delete(busy, l)
			}
			mu.Unlock()
			sending.Lock()
			err = send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}})
			sending.Unlock()
			if err != nil {
				return err
			}
			if stop(own) {
				if err := finish(); err != nil {
					return err
				}
			}
		}
	}
	done := make(chan error, 2)
	go func() { done <- member("one", first, one, func(int) bool { return false }) }()
	for total() < 1000 {
		if ctx.Err() != nil {
			t.Fatal("no deliveries")
		}
		time.Sleep(time.Millisecond)
	}
	go func() { done <- member("two", second, two, func(own int) bool { return own >= 2000 }) }()
	check(t, <-done)
	check(t, <-done)

	next := map[[2]int64]int64{} // by partition and key
	owner := map[int32]string{}
	counts, moves, returned := map[string]int{}, 0, 0
	for _, h := range log {
		l := lane(h)
		if want := l[1] + next[l]*int64(keys); h.offset != want {
			t.Fatalf("%s received partition %d offset %d, expected %d", h.member, h.partition, h.offset, want)
		}
		next[l]++
		counts[h.member]++
		if before := owner[h.partition]; before != "" && before != h.member {
			moves++
			if h.member == "one" {
				returned++
			}
		}
		owner[h.partition] = h.member
	}
	if len(next) != partitions*keys {
		t.Fatalf("%d lanes delivered", len(next))
	}
	for l, n := range next {
		if n != int64(each/keys) {
			t.Fatalf("partition and key %v ended after %d", l, n)
		}
	}
	if moves == returned || returned == 0 {
		t.Fatalf("partitions must move both ways: %d moves, %d returned", moves, returned)
	}
	t.Logf("HANDOVER_OK ordering=%s,%s records=%d one=%d two=%d moves=%d returned=%d", first, second, len(log), counts["one"], counts["two"], moves, returned)
}
