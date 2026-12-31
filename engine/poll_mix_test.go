//go:build pollbench

package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/delivery"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func simulatorConfig(t *testing.T) Config {
	t.Helper()
	addr := os.Getenv("POLL_MIX_SIMULATOR")
	if addr == "" {
		t.Skip("requires engine/simulator")
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		t.Fatal("expected a disposable loopback simulator")
	}
	cfg := config(t)
	cfg.Broker = addr
	return cfg
}

func allKeys() []uint32 {
	keys := make([]uint32, 256)
	for i := range keys {
		keys[i] = uint32(i)
	}
	return keys
}

func mixBatch(s *server, topic string, first, burst int, keys []uint32, pad int) ([]*kgo.Record, error) {
	var records []*kgo.Record
	for i := first; i < first+burst; i++ {
		key := keys[i%len(keys)]
		// Match the worker's Avro v2 transfer (number, amount, EUR).
		b := binary.AppendVarint(nil, int64(i))
		b = binary.AppendVarint(b, int64(1000+i))
		b = append(b, 6, 'E', 'U', 'R')
		if pad > 0 {
			// Incompressible filler. The engine does not decode the datum.
			filler := make([]byte, pad)
			rand.Read(filler)
			b = append(b, filler...)
		}
		r, reason := s.encode(topic, &pb.Event{Id: strconv.Itoa(i), Writer: "transfer/2",
			Key: binary.BigEndian.AppendUint32(nil, key), Payload: b})
		if reason != "" {
			return nil, fmt.Errorf("encoding record %d: %s", i, reason)
		}
		records = append(records, r)
	}

	return records, nil
}

// Use real PollRecords, page scheduling and explicit commits. Resolve complete
// frames immediately to measure frame counts independently of gRPC latency.
func TestOrderedPollMix(t *testing.T) {
	cfg := simulatorConfig(t)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	s, err := start(cfg, ctx.Done())
	check(t, err)
	defer s.producer.Close()
	for _, profile := range []struct {
		topic        string
		count, burst int
		keys         []uint32
	}{
		{"mix-backlog", 65536, 64, allKeys()},
		{"mix-hot", 8192, 64, []uint32{0}},
		{"mix-large", 16384, 1024, allKeys()},
	} {
		var ends [12]int64
		locations := make([]mixLocation, profile.count)
		for first := 0; first < profile.count; first += profile.burst {
			records, err := mixBatch(s, profile.topic, first, profile.burst, profile.keys, 0)
			check(t, err)
			check(t, s.producer.ProduceSync(ctx, records...).FirstErr())
			for j, r := range records {
				ends[r.Partition]++
				locations[first+j] = mixLocation{r.Partition, r.Offset}
			}
		}
		// With one fetch slot an idle leader can hold up another leader for
		// an entire broker wait. Bound that effect in the multi-broker sweep.
		wait := 5 * time.Second
		slots := []int{1}
		if os.Getenv("POLL_MIX_BROKERS") == "3" {
			wait = 25 * time.Millisecond
			slots = append(slots, 3)
		}
		for _, n := range slots {
			for _, kib := range []int{2048, 8, 2} {
				t.Run(fmt.Sprintf("%s/slots=%d/%dKiB", profile.topic, n, kib), func(t *testing.T) {
					measureMix(t, ctx, s, profile.topic, profile.count, kib, n, wait, ends)
				})
			}
		}
		if profile.topic == "mix-backlog" && len(slots) == 1 {
			for _, kib := range []int{2048, 8, 2} {
				t.Run(fmt.Sprintf("grpc/%dKiB", kib), func(t *testing.T) {
					measureMixRPC(t, ctx, cfg, profile.topic, kib, locations, ends)
				})
			}
		}
	}
}

func measureMix(t *testing.T, ctx context.Context, s *server, topic string, count, kib, slots int, wait time.Duration, ends [12]int64) {
	group := fmt.Sprintf("%s-%d-%d", topic, kib, slots)
	t.Setenv("PARTITION_FETCH_KIB", strconv.Itoa(kib))
	ahead := newLookahead()
	c, err := s.newConsumer(group, append(ahead.options(), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NoResetOffset().AtStart()), kgo.BlockRebalanceOnPoll(),
		kgo.RebalanceTimeout(45*time.Second), kgo.MaxConcurrentFetches(slots),
		kgo.FetchMaxWait(wait), kgo.FetchMaxBytes(4<<20))...)
	check(t, err)
	defer c.CloseAllowingRebalance()
	w := session.New([16]byte{})
	check(t, w.Set(64, session.MaxBytes))
	seen := make([]bool, count)
	var next [12]int64
	var total, polls, single, distinct, peakSum, frames int
	state := &recoveryState{}
	for total < count {
		if ctx.Err() != nil {
			t.Fatalf("deadline after %d records, %d polls", total, polls)
		}
		p, err := s.fetch(ctx, c, w, "ledger", state, ahead)
		check(t, err)
		if p == nil {
			continue
		}
		polls++
		s.observePoll(group, p.records)
		var byPart [12]int
		for _, r := range p.records {
			byPart[r.Partition]++
		}
		var parts, peak int
		for _, n := range byPart {
			if n > 0 {
				parts++
				peak = max(peak, n)
			}
		}
		if parts == 1 {
			single++
		}
		distinct += parts
		peakSum += peak
		for !p.Done() {
			batch, err := p.Next(time.Now(), 64)
			check(t, err)
			if len(batch) == 0 || time.Now().After(p.deadline) {
				t.Fatal("stalled page")
			}
			frames++
			var active [12]bool
			for _, d := range batch {
				r := p.records[d.Index]
				id, err := strconv.Atoi(p.events[d.Index].Id)
				check(t, err)
				if active[r.Partition] || next[r.Partition] != r.Offset || id < 0 || id >= count || seen[id] {
					t.Fatal("duplicate, gap or order violation")
				}
				active[r.Partition], seen[id] = true, true
				next[r.Partition]++
				total++
				check(t, p.Resolve(d.Token, delivery.Success, time.Now()))
			}
		}
		check(t, p.commit(ctx, c, s, "ledger", state, false))
		c.AllowRebalance()
	}
	if next != ends || frames != peakSum {
		t.Fatalf("ends=%v want=%v frames=%d predicted=%d", next, ends, frames, peakSum)
	}
	checkMixOffsets(t, ctx, s, topic, group, ends)
	values := mixCounters(t, s, group)
	if values["polls"] != polls || values["single_polls"] != single || values["polled_records"] != total ||
		values["partition_sum"] != distinct || values["largest_sum"] != frames || values["fetch_requests"] < 1 {
		t.Fatalf("probe disagrees with page and delivery counts: %v", values)
	}
	t.Logf("MIX topic=%s kib=%d slots=%d wait_ms=%d records=%d polls=%d single=%d distinct_sum=%d frames=%d fetch_requests=%d",
		topic, kib, slots, wait.Milliseconds(), total, polls, single, distinct, frames, values["fetch_requests"])
}

type mixLocation struct {
	partition int32
	offset    int64
}

// Exercise the actual Subscribe loop, including credit, frame barriers,
// periodic commits and drain. This Go peer does no Avro or business work.
func measureMixRPC(t *testing.T, ctx context.Context, cfg Config, topic string, kib int, locations []mixLocation, ends [12]int64) {
	t.Setenv("PARTITION_FETCH_KIB", strconv.Itoa(kib))
	group := fmt.Sprintf("mix-rpc-%d", kib)
	cfg.Subscriptions = map[string]Subscription{"ledger": {Topic: topic, Group: group, Ordering: "partition", MissingOffset: "earliest"}}
	s, err := start(cfg, ctx.Done())
	check(t, err)
	defer s.producer.Close()
	total := len(locations)
	frames, next, elapsed := receiveMix(t, ctx, s, locations, false, nil)
	if next != ends {
		t.Fatalf("stream ended at %v, expected %v", next, ends)
	}
	checkMixOffsets(t, ctx, s, topic, group, ends)
	values := mixCounters(t, s, "ledger")
	if values["polled_records"] != total || values["largest_sum"] != frames || values["fetch_requests"] < 1 {
		t.Fatalf("inconsistent delivery counters %v, frames=%d", values, frames)
	}
	t.Logf("RPC kib=%d records=%d polls=%d single=%d frames=%d fetch_requests=%d elapsed_ms=%d",
		kib, total, values["polls"], values["single_polls"], frames, values["fetch_requests"], elapsed.Milliseconds())
}

// The server can report the shared deadline just before the local timer fires.
// An engine page deadline well before the limit is still a failure.
func expired(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(250 * time.Millisecond):
		return false
	}
}

// Return the next offset per partition. With partial set, an expired ctx ends
// the stream early without failing. Order and duplicate checks still apply.
func receiveMix(t *testing.T, ctx context.Context, s *server, locations []mixLocation, partial bool, observe func(int, time.Time)) (int, [12]int64, time.Duration) {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	rpc := s.rpc()
	go rpc.Serve(l)
	defer rpc.Stop()
	sub := subscribe(t, ctx, m6Client(t, l.Addr().String()), "ledger", 64)
	opened, err := sub.Recv()
	check(t, err)
	if opened.GetOpened().GetOrdering() != pb.Ordering_ORDERING_PARTITION {
		t.Fatal("ordered delivery required")
	}
	var next [12]int64
	var frames, total int
	var first time.Time
	for total < len(locations) {
		response, err := sub.Recv()
		if err != nil && partial && expired(ctx) {
			return frames, next, time.Since(first)
		}
		check(t, err)
		now := time.Now()
		if frames == 0 {
			first = now
		}
		frames++
		batch := response.GetBatch().GetRecords()
		if len(batch) == 0 || len(batch) > len(next) {
			t.Fatalf("invalid ordered batch of %d", len(batch))
		}
		results := &pb.Results{}
		var active [12]bool
		for _, d := range batch {
			id, err := strconv.Atoi(d.GetEvent().GetId())
			check(t, err)
			if id < 0 || id >= len(locations) {
				t.Fatal("unexpected event")
			}
			loc := locations[id]
			if active[loc.partition] || loc.offset != next[loc.partition] {
				t.Fatal("partition overtaken or duplicate delivery")
			}
			active[loc.partition] = true
			if observe != nil {
				observe(id, now)
			}
			next[loc.partition]++
			total++
			results.Records = append(results.Records, &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS})
		}
		if total == len(locations) {
			drain(t, sub)
		}
		err = sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}})
		if err != nil && partial && expired(ctx) {
			return frames, next, time.Since(first)
		}
		check(t, err)
	}
	finish(t, sub)
	return frames, next, time.Since(first)
}

func checkMixOffsets(t *testing.T, ctx context.Context, s *server, topic, group string, ends [12]int64) {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	partitions := []int32{}
	for part, end := range ends {
		if end > 0 {
			partitions = append(partitions, int32(part))
		}
	}
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: partitions}}
	result, err := req.RequestWith(ctx, s.producer)
	check(t, err)
	if result.ErrorCode != 0 || len(result.Topics) != 1 || len(result.Topics[0].Partitions) != len(partitions) {
		t.Fatal("missing group offsets")
	}
	for _, part := range result.Topics[0].Partitions {
		if part.ErrorCode != 0 || ends[part.Partition] == 0 || part.Offset != ends[part.Partition] {
			t.Fatal("incorrect group offset")
		}
		ends[part.Partition] = 0
	}
}

func mixCounters(t *testing.T, s *server, group string) map[string]int {
	t.Helper()
	metrics, err := s.metrics.registry.Gather()
	check(t, err)
	values := make(map[string]int)
	for _, family := range metrics {
		if family.GetName() != "sidecar_events_total" {
			continue
		}
		for _, sample := range family.Metric {
			labels := make(map[string]string)
			for _, pair := range sample.Label {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["binding"] == group && labels["operation"] == "pollbench" {
				values[labels["result"]] = int(sample.GetCounter().GetValue())
			}
		}
	}
	return values
}
