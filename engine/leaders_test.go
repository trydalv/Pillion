package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
)

func leaderServer(t *testing.T, ctx context.Context, topic string) (*server, pb.EventServiceClient) {
	t.Helper()
	return leaderServerWith(t, ctx, topic, "partition")
}
func leaderServerWith(t *testing.T, ctx context.Context, topic, ordering string) (*server, pb.EventServiceClient) {
	t.Helper()
	addr := os.Getenv("LEADER_SIMULATOR")
	if addr == "" {
		t.Skip("requires engine/simulator")
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		t.Fatal("simulator must be loopback")
	}
	cfg := config(t)
	cfg.Broker = addr
	cfg.Subscriptions = map[string]Subscription{"ledger": {Topic: topic, Group: topic + "-ledger", Ordering: ordering, MissingOffset: "earliest"}}
	return serveLeader(t, cfg, ctx.Done())
}

// serveLeader starts a sidecar that drains its streams when stop closes.
func serveLeader(t *testing.T, cfg Config, stop <-chan struct{}) (*server, pb.EventServiceClient) {
	t.Helper()
	s, err := start(cfg, stop)
	check(t, err)
	t.Cleanup(s.producer.Close)
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	g := s.rpc()
	go g.Serve(l)
	t.Cleanup(g.Stop)
	return s, m6Client(t, l.Addr().String())
}

// Only broker 0 has data. The other leaders hold their Fetch until the broker
// wait expires. They must not delay broker 0.
func TestIdleLeaders(t *testing.T) {
	const topic, count = "leaders-idle", 20
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := leaderServer(t, ctx, topic)
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(t, err)
	defer c.Close()
	sub := subscribe(t, ctx, cl, "ledger", 64)
	_, err = sub.Recv()
	check(t, err)
	var slowest time.Duration
	for i := range count {
		r, reason := s.encode(topic, &pb.Event{Id: fmt.Sprint(i), Writer: "transfer/2", Payload: []byte{1}})
		if reason != "" {
			t.Fatal(reason)
		}
		r.Partition = int32(i % 2 * 8) // both led by broker 0
		sent := time.Now()
		check(t, c.ProduceSync(ctx, r).FirstErr())
		d := m6Receive(t, sub, fmt.Sprint(i))
		// The first delivery includes joining the group.
		if i > 0 {
			slowest = max(slowest, time.Since(sent))
		}
		ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	}
	drain(t, sub)
	finish(t, sub)
	if slowest > 2*time.Second {
		t.Fatalf("idle leaders delayed a delivery by %v", slowest)
	}
	t.Logf("IDLE_LEADERS_OK records=%d slowest_ms=%d", count, slowest.Milliseconds())
}

// Another pod takes over quiet partitions. Its requests to the same brokers are
// already under way, and it must not wait long before it asks for the new ones.
func TestQuietHandover(t *testing.T) {
	const topic = "leaders-quiet-handover"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, first := leaderServer(t, ctx, topic)
	_, second := serveLeader(t, s.cfg, ctx.Done())
	open := func(cl pb.EventServiceClient) pb.EventService_SubscribeClient {
		sub := subscribe(t, ctx, cl, "ledger", 64)
		_, err := sub.Recv()
		check(t, err)
		return sub
	}
	leaves := open(first)
	stays := open(second)
	time.Sleep(5 * time.Second) // both have joined, and every partition is quiet
	drain(t, leaves)
	finish(t, leaves)
	began := time.Now()
	fill(t, ctx, s, topic)
	for left := 40; left > 0; {
		m, err := stays.Recv()
		check(t, err)
		for _, d := range m.GetBatch().GetRecords() {
			ack(t, stays, d.Token, pb.Processing_PROCESSING_SUCCESS)
			left--
		}
	}
	took := time.Since(began)
	drain(t, stays)
	finish(t, stays)
	if took > 4500*time.Millisecond {
		t.Fatalf("the events of the other pod took %v", took)
	}
	t.Logf("QUIET_HANDOVER_OK ms=%d", took.Milliseconds())
}

// Every leader can now have a full response buffered at once. A poll across
// them must stay within the engine's page limit instead of failing the stream.
func TestLargeLeaders(t *testing.T) {
	const topic, each, size = "leaders-large", 45, 48 << 10
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := leaderServer(t, ctx, topic)
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()))
	check(t, err)
	defer c.Close()
	total := 0
	for part := range int32(16) {
		for range each {
			r, reason := s.encode(topic, &pb.Event{Id: fmt.Sprint(total), Writer: "transfer/2", Payload: make([]byte, size)})
			if reason != "" {
				t.Fatal(reason)
			}
			r.Partition = part
			c.Produce(ctx, r, nil)
			total++
		}
	}
	check(t, c.Flush(ctx))
	sub := subscribe(t, ctx, cl, "ledger", 64)
	_, err = sub.Recv()
	check(t, err)
	seen := make(map[string]bool)
	first := true
	for len(seen) < total {
		m, err := sub.Recv()
		check(t, err)
		results := &pb.Results{}
		for _, d := range m.GetBatch().GetRecords() {
			if seen[d.Event.Id] {
				t.Fatal("duplicate delivery")
			}
			seen[d.Event.Id] = true
			results.Records = append(results.Records, &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS})
		}
		if first {
			// Give every leader time to fill its buffer behind a slow handler.
			first = false
			time.Sleep(time.Second)
		}
		check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
	}
	drain(t, sub)
	finish(t, sub)
	t.Logf("LARGE_LEADERS_OK records=%d bytes=%d", total, total*size)
}
