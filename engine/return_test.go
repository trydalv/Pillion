package main

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A stopping application gives back events that no handler has seen. Only its
// finished work is committed, and the next subscriber receives the rest.
func TestReturnUnstarted(t *testing.T) {
	const topic, count = "leaders-return", 48
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := leaderServer(t, ctx, topic)
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(t, err)
	defer c.Close()
	for i := range count {
		r, reason := s.encode(topic, &pb.Event{Id: fmt.Sprint(i), Writer: "transfer/2", Payload: []byte{1}})
		if reason != "" {
			t.Fatal(reason)
		}
		r.Partition = int32(i % 16)
		check(t, c.ProduceSync(ctx, r).FirstErr())
	}
	results := func(sub pb.EventService_SubscribeClient, records []*pb.Delivery, outcome pb.Processing) {
		t.Helper()
		out := &pb.Results{}
		for _, d := range records {
			out.Records = append(out.Records, &pb.ProcessingResult{Token: d.Token, Outcome: outcome})
		}
		check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: out}}))
	}
	first := subscribe(t, ctx, cl, "ledger", 64)
	opened, err := first.Recv()
	check(t, err)
	if !opened.GetOpened().GetReturnsUnstarted() {
		t.Fatal("support not announced")
	}
	m, err := first.Recv()
	check(t, err)
	batch := m.GetBatch().GetRecords()
	if len(batch) < 2 {
		t.Fatalf("need at least two deliveries, got %d", len(batch))
	}
	done := batch[0].Event.Id
	drain(t, first)
	// The server can still have sent another frame before it saw the drain.
	results(first, batch[:1], pb.Processing_PROCESSING_SUCCESS)
	results(first, batch[1:], pb.Processing_PROCESSING_NOT_STARTED)
	for {
		m, err := first.Recv()
		check(t, err)
		if m.GetDrained() != nil {
			break
		}
		results(first, m.GetBatch().GetRecords(), pb.Processing_PROCESSING_NOT_STARTED)
	}

	second := subscribe(t, ctx, cl, "ledger", 64)
	for status.Code(func() error { _, err = second.Recv(); return err }()) == codes.Unavailable {
		second = subscribe(t, ctx, cl, "ledger", 64) // the first consumer is still closing
	}
	check(t, err)
	seen, last := map[string]bool{}, map[int]int{}
	for len(seen) < count-1 {
		m, err := second.Recv()
		check(t, err)
		for _, d := range m.GetBatch().GetRecords() {
			if d.Attempt != 1 {
				t.Fatalf("unstarted event %s arrived on attempt %d", d.Event.Id, d.Attempt)
			}
			if d.Event.Id == done || seen[d.Event.Id] {
				t.Fatalf("event %s delivered again", d.Event.Id)
			}
			seen[d.Event.Id] = true
			var id int
			fmt.Sscan(d.Event.Id, &id)
			if id < last[id%16] {
				t.Fatalf("event %d delivered after %d", id, last[id%16])
			}
			last[id%16] = id
		}
		results(second, m.GetBatch().GetRecords(), pb.Processing_PROCESSING_SUCCESS)
	}
	drain(t, second)
	finish(t, second)

	// Outside a drain, the event would come straight back.
	r, reason := s.encode(topic, &pb.Event{Id: "late", Writer: "transfer/2", Payload: []byte{1}})
	if reason != "" {
		t.Fatal(reason)
	}
	check(t, c.ProduceSync(ctx, r).FirstErr())
	third := subscribe(t, ctx, cl, "ledger", 64)
	for status.Code(func() error { _, err = third.Recv(); return err }()) == codes.Unavailable {
		third = subscribe(t, ctx, cl, "ledger", 64)
	}
	check(t, err)
	d := m6Receive(t, third, "late")
	results(third, []*pb.Delivery{d}, pb.Processing_PROCESSING_NOT_STARTED)
	if err := ended(t, third); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected a refusal, got %v", err)
	}
	t.Logf("RETURN_OK events=%d returned=%d", count, len(batch)-1)
}

// The sidecar itself stops while events wait in the application. They come back
// unhandled, and a credit that crosses with the drain does no harm.
func TestShutdownReturn(t *testing.T) {
	const topic, count = "leaders-shutdown", 4
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	next, ordered := leaderServer(t, ctx, topic)
	for i := range count {
		r, reason := next.encode(topic, &pb.Event{Id: fmt.Sprint(i), Key: []byte("k"), Writer: "transfer/2", Payload: []byte{1}})
		if reason != "" {
			t.Fatal(reason)
		}
		check(t, next.producer.ProduceSync(ctx, r).FirstErr())
	}
	cfg := next.cfg
	binding := cfg.Subscriptions["ledger"]
	binding.Ordering = "none" // so that one partition can fill the delivery
	cfg.Subscriptions = map[string]Subscription{"ledger": binding}
	stop := make(chan struct{})
	s, cl := serveLeader(t, cfg, stop)
	first := subscribe(t, ctx, cl, "ledger", 64)
	var held []*pb.Delivery
	for len(held) < count {
		m, err := first.Recv()
		check(t, err)
		held = append(held, m.GetBatch().GetRecords()...)
	}
	close(stop)
	m, err := first.Recv()
	check(t, err)
	if m.GetDrain() == nil {
		t.Fatal("expected drain", m)
	}
	check(t, first.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Capacity{Capacity: &pb.Window{Records: 64, BytesLimit: 1 << 20}}}))
	ack(t, first, held[0].Token, pb.Processing_PROCESSING_SUCCESS)
	for _, d := range held[1:] {
		ack(t, first, d.Token, pb.Processing_PROCESSING_NOT_STARTED)
	}
	finish(t, first)
	w := httptest.NewRecorder()
	s.metrics.handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if want := fmt.Sprintf(`operation="handler",result="returned"} %d`, count-1); !strings.Contains(w.Body.String(), want) {
		t.Fatal("missing", want)
	}
	second := subscribe(t, ctx, ordered, "ledger", 64)
	_, err = second.Recv()
	check(t, err)
	for i := 1; i < count; i++ {
		d := m6Receive(t, second, fmt.Sprint(i))
		if d.Attempt != 1 {
			t.Fatalf("unstarted event %s arrived on attempt %d", d.Event.Id, d.Attempt)
		}
		ack(t, second, d.Token, pb.Processing_PROCESSING_SUCCESS)
	}
	drain(t, second)
	finish(t, second)
	t.Logf("SHUTDOWN_RETURN_OK events=%d returned=%d", count, count-1)
}
