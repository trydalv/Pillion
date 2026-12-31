package main

import (
	"context"
	"fmt"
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
	seen := map[string]bool{}
	for len(seen) < count-1 {
		m, err := second.Recv()
		check(t, err)
		for _, d := range m.GetBatch().GetRecords() {
			if d.Event.Id == done || seen[d.Event.Id] {
				t.Fatalf("event %s delivered again", d.Event.Id)
			}
			seen[d.Event.Id] = true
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
	if _, err := third.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected a refusal, got %v", err)
	}
	t.Logf("RETURN_OK events=%d returned=%d", count, len(batch)-1)
}
