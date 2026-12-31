package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// publisher opens a stream as every call of publish in the SDK does.
func publisher(ctx context.Context, cl pb.EventServiceClient) (pb.EventService_PublishClient, error) {
	pub, err := cl.Publish(ctx)
	if err != nil {
		return nil, err
	}
	if err := pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Open{Open: open("transfers")}}); err != nil {
		return nil, err
	}
	_, err = pub.Recv()
	return pub, err
}

func publishOne(ctx context.Context, cl pb.EventServiceClient, id string) error {
	pub, err := publisher(ctx, cl)
	if err != nil {
		return err
	}
	event := &pb.Event{Id: id, Key: []byte(id), Writer: "transfer/2", Payload: []byte{1}}
	if err := pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Batch{Batch: &pb.PublishBatch{Records: []*pb.Submission{{Attempt: 1, Event: event}}}}}); err != nil {
		return err
	}
	reply, err := pub.Recv()
	if err != nil {
		return err
	}
	if r := reply.GetReceipts().GetRecords(); len(r) != 1 || r[0].Outcome != pb.Publication_PUBLICATION_PUBLISHED {
		return fmt.Errorf("%s: %v", id, r)
	}
	if err := pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Drain{Drain: &pb.Drain{}}}); err != nil {
		return err
	}
	if reply, err = pub.Recv(); err != nil || reply.GetDrained() == nil {
		return fmt.Errorf("%s: not drained, %v", id, err)
	}
	return nil
}

// A web service publishes from every request. Nobody gets an error, and a
// subscription still opens at once.
func TestManyPublishers(t *testing.T) {
	const topic, callers, each = "leaders-publishers", 400, 5
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := leaderServer(t, ctx, topic)
	s.cfg.Destinations = map[string]string{"transfers": topic}
	began := time.Now()
	failed := make(chan error, callers)
	for i := range callers {
		go func() {
			for n := range each {
				if err := publishOne(ctx, cl, fmt.Sprintf("%d-%d", i, n)); err != nil {
					failed <- err
					return
				}
			}
			failed <- nil
		}()
	}
	opening := time.Now()
	sub := subscribe(t, ctx, cl, "ledger", 64)
	_, err := sub.Recv()
	check(t, err)
	opened := time.Since(opening)
	for range callers {
		check(t, <-failed)
	}
	took := time.Since(began)
	seen := map[string]bool{}
	for len(seen) < callers*each {
		m, err := sub.Recv()
		check(t, err)
		results := &pb.Results{}
		for _, d := range m.GetBatch().GetRecords() {
			if seen[d.Event.Id] {
				t.Fatal("twice", d.Event.Id)
			}
			seen[d.Event.Id] = true
			results.Records = append(results.Records, &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS})
		}
		check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
	}
	drain(t, sub)
	finish(t, sub)
	t.Logf("MANY_PUBLISHERS_OK callers=%d events=%d publish_ms=%d subscription_opened_ms=%d", callers, len(seen), took.Milliseconds(), opened.Milliseconds())
}

func TestPublisherLimit(t *testing.T) {
	const topic = "leaders-publishers"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	defer func(d time.Duration) { publishWait = d }(publishWait)
	publishWait = 2 * time.Second
	s, cl := leaderServer(t, ctx, topic)
	s.cfg.Destinations = map[string]string{"transfers": topic}
	var held []pb.EventService_PublishClient
	for range publishStreams {
		pub, err := publisher(ctx, cl)
		check(t, err)
		held = append(held, pub)
	}
	began := time.Now()
	err := publishOne(ctx, cl, "refused")
	if waited := time.Since(began); status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "all 32 publish streams are in use") || waited < publishWait {
		t.Fatal(waited, err)
	}
	done := make(chan error, 1)
	go func() { done <- publishOne(ctx, cl, "admitted") }()
	select {
	case err := <-done:
		t.Fatal("did not wait", err)
	case <-time.After(300 * time.Millisecond):
	}
	check(t, held[0].Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Drain{Drain: &pb.Drain{}}}))
	check(t, <-done)
}
