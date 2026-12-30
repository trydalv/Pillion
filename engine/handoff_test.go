package main

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The first 500 events already exist. Hold the first delivery while the
// producer adds 32 MiB of headers. Start another group member before canceling
// the owner, then reconcile every ID from the beginning of the partition.
func handoff(t *testing.T, ctx context.Context, owner *server, c Config, cl pb.EventServiceClient) {
	t.Helper()
	firstCtx, disconnect := context.WithCancel(ctx)
	defer disconnect()
	first := subscribe(t, firstCtx, cl, "handoff", 1)
	_, err := first.Recv()
	check(t, err)
	head, err := first.Recv()
	check(t, err)
	old := head.GetBatch().Records[0]
	if old.Event.Id != "0" {
		t.Fatal("handoff initial record")
	}
	pub, err := cl.Publish(ctx)
	check(t, err)
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Open{Open: open("transfers")}}))
	_, err = pub.Recv()
	check(t, err)
	var stats runtime.MemStats
	heap := func() int64 { runtime.GC(); runtime.ReadMemStats(&stats); return int64(stats.HeapAlloc) }
	baseline := heap()
	const count = 16384
	const width = 256
	data := make([]byte, 2048)
	var peak int64
	for base := 0; base < count; base += width {
		batch := &pb.PublishBatch{}
		for j := 0; j < width; j++ {
			e := &pb.Event{Id: fmt.Sprint(500 + base + j), Writer: "transfer/1", Payload: []byte{14, 144, 3}, Key: []byte("one-partition"), Headers: []*pb.Header{{Name: "padding", Value: data}}}
			batch.Records = append(batch.Records, &pb.Submission{Attempt: uint64(base + j + 1), Event: e})
		}
		check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Batch{Batch: batch}}))
		res, err := pub.Recv()
		check(t, err)
		if len(res.GetReceipts().GetRecords()) != width {
			t.Fatal("incomplete pressure receipts")
		}
		for _, r := range res.GetReceipts().Records {
			if r.Outcome != pb.Publication_PUBLICATION_PUBLISHED {
				t.Fatal("uncertain pressure publication")
			}
		}
		if (base+width)%4096 == 0 {
			peak = max(peak, heap()-baseline)
		}
	}
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Drain{Drain: &pb.Drain{}}}))
	res, err := pub.Recv()
	check(t, err)
	if res.GetDrained() == nil {
		t.Fatal("missing publisher drain")
	}
	// A retained copy of the entire backlog would exceed this test budget.
	if peak > 24<<20 {
		t.Fatalf("retained heap growth %d", peak)
	}
	peer, err := start(c, ctx.Done())
	check(t, err)
	defer peer.producer.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	g := peer.rpc()
	go g.Serve(l)
	defer g.Stop()
	conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(t, err)
	defer conn.Close()
	other := subscribe(t, ctx, pb.NewEventServiceClient(conn), "handoff", 100)
	_, err = other.Recv()
	check(t, err)
	time.Sleep(500 * time.Millisecond)
	// Verify the owner has not timed out before simulating a stream loss.
	if _, active := owner.active.Load("handoff"); !active {
		t.Fatal("owner timed out before handoff")
	}
	disconnect()
	next := 0
	for next < count+500 {
		r, err := other.Recv()
		check(t, err)
		results := &pb.Results{}
		for _, d := range r.GetBatch().Records {
			if d.Event.Id != fmt.Sprint(next) {
				t.Fatalf("handoff expected %d got %s", next, d.Event.Id)
			}
			if next == 0 {
				ack(t, other, old.Token, pb.Processing_PROCESSING_SUCCESS)
			}
			next++
			results.Records = append(results.Records, &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS})
		}
		if next == count+500 {
			drain(t, other)
		}
		check(t, other.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
	}
	finish(t, other)
	t.Logf("M3_HANDOFF_OK verified=%d peak_sampled_heap_growth=%d", next, peak)
}
