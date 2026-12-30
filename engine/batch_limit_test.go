package main

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"os"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Brokers accept record batches of about 1 MiB by default. Valid events that
// share a partition must never be combined into a larger one. Random payloads
// do not compress, so the broker sees their full size.
func TestBatchLimit(t *testing.T) {
	if os.Getenv("M3_KAFKA") != "1" {
		t.Skip("run engine/test.ps1")
	}
	c := config(t)
	c.Destinations["limits"] = "batch-limit"
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	s, err := start(c, ctx.Done())
	check(t, err)
	defer s.producer.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	g := s.rpc()
	go g.Serve(l)
	defer g.Stop()
	conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(t, err)
	defer conn.Close()
	random := rand.New(rand.NewSource(1))
	for _, plan := range []struct {
		name        string
		count, size int
		want        pb.Publication
		reason      string
	}{
		{"busy key", 128, 16 << 10, pb.Publication_PUBLICATION_PUBLISHED, ""},
		{"large events", 4, 900_000, pb.Publication_PUBLICATION_PUBLISHED, ""},
		{"largest event", 1, 1<<20 - 100, pb.Publication_PUBLICATION_REJECTED, "EVENT_TOO_LARGE"},
	} {
		t.Run(plan.name, func(t *testing.T) {
			pub, err := pb.NewEventServiceClient(conn).Publish(ctx)
			check(t, err)
			check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Open{Open: open("limits")}}))
			_, err = pub.Recv()
			check(t, err)
			batch := &pb.PublishBatch{}
			for i := 0; i < plan.count; i++ {
				payload := make([]byte, plan.size)
				random.Read(payload)
				batch.Records = append(batch.Records, &pb.Submission{Attempt: uint64(i + 1),
					Event: &pb.Event{Id: fmt.Sprint(i), Writer: "transfer/1", Key: []byte("one-key"), Payload: payload}})
			}
			check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Batch{Batch: batch}}))
			res, err := pub.Recv()
			check(t, err)
			outcomes := map[string]int{}
			for _, r := range res.GetReceipts().GetRecords() {
				outcomes[r.Outcome.String()+" "+r.Reason]++
			}
			t.Logf("BATCH_LIMIT %s: %v", plan.name, outcomes)
			if outcomes[plan.want.String()+" "+plan.reason] != plan.count {
				t.Errorf("want %d %s %s", plan.count, plan.want, plan.reason)
			}
		})
	}
}
