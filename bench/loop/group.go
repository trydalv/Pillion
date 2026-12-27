package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"regexp"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"sidecar.local/loop/pb"
)

// Local experiment only. One in-flight batch per worker. An ACK covers
// precisely this delivery, never a consumer position supplied by the app.
func (srv server) Work(s grpc.BidiStreamingServer[pb.Receipt, pb.Delivery]) error {
	name := os.Getenv("SCALE_TOPIC")
	if srv.client != "worker" || !regexp.MustCompile("^m1-scale-[a-f0-9]{12}$").MatchString(name) {
		return fmt.Errorf("invalid local scale worker")
	}
	hello, err := s.Recv()
	if err != nil {
		return err
	}
	if hello.Sequence != 0 || hello.Count != 0 {
		return fmt.Errorf("expected initial handshake")
	}
	c, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(name),
		kgo.ConsumerGroup(name+"-workers"), kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(12*time.Second), kgo.HeartbeatInterval(3*time.Second),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { log.Printf("assigned=%v", p[name]) }),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { log.Printf("revoked=%v", p[name]) }))
	if err != nil {
		return err
	}
	defer c.Close()
	defer c.AllowRebalance()
	var seq uint32
	for {
		records := c.PollRecords(s.Context(), 1024)
		if errs := records.Errors(); len(errs) > 0 {
			return errs[0].Err
		}
		if err := s.Context().Err(); err != nil {
			return err
		}
		batch := records.Records()
		if len(batch) == 0 {
			c.AllowRebalance()
			continue
		}
		seq++
		delivery := &pb.Delivery{Sequence: seq}
		for _, r := range batch {
			delivery.Keys = append(delivery.Keys, r.Key)
			delivery.Values = append(delivery.Values, r.Value)
		}
		if err := s.Send(delivery); err != nil {
			return err
		}
		ack, err := s.Recv()
		if err != nil {
			return err
		}
		if ack.Sequence != seq || ack.Count != uint32(len(batch)) {
			return fmt.Errorf("unexpected acknowledgement")
		}
		ctx, cancel := context.WithTimeout(s.Context(), 8*time.Second)
		err = c.CommitRecords(ctx, batch...)
		cancel()
		if err != nil {
			return err
		}
		c.AllowRebalance()
	}
}
