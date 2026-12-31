package main

import (
	"context"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A new partition has no saved position. With MissingOffset "stop" that ends the
// subscription. "earliest" then reads the new partition from its start and repeats
// nothing from the others.
func TestAddedPartitions(t *testing.T) {
	const topic = "added-partitions"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := leaderServer(t, ctx, topic)
	// Clients look for changes every five minutes by default.
	s.kafka = append(s.kafka, kgo.MetadataMinAge(100*time.Millisecond), kgo.MetadataMaxAge(500*time.Millisecond))
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.MetadataMinAge(100*time.Millisecond), kgo.MetadataMaxAge(500*time.Millisecond))
	check(t, err)
	defer c.Close()
	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
	created, err := create.RequestWith(ctx, c)
	check(t, err)
	check(t, kerr.ErrorForCode(created.Topics[0].ErrorCode))
	write := func(id string, partition int32) {
		t.Helper()
		r, reason := s.encode(topic, &pb.Event{Id: id, Writer: "transfer/2", Payload: []byte{1}})
		if reason != "" {
			t.Fatal(reason)
		}
		r.Partition = partition
		for {
			err := c.ProduceSync(ctx, r).FirstErr()
			if err == nil {
				return
			}
			// The client may not know the new partition yet.
			if ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	setting := func(missing string) {
		sub := s.cfg.Subscriptions["ledger"]
		sub.MissingOffset = missing
		s.cfg.Subscriptions["ledger"] = sub
	}
	grow := func(count int32) {
		t.Helper()
		req := kmsg.NewPtrCreatePartitionsRequest()
		req.Topics = []kmsg.CreatePartitionsRequestTopic{{Topic: topic, Count: count}}
		resp, err := req.RequestWith(ctx, c)
		check(t, err)
		check(t, kerr.ErrorForCode(resp.Topics[0].ErrorCode))
	}
	handled := func(sub pb.EventService_SubscribeClient, id string) {
		t.Helper()
		ack(t, sub, m6Receive(t, sub, id).Token, pb.Processing_PROCESSING_SUCCESS)
	}
	open := func() pb.EventService_SubscribeClient {
		t.Helper()
		sub := subscribe(t, ctx, cl, "ledger", 64)
		_, err := sub.Recv()
		check(t, err)
		return sub
	}
	write("old", 0)
	sub := open()
	handled(sub, "old")
	drain(t, sub)
	finish(t, sub)

	setting("stop")
	sub = open()
	write("before", 0)
	handled(sub, "before")
	grow(2)
	write("new", 1)
	if _, err := sub.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("the subscription did not stop", err)
	}

	setting("earliest")
	for ; ; time.Sleep(10 * time.Millisecond) {
		if _, active := s.active.Load("ledger"); !active {
			break
		}
	}
	sub = open()
	handled(sub, "new")
	// The setting also covers partitions added while the subscription runs.
	grow(3)
	write("newer", 2)
	handled(sub, "newer")
	drain(t, sub)
	finish(t, sub)
	t.Log("ADDED_PARTITIONS_OK")
}
