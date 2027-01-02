package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Applications store the ID to recognize repeats, so a new version of the sidecar
// must give an old event the same one.
func TestForeignIdentity(t *testing.T) {
	e := &pb.Event{}
	foreign(e, [16]byte{0: 0xab, 15: 1}, &kgo.Record{Topic: "orders", Partition: 3, Offset: 41})
	if e.Source != "kafka" || e.Id != "ab000000000000000000000000000001/3/41" {
		t.Fatal(e.Source, e.Id)
	}
}

// Events that another application wrote have no Pillion headers.
func TestForeignEvents(t *testing.T) {
	const topic = "access-foreign"
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	s, cl := access(t, ctx, "admin", "admin", topic, topic)
	// Clients look for changes every five minutes by default.
	s.kafka = append(s.kafka, kgo.MetadataMinAge(100*time.Millisecond))
	create := func() string {
		t.Helper()
		req := kmsg.NewPtrCreateTopicsRequest()
		req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
		for {
			resp, err := req.RequestWith(ctx, s.producer)
			check(t, err)
			err = kerr.ErrorForCode(resp.Topics[0].ErrorCode)
			if err == nil {
				break
			}
			if err != kerr.TopicAlreadyExists || ctx.Err() != nil { // a deletion takes a moment
				t.Fatal(err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		for {
			if id, err := topicID(ctx, s.producer, topic); err == nil && id != [16]byte{} {
				return fmt.Sprintf("%x", id)
			}
			check(t, ctx.Err())
			time.Sleep(50 * time.Millisecond)
		}
	}
	// A client of its own for each topic, as another application would have.
	write := func(records ...*kgo.Record) {
		t.Helper()
		c, err := newKafka(s.kafka, kgo.DefaultProduceTopic(topic))
		check(t, err)
		defer c.Close()
		check(t, c.ProduceSync(ctx, records...).FirstErr())
	}
	next := func(sub pb.EventService_SubscribeClient) *pb.Delivery {
		t.Helper()
		reply, err := sub.Recv()
		check(t, err)
		if n := len(reply.GetBatch().GetRecords()); n != 1 {
			t.Fatalf("%d events", n)
		}
		return reply.GetBatch().GetRecords()[0]
	}
	open := func() pb.EventService_SubscribeClient {
		t.Helper()
		sub := subscribe(t, ctx, cl, "ledger", 64)
		_, err := sub.Recv()
		check(t, err)
		return sub
	}
	avro := []byte{0, 0, 0, 0, 42, 14}
	id := create()
	write(&kgo.Record{Key: []byte("customer"), Value: avro, Headers: []kgo.RecordHeader{{Key: "trace", Value: []byte("1")}}},
		&kgo.Record{Key: []byte("customer")}) // a tombstone

	sub := open()
	first := next(sub).Event
	if first.Source != "kafka" || first.Id != id+"/0/0" || string(first.Key) != "customer" || first.Writer != "transfer/2" ||
		string(first.Payload) != "\x0e" || len(first.Headers) != 1 || first.Headers[0].Name != "trace" {
		t.Fatal("unexpected event", first)
	}
	check(t, sub.CloseSend()) // nothing is acknowledged, so the event comes again
	for {
		if _, err := sub.Recv(); err != nil {
			break
		}
	}

	sub = open()
	d := next(sub)
	if d.Event.Id != first.Id || d.Event.Source != first.Source {
		t.Fatal("the ID changed between deliveries", d.Event.Id, first.Id)
	}
	ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	d = next(sub)
	if d.Event.Id != id+"/0/1" || d.Event.Payload != nil || d.Event.Writer != "" {
		t.Fatal("unexpected tombstone", d.Event)
	}
	ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	// Events with and without headers can share a topic.
	if r := send(t, ctx, cl, "own"); r.Outcome != pb.Publication_PUBLICATION_PUBLISHED {
		t.Fatal(r)
	}
	d = next(sub)
	if d.Event.Id != "own" || d.Event.Source == "kafka" {
		t.Fatal("the event lost its own ID", d.Event)
	}
	ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	// The last one, at offset 3, fails and stays unfinished.
	write(&kgo.Record{Value: avro})
	ack(t, sub, next(sub).Token, pb.Processing_PROCESSING_RETRY)
	check(t, sub.CloseSend())
	for {
		if _, err := sub.Recv(); err != nil {
			break
		}
	}

	// The same offset in a new topic of the same name is another event.
	remove := kmsg.NewPtrDeleteTopicsRequest()
	remove.TopicNames = []string{topic}
	entry := kmsg.NewDeleteTopicsRequestTopic()
	entry.Topic = kmsg.StringPtr(topic)
	remove.Topics = append(remove.Topics, entry)
	removed, err := remove.RequestWith(ctx, s.producer)
	check(t, err)
	check(t, kerr.ErrorForCode(removed.Topics[0].ErrorCode))
	again := create()
	write(&kgo.Record{Value: avro}, &kgo.Record{Value: avro}, &kgo.Record{Value: avro}, &kgo.Record{Value: avro})
	name := s.cfg.Subscriptions["ledger"]
	name.Group += "-again"
	s.cfg.Subscriptions["ledger"] = name
	sub = open()
	for offset := range 4 {
		d = next(sub)
		if again == id || d.Event.Id != fmt.Sprintf("%s/0/%d", again, offset) {
			t.Fatal("two events share an ID", d.Event.Id, id, again)
		}
		if d.Attempt != 1 {
			t.Fatal("the event pays for a failure in the old topic", d)
		}
		ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	}

	// A schema that is not configured stops the subscription and names the event.
	write(&kgo.Record{Value: []byte{0, 0, 0, 0, 57, 14}})
	if _, err := sub.Recv(); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "partition 0 offset 4 has schema ID 57, which is not configured") {
		t.Fatal(err)
	}
	// A fresh sidecar with the corrected local mapping must resume at the
	// unknown record. The bytes still use the same synthetic transfer schema.
	repaired, replacement := access(t, ctx, "admin", "admin", topic, name.Group)
	repaired.cfg.Writers["transfer/2"] = 57
	sub, _, err = reopen(t, ctx, replacement, 1)
	check(t, err)
	d = next(sub)
	if d.Event.Id != again+"/0/4" || d.Event.Writer != "transfer/2" || d.Attempt != 1 {
		t.Fatal("wrong restart after catalog correction", d)
	}
	ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	drain(t, sub)
	finish(t, sub)
	if at := committed(t, ctx, repaired.producer, topic, name.Group, 0); at != 5 {
		t.Fatal("wrong position after repair", at)
	}
	t.Log("FOREIGN_OK events=9")
}
