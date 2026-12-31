package main

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// One key keeps failing. Earlier events of its partition commit, other keys go on
// while it is retried, and nothing starts behind it once it is out of tries.
func TestFailedKey(t *testing.T) {
	const topic = "leaders-failed-key"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := leaderServerWith(t, ctx, topic, "key")
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(t, err)
	defer c.Close()
	// The name holds the key and its position. A dash stands for no key.
	for _, id := range []string{"z1", "a1", "b1", "-1", "a2", "b2", "-2", "c1", "a3"} {
		r, reason := s.encode(topic, &pb.Event{Id: id, Writer: "transfer/2", Payload: []byte{1}})
		if reason != "" {
			t.Fatal(reason)
		}
		if id[0] != '-' {
			r.Key = []byte(id[:1])
		}
		check(t, c.ProduceSync(ctx, r).FirstErr())
	}
	// Answer every event with success, except the failing one. Answer the slow
	// one only after the failing one is out of tries.
	run := func(failing, slow string) (seen []string, end error) {
		sub := subscribe(t, ctx, cl, "ledger", 64)
		opened, err := sub.Recv()
		for status.Code(err) == codes.Unavailable {
			sub = subscribe(t, ctx, cl, "ledger", 64) // the last consumer is still closing
			opened, err = sub.Recv()
		}
		check(t, err)
		if opened.GetOpened().GetOrdering() != pb.Ordering_ORDERING_KEY {
			t.Fatal("wrong ordering announced")
		}
		answer := func(results ...*pb.ProcessingResult) {
			t.Helper()
			check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: &pb.Results{Records: results}}}))
		}
		unfinished, tries := map[string]bool{}, 0
		var late *pb.ProcessingResult
		for {
			m, err := sub.Recv()
			if err != nil {
				return seen, err
			}
			if m.GetDrained() != nil {
				return seen, nil
			}
			var results []*pb.ProcessingResult
			var answered []string // still unfinished until this whole delivery is read
			for _, d := range m.GetBatch().GetRecords() {
				id := d.Event.Id
				if unfinished[id[:1]] {
					t.Fatal("two unfinished events for the key of", id)
				}
				unfinished[id[:1]] = true
				seen = append(seen, id)
				result := &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS}
				switch id {
				case slow:
					late = result
					continue
				case failing:
					result.Outcome = pb.Processing_PROCESSING_RETRY
					tries++
				}
				answered = append(answered, id[:1])
				results = append(results, result)
			}
			for _, key := range answered {
				delete(unfinished, key)
			}
			if len(results) > 0 {
				answer(results...)
			}
			if late != nil && tries == 3 {
				answer(late)
				late = nil
			}
			if slices.Contains(seen, "a3") {
				drain(t, sub)
			}
		}
	}
	ofKey := func(seen []string, key string) string {
		return strings.Join(slices.DeleteFunc(slices.Clone(seen), func(id string) bool { return id[:1] != key }), " ")
	}
	expect := func(seen []string, want map[string]string) {
		t.Helper()
		for key, ids := range want {
			if ofKey(seen, key) != ids {
				t.Fatalf("key %s: got %q, expected %q in %v", key, ofKey(seen, key), ids, seen)
			}
		}
	}
	first, end := run("a1", "b1")
	if status.Code(end) != codes.Aborted || !strings.HasSuffix(status.Convert(end).Message(), "failed 3 times") {
		t.Fatal(first, end)
	}
	expect(first, map[string]string{"z": "z1", "a": "a1 a1 a1", "b": "b1", "-": "-1 -2", "c": "c1"})
	// After a repair, everything from the failed event on comes again, in order.
	again, end := run("", "")
	check(t, end)
	expect(again, map[string]string{"z": "", "a": "a1 a2 a3", "b": "b1 b2", "-": "-1 -2", "c": "c1"})
	t.Logf("FAILED_KEY_OK first=%v again=%v", first, again)
}

// A normal stop while one key has more waiting. Events of other keys behind it are
// finished but cannot be committed, so they come again. None is lost.
func TestStoppedKey(t *testing.T) {
	const topic = "leaders-stopped-key"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := leaderServerWith(t, ctx, topic, "key")
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(t, err)
	defer c.Close()
	for _, id := range []string{"a1", "a2", "x1", "y1"} {
		r, reason := s.encode(topic, &pb.Event{Id: id, Writer: "transfer/2", Payload: []byte{1}})
		if reason != "" {
			t.Fatal(reason)
		}
		r.Key = []byte(id[:1])
		check(t, c.ProduceSync(ctx, r).FirstErr())
	}
	// Read events until all of the wanted ones have arrived.
	read := func(sub pb.EventService_SubscribeClient, want ...string) map[string][]byte {
		t.Helper()
		tokens := map[string][]byte{}
		var ids []string
		for len(ids) < len(want) {
			m, err := sub.Recv()
			check(t, err)
			for _, d := range m.GetBatch().GetRecords() {
				ids = append(ids, d.Event.Id)
				tokens[d.Event.Id] = d.Token
			}
		}
		if !slices.Equal(ids, want) {
			t.Fatal(ids, want)
		}
		return tokens
	}
	sub := subscribe(t, ctx, cl, "ledger", 64)
	_, err = sub.Recv()
	check(t, err)
	tokens := read(sub, "a1", "x1", "y1")
	ack(t, sub, tokens["x1"], pb.Processing_PROCESSING_SUCCESS)
	ack(t, sub, tokens["y1"], pb.Processing_PROCESSING_SUCCESS)
	drain(t, sub)
	ack(t, sub, tokens["a1"], pb.Processing_PROCESSING_SUCCESS)
	finish(t, sub) // nothing more is sent after a drain
	next := subscribe(t, ctx, cl, "ledger", 64)
	_, err = next.Recv()
	for status.Code(err) == codes.Unavailable {
		next = subscribe(t, ctx, cl, "ledger", 64) // the last consumer is still closing
		_, err = next.Recv()
	}
	check(t, err)
	for _, token := range read(next, "a2", "x1", "y1") {
		ack(t, next, token, pb.Processing_PROCESSING_SUCCESS)
	}
	drain(t, next)
	finish(t, next)
	t.Log("STOPPED_KEY_OK repeated=2")
}
