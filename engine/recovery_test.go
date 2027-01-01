package main

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/delivery"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRecoveryConfig(t *testing.T) {
	raw, err := os.ReadFile("local.json")
	check(t, err)
	for _, tc := range []struct {
		mode, topic string
		valid       bool
	}{
		{"partition", "quarantine", false}, {"none", "m3-transfers", false}, {"none", "quarantine", true},
	} {
		text := strings.Replace(string(raw), `"Ordering":"`+tc.mode+`"`, `"Ordering":"`+tc.mode+`","QuarantineTopic":"`+tc.topic+`"`, 1)
		_, err := load(strings.NewReader(text))
		if (err == nil) != tc.valid {
			t.Fatal(tc, err)
		}
	}
}
func TestKeyConfig(t *testing.T) {
	raw, err := os.ReadFile("local.json")
	check(t, err)
	keyed := strings.Replace(string(raw), `"Ordering":"partition"`, `"Ordering":"key"`, 1)
	c, err := load(strings.NewReader(keyed))
	check(t, err)
	if c.Subscriptions["ledger"].Ordering != "key" {
		t.Fatal("ordering not loaded")
	}
	// Moving a failed event away would let later events of its key overtake it.
	keyed = strings.Replace(keyed, `"Ordering":"key"`, `"Ordering":"key","QuarantineTopic":"quarantine"`, 1)
	if _, err := load(strings.NewReader(keyed)); err == nil {
		t.Fatal("quarantine accepted")
	}
}
func TestMissingOffsets(t *testing.T) {
	old := &kmsg.OffsetFetchResponse{Topics: []kmsg.OffsetFetchResponseTopic{{Partitions: []kmsg.OffsetFetchResponseTopicPartition{{Offset: -1}}}}}
	modern := &kmsg.OffsetFetchResponse{Groups: []kmsg.OffsetFetchResponseGroup{{Topics: []kmsg.OffsetFetchResponseGroupTopic{{Partitions: []kmsg.OffsetFetchResponseGroupTopicPartition{{Offset: -1}}}}}}}
	if !missingOffset(old) || !missingOffset(modern) {
		t.Fatal("missing position accepted")
	}
	old.Topics[0].Partitions[0].Offset = 0
	if missingOffset(old) {
		t.Fatal("offset zero is valid")
	}
}
func failingPage(t *testing.T, n int) (*poll, *pb.Results) {
	p, results, _ := failingWindow(t, n)
	return p, results
}
func failingWindow(t *testing.T, n int) (*poll, *pb.Results, *session.Window) {
	w := session.New([16]byte{})
	check(t, w.Set(uint32(n), 1024))
	p := &poll{deadline: time.Now().Add(time.Second)}
	var items []delivery.Item
	for i := 0; i < n; i++ {
		p.records = append(p.records, &kgo.Record{Topic: "source", Offset: int64(i), Timestamp: time.Now().Add(-time.Hour)})
		p.events = append(p.events, &pb.Event{Id: "a", Source: "local"})
		items = append(items, delivery.Item{Offset: int64(i), Size: 1})
	}
	page, err := delivery.New(items, w, false)
	check(t, err)
	p.Page = page
	sent, err := page.Next(time.Now(), n)
	check(t, err)
	results := &pb.Results{}
	for _, d := range sent {
		results.Records = append(results.Records, &pb.ProcessingResult{Token: []byte(d.Token), Outcome: pb.Processing_PROCESSING_REJECT})
	}
	return p, results, w
}

// An event that succeeds in the end starts from the beginning if it comes again.
func TestSuccessForgetsFailures(t *testing.T) {
	s, state := &server{metrics: newTelemetry()}, &recoveryState{}
	p, b := failingPage(t, 1)
	b.Records[0].Outcome = pb.Processing_PROCESSING_RETRY
	check(t, s.resolve(t.Context(), "example", Subscription{Ordering: "none"}, state, p, b))
	if state.tried[position(p.records[0])] != 1 {
		t.Fatal("the failure is not remembered", state.tried)
	}
	again, err := p.Next(time.Now().Add(time.Second), 1)
	check(t, err)
	b.Records[0] = &pb.ProcessingResult{Token: []byte(again[0].Token), Outcome: pb.Processing_PROCESSING_SUCCESS}
	check(t, s.resolve(t.Context(), "example", Subscription{Ordering: "none"}, state, p, b))
	if !p.Done() || len(state.tried) != 0 {
		t.Fatal("the failure is still remembered", state.tried)
	}
}

func TestNoMassQuarantine(t *testing.T) {
	for setting, code := range map[string]codes.Code{"": codes.Aborted, "stop": codes.Aborted, "wait": codes.Unavailable} {
		state := &recoveryState{}
		cfg := Subscription{Ordering: "none", QuarantineTopic: "quarantine", WarnAgeSeconds: 60, OnFailure: setting}
		p, b := failingPage(t, 5)
		state.watch("example", cfg, p, time.Now())
		if state.lastWarning.IsZero() {
			t.Fatal("no retention signal")
		}
		s := &server{}
		// There is deliberately no producer. Any write is a failure.
		err := s.resolve(context.Background(), "example", cfg, state, p, b)
		if status.Code(err) != code || time.Now().Before(state.waitUntil) != (setting == "wait") || p.Pending() != 5 {
			t.Fatal("outage mishandled", err)
		}
		p.Commit(func([]int) error { t.Fatal("committed outage"); return nil })
	}
}

// Only rejections count towards that limit. A failed attempt gets its next one,
// also where quarantine is configured.
func TestRetriesAreNoOutage(t *testing.T) {
	p, b := failingPage(t, 5)
	for _, r := range b.Records {
		r.Outcome = pb.Processing_PROCESSING_RETRY
	}
	cfg := Subscription{Ordering: "none", QuarantineTopic: "quarantine"}
	if err := (&server{}).resolve(context.Background(), "example", cfg, &recoveryState{}, p, b); err != nil {
		t.Fatal("five failed attempts ended the stream", err)
	}
	if again, err := p.Page.Next(time.Now().Add(time.Second), 5); err != nil || len(again) != 5 {
		t.Fatalf("%d of 5 failed events came again: %v", len(again), err)
	}
}
func TestFailureConfig(t *testing.T) {
	raw, err := os.ReadFile("local.json")
	check(t, err)
	for value, valid := range map[string]bool{"stop": true, "wait": true, "skip": false, "Wait": false} {
		text := strings.Replace(string(raw), `"Ordering":"partition"`, `"Ordering":"partition","OnFailure":"`+value+`"`, 1)
		c, err := load(strings.NewReader(text))
		if (err == nil) != valid || valid && c.Subscriptions["ledger"].OnFailure != value {
			t.Fatal(value, err)
		}
	}
}
func TestFailedQuarantine(t *testing.T) {
	p, b := failingPage(t, 1)
	producer, err := kgo.NewClient()
	check(t, err)
	producer.Close()
	s := &server{producer: producer}
	err = s.resolve(context.Background(), "example", Subscription{Ordering: "none", QuarantineTopic: "quarantine"}, &recoveryState{}, p, b)
	if status.Code(err) != codes.Unavailable || p.Pending() != 1 {
		t.Fatal("unconfirmed quarantine advanced", err)
	}
	p.Commit(func([]int) error { t.Fatal("committed failed quarantine"); return nil })
	// Each stream gets one try, and the third one is the last.
	s.metrics = newTelemetry()
	state := &recoveryState{}
	for attempt := 1; attempt <= 3; attempt++ {
		p, b := failingPage(t, 1)
		if tries := state.tried[position(p.records[0])]; tries != attempt-1 {
			t.Fatal("attempts forgotten", tries)
		}
		p.Tried(0, attempt)
		err = s.resolve(context.Background(), "example", Subscription{Ordering: "none", QuarantineTopic: "quarantine"}, state, p, b)
		if attempt < 3 && status.Code(err) != codes.Unavailable {
			t.Fatal(attempt, err)
		}
		if attempt == 3 && (err != nil || !p.Stalled() || p.failure.reason != "the event at partition 0 offset 0 was rejected, and Kafka did not confirm it in quarantine, 3 times" || len(state.tried) != 0) {
			t.Fatal("never stops", err, p.failure)
		}
		p.Commit(func([]int) error { t.Fatal("committed failed quarantine"); return nil })
	}
}
func TestInvalidResultBatch(t *testing.T) {
	p, b := failingPage(t, 2)
	b.Records[1].Outcome = pb.Processing_PROCESSING_UNSPECIFIED
	s := &server{}
	err := s.resolve(context.Background(), "example", Subscription{Ordering: "none", QuarantineTopic: "quarantine"}, &recoveryState{}, p, b)
	if status.Code(err) != codes.InvalidArgument || p.Pending() != 2 {
		t.Fatal("partial side effect")
	}
}
func TestUnstartedResults(t *testing.T) {
	resolve := func(drain bool, outcomes ...pb.Processing) (*poll, error) {
		p, b, w := failingWindow(t, 2)
		if drain {
			w.Drain()
		}
		for i, outcome := range outcomes {
			b.Records[i].Outcome = outcome
		}
		// The second report of an event is ignored.
		b.Records = append(b.Records, &pb.ProcessingResult{Token: b.Records[0].Token, Outcome: pb.Processing_PROCESSING_SUCCESS})
		err := (&server{}).resolve(context.Background(), "example", Subscription{Ordering: "none"}, &recoveryState{}, p, b)
		return p, err
	}
	p, err := resolve(false, pb.Processing_PROCESSING_SUCCESS, pb.Processing_PROCESSING_NOT_STARTED)
	if status.Code(err) != codes.InvalidArgument || p.Pending() != 2 {
		t.Fatal("accepted outside a drain, or left a partial effect", err)
	}
	p, err = resolve(true, pb.Processing_PROCESSING_NOT_STARTED, pb.Processing_PROCESSING_NOT_STARTED)
	if err != nil || p.Pending() != 0 || p.Done() {
		t.Fatal("not returned", err)
	}
	p.Commit(func([]int) error { t.Fatal("committed an event that was never handled"); return nil })
}
