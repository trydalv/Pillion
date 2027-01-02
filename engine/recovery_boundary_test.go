package main

import (
	"context"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/delivery"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// B has one attempt left. A either needs quarantine or is ready to commit.
// Neither operation on A may turn B's last failure into an automatic retry.
func TestTerminalAcrossPartitions(t *testing.T) {
	producer, err := kgo.NewClient()
	check(t, err)
	producer.Close()
	for _, policy := range []string{"stop", "wait"} {
		for _, op := range []string{"quarantine", "commit", "generation"} {
			for _, order := range []string{"AB", "BA", "B then A"} {
				t.Run(policy+"/"+op+"/"+order, func(t *testing.T) {
					ctx := t.Context()
					s := &server{producer: producer, metrics: newTelemetry()}
					cfg := Subscription{Ordering: "none", OnFailure: policy}
					state := &recoveryState{}
					w := session.New([16]byte{})
					check(t, w.Set(2, 1024))
					page, err := delivery.New([]delivery.Item{{Partition: 0, Size: 1}, {Partition: 1, Size: 1}}, w, false)
					check(t, err)
					p := &poll{Page: page, deadline: time.Now().Add(time.Second), records: []*kgo.Record{{Topic: "source"}, {Topic: "source", Partition: 1}}, events: []*pb.Event{{Id: "a"}, {Id: "b"}}}
					state.carry(p.records[1], 2)
					page.Tried(1, state.tried[position(p.records[1])])
					sent, err := page.Next(time.Now(), 2)
					check(t, err)
					if len(sent) != 2 || sent[0].Attempt != 1 || sent[1].Attempt != 3 {
						t.Fatal(sent)
					}
					a := &pb.ProcessingResult{Token: []byte(sent[0].Token), Outcome: pb.Processing_PROCESSING_SUCCESS}
					b := &pb.ProcessingResult{Token: []byte(sent[1].Token), Outcome: pb.Processing_PROCESSING_RETRY}
					if op == "quarantine" {
						cfg.QuarantineTopic = "quarantine"
						a.Outcome = pb.Processing_PROCESSING_REJECT
					}
					resolve := func(results ...*pb.ProcessingResult) error {
						return s.resolve(ctx, "orders", cfg, state, p, &pb.Results{Records: results})
					}
					switch order {
					case "AB":
						err = resolve(a, b)
					case "BA":
						err = resolve(b, a)
					default:
						check(t, resolve(b))
						err = resolve(a)
					}
					if p.failure == nil || p.failure.token != sent[1].Token {
						t.Fatal("lost B", err, p.failure)
					}
					if op == "quarantine" {
						if state.tried[position(p.records[0])] != 1 || p.Pending() != 1 {
							t.Fatal("lost A", state.tried)
						}
						check(t, p.Commit(func([]int) error { t.Fatal("advanced unresolved position"); return nil }))
					} else {
						check(t, err)
						called := false
						s.commit = func(_ *kgo.Client, _ context.Context, records ...*kgo.Record) error {
							called = true
							if len(records) != 1 || records[0] != p.records[0] {
								t.Fatal("must only commit A")
							}
							if op == "generation" {
								return kerr.IllegalGeneration
							}
							return context.DeadlineExceeded
						}
						err = p.commit(ctx, nil, s, "orders", state, false)
						if !called || p.retrying() {
							t.Fatal("incorrect commit behavior")
						}
					}
					if status.Code(err) != codes.Unavailable {
						t.Fatal(err)
					}
					cancelled, cancel := context.WithCancel(ctx)
					cancel()
					if s.terminal(cancelled, "orders", cfg, state, p, err) != err {
						t.Fatal("overrode cancellation")
					}
					got := s.terminal(ctx, "orders", cfg, state, p, err)
					if policy == "stop" {
						if status.Code(got) != codes.Aborted || status.Convert(got).Message() != p.failure.reason {
							t.Fatal(got)
						}
					} else if got != waiting || !state.waitUntil.After(time.Now()) {
						t.Fatal(got, state.waitUntil)
					}
					w.Drain()
					if s.terminal(ctx, "orders", cfg, state, p, err) != err {
						t.Fatal("overrode drain")
					}
				})
			}
		}
	}
}

// The application survives a consumer replacement here. Its inbox is shared
// across owners, whereas the first owner's delivery token must be abandoned.
func TestEffectBeforeAck(t *testing.T) {
	const topic = "terminal-handoff"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	first, client := leaderServerWith(t, ctx, topic, "partition")
	record, reason := first.encode(topic, &pb.Event{Id: "once", Writer: "transfer/2", Payload: []byte{1}})
	if reason != "" {
		t.Fatal(reason)
	}
	check(t, first.producer.ProduceSync(ctx, record).FirstErr())
	group := first.cfg.Subscriptions["ledger"].Group
	before, leave := context.WithCancel(ctx)
	defer leave()
	sub, _, err := reopen(t, before, client, 1)
	check(t, err)
	delivered := m6Receive(t, sub, "once")
	inbox := map[[2]string]bool{}
	effects := 0
	apply := func(d *pb.Delivery) {
		key := [2]string{d.Event.Source, d.Event.Id}
		if !inbox[key] {
			inbox[key] = true
			effects++
		}
	}
	apply(delivered)
	leave() // Lose the acknowledgement after the effect.
	if at := committed(t, ctx, first.producer, topic, group, record.Partition); at > 0 {
		t.Fatal("premature commit", at)
	}
	second, other := serveLeader(t, first.cfg, ctx.Done())
	again, _, err := reopen(t, ctx, other, 1)
	check(t, err)
	repeated := m6Receive(t, again, "once")
	if string(delivered.Token) == string(repeated.Token) {
		t.Fatal("token survived reassignment")
	}
	apply(repeated)
	ack(t, again, repeated.Token, pb.Processing_PROCESSING_SUCCESS)
	drain(t, again)
	finish(t, again)
	if at := committed(t, ctx, second.producer, topic, group, record.Partition); at != 1 || effects != 1 {
		t.Fatal(at, effects)
	}
}

// Seed B at its last attempt, then interrupt A after delivery. Check what
// actually reaches a gRPC caller, including the trailer and wait gate.
func TestTerminalStream(t *testing.T) {
	for _, op := range []string{"commit", "quarantine"} {
		topic := "terminal-" + op
		for _, policy := range []string{"stop", "wait"} {
			t.Run(op+"/"+policy, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				seed, _ := leaderServerWith(t, ctx, topic, "none")
				cfg := seed.cfg
				group := topic + "-" + policy
				subCfg := Subscription{Topic: topic, Group: group, Ordering: "none", OnFailure: policy, MissingOffset: "earliest"}
				if op == "quarantine" {
					subCfg.QuarantineTopic = "terminal-target"
				}
				cfg.Subscriptions = map[string]Subscription{"ledger": subCfg}
				writer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
				check(t, err)
				defer writer.Close()
				if policy == "stop" {
					for part, id := range []string{"A", "B"} {
						r, reason := seed.encode(topic, &pb.Event{Id: id, Writer: "transfer/2", Payload: []byte{1}})
						if reason != "" {
							t.Fatal(reason)
						}
						r.Partition = int32(part)
						check(t, writer.ProduceSync(ctx, r).FirstErr())
					}
				}
				s, cl := serveLeader(t, cfg, ctx.Done())
				id, err := topicID(ctx, writer, topic)
				check(t, err)
				state := &recoveryState{topicID: id}
				state.carry(&kgo.Record{Partition: 1}, 2)
				s.recovery.Store("ledger", state)
				if op == "commit" {
					s.commit = func(_ *kgo.Client, _ context.Context, records ...*kgo.Record) error {
						if len(records) != 1 || records[0].Partition != 0 {
							t.Error("unsafe commit")
						}
						return context.DeadlineExceeded
					}
				}
				sub, _, err := reopen(t, ctx, cl, 2)
				check(t, err)
				frame, err := sub.Recv()
				check(t, err)
				var a, b *pb.Delivery
				for _, d := range frame.GetBatch().GetRecords() {
					if d.Event.Id == "A" {
						a = d
					} else if d.Event.Id == "B" {
						b = d
					}
				}
				if a == nil || b == nil || b.Attempt != 3 || a.Attempt != 1 {
					t.Fatalf("unexpected delivery %v", frame)
				}
				outcome := pb.Processing_PROCESSING_SUCCESS
				if op == "quarantine" {
					s.producer.Close()
					outcome = pb.Processing_PROCESSING_REJECT
				}
				results := &pb.Results{Records: []*pb.ProcessingResult{{Token: a.Token, Outcome: outcome}, {Token: b.Token, Outcome: pb.Processing_PROCESSING_RETRY}}}
				check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
				for {
					msg, e := sub.Recv()
					if e != nil {
						err = e
						break
					}
					if msg.GetDrain() == nil {
						t.Fatal("unexpected dispatch", msg)
					}
				}
				if policy == "stop" {
					token := sub.Trailer().Get("sidecar-token-bin")
					if status.Code(err) != codes.Aborted || len(token) != 1 || token[0] != string(b.Token) {
						t.Fatal("wrong terminal status or token", err)
					}
				} else {
					if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != status.Convert(waiting).Message() {
						t.Fatal(err)
					}
					_, _, err = reopen(t, ctx, cl, 2)
					if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != status.Convert(waiting).Message() {
						t.Fatal("wait bypassed", err)
					}
				}
				for part := range int32(2) {
					if at := committed(t, ctx, writer, topic, group, part); at > 0 {
						t.Fatal(part, at)
					}
				}
				if !exposed(s.metrics, `sidecar_events_total{binding="ledger",operation="`+op+`",result="uncertain"} 1`) {
					t.Error("uncertainty missing")
				}
			})
		}
	}
}

func TestRetryHistoryBound(t *testing.T) {
	var state recoveryState
	now := time.Now()
	state.started([16]byte{1}, now)
	for i := range 1000 {
		if !state.carry(&kgo.Record{Offset: int64(i)}, 1) {
			t.Fatal(i)
		}
	}
	state.started([16]byte{1}, now)
	if !state.carry(&kgo.Record{Offset: 999}, 2) || state.carry(&kgo.Record{Offset: 1000}, 1) || len(state.tried) != 1000 || state.tried[delivery.Position{}] != 1 || state.tried[delivery.Position{Offset: 999}] != 2 {
		t.Fatal("history lost or unbounded")
	}
	p, b := failingPage(t, 1)
	p.records[0].Partition = 1
	b.Records[0].Outcome = pb.Processing_PROCESSING_RETRY
	if err := (&server{}).resolve(t.Context(), "orders", Subscription{}, &state, p, b); status.Code(err) != codes.ResourceExhausted || interrupted(err) {
		t.Fatal("overflow must stop the stream", err)
	}
	if len(state.tried) != 1000 {
		t.Fatal("overflow erased history")
	}
	state.started([16]byte{2}, now)
	if len(state.tried) != 0 {
		t.Fatal("history survived replacement")
	}
}

func TestBreakerTopicIdentity(t *testing.T) {
	now := time.Now()
	for _, test := range []struct {
		id    byte
		delay time.Duration
		trip  bool
	}{{1, time.Second, true}, {2, time.Second, false}, {1, 10 * time.Second, false}} {
		var state recoveryState
		state.started([16]byte{1}, now)
		for i := range 4 {
			state.breaker.Fail(delivery.Position{Offset: int64(i)}, now)
		}
		later := now.Add(test.delay)
		state.started([16]byte{test.id}, later)
		if state.breaker.Fail(delivery.Position{Offset: 4}, later) != test.trip {
			t.Fatal(test)
		}
	}
}

func TestPublishRefusalOutcomes(t *testing.T) {
	s := &server{metrics: newTelemetry()}
	batch := &pb.Receipts{Records: []*pb.Receipt{{Outcome: pb.Publication_PUBLICATION_PUBLISHED}}}
	for _, cause := range []error{kerr.UnknownTopicOrPartition, kerr.TopicAuthorizationFailed, kerr.SaslAuthenticationFailed} {
		for _, partition := range []int32{-1, 0} {
			result, reason := outcome(&kgo.Record{Partition: partition}, cause)
			batch.Records = append(batch.Records, &pb.Receipt{Outcome: result, Reason: reason})
		}
	}
	if !s.recordReceipts("orders", "source", batch) {
		t.Fatal("missed batch failure")
	}
	for _, metric := range []string{
		`publish",result="published"} 1`, `publish",result="rejected"} 3`, `publish",result="unknown"} 3`, `publish_problem",result="refused"} 6`} {
		if !exposed(s.metrics, `sidecar_events_total{binding="orders",operation="`+metric) {
			t.Error(metric)
		}
	}
}
