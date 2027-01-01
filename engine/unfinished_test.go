package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// limited starts a sidecar with one second per page.
func limited(t *testing.T, ctx context.Context, sub Subscription) (*server, pb.EventServiceClient) {
	t.Helper()
	s, _ := leaderServerWith(t, ctx, sub.Topic, "partition")
	cfg := s.cfg
	cfg.PageSeconds = 1
	sub.Group, sub.MissingOffset = sub.Topic+"-limited", "earliest"
	cfg.Subscriptions = map[string]Subscription{"ledger": sub}
	return serveLeader(t, cfg, ctx.Done())
}

func raw(t *testing.T, ctx context.Context, s *server, records ...*kgo.Record) {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerBatchMaxBytes(8<<20))
	check(t, err)
	defer c.Close()
	check(t, c.ProduceSync(ctx, records...).FirstErr())
}

// An event that no stream finishes in time fails like any other. The attempts count
// across streams, and the events in other partitions do not hide it.
func TestUnfinishedEvent(t *testing.T) {
	t.Run("one page", func(t *testing.T) { testUnfinished(t, "leaders-unfinished", 500) })
	// Here some events come only after the repair, because a page has to finish first.
	t.Run("several pages", func(t *testing.T) { testUnfinished(t, "leaders-unfinished-pages", 20) })
}

func testUnfinished(t *testing.T, topic string, page int) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var out bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&out)
	defer log.SetOutput(previous)
	s, _ := limited(t, ctx, Subscription{Topic: topic, Ordering: "key"})
	cfg := s.cfg
	cfg.PollRecords = page
	s, cl := serveLeader(t, cfg, ctx.Done())
	fill(t, ctx, s, topic)
	done := map[string]int{}
	for attempt := uint32(1); attempt <= 3; attempt++ {
		sub, _, err := reopen(t, ctx, cl, 64)
		check(t, err)
		for {
			m, err := sub.Recv()
			if err != nil {
				want, text := codes.DeadlineExceeded, "poll processing expired"
				if attempt == 3 {
					want, text = codes.Aborted, "the event at partition 2 offset 3 was not finished within 1 seconds, 3 times"
				}
				if status.Code(err) != want || status.Convert(err).Message() != text {
					t.Fatal(attempt, err)
				}
				break
			}
			for _, d := range m.GetBatch().GetRecords() {
				if d.Event.Id == "2-3" {
					if d.Attempt != attempt {
						t.Fatalf("attempt %d instead of %d", d.Attempt, attempt)
					}
					continue
				}
				if d.Attempt != 1 {
					t.Fatal("an event that finished counts as failed", d)
				}
				done[d.Event.Id]++
				ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
			}
		}
		if blocked(s.metrics, "ledger") != (attempt == 3) {
			t.Fatal("wrong signal after attempt", attempt)
		}
	}
	for _, want := range []string{"event=handler_failed subscription=\"ledger\" partition=2 offset=3 attempt=1 reason=TIMEOUT",
		"attempt=2 reason=TIMEOUT", "attempt=3 reason=TIMEOUT", "event=record_blocked subscription=\"ledger\" partition=2 offset=3 attempts=3"} {
		if strings.Count(out.String(), want) != 1 {
			t.Errorf("want one %q in:\n%s", want, out.String())
		}
	}
	for i := range 10 {
		if id := fmt.Sprintf("2-%d", i); i != 3 && done[id] == 0 {
			t.Fatal("an event in the same page did not finish", id)
		}
	}
	// After a repair it has three attempts again. The six behind it in the partition
	// had finished, but could not be committed.
	seen, err := handle(t, ctx, cl, 7+39-len(done), func(string) bool { return false })
	check(t, err)
	repaired := false
	for _, a := range seen {
		done[a.id]++
		repaired = repaired || a.id == "2-3" && a.n == 1
	}
	if !repaired || len(done) != 40 {
		t.Fatal("wrong start after the repair", len(done), seen)
	}
}

// A failure counts however the stream ends. Otherwise the same event comes back
// without end, or the error names a healthy one.
func TestEveryFailureCounts(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	end := func(sub pb.EventService_SubscribeClient) error {
		for {
			if _, err := sub.Recv(); err != nil {
				return err
			}
		}
	}
	const reason = "the event at partition 0 offset 0 failed 3 times"

	// The second failure comes so late that the third attempt has to wait until after the limit.
	t.Run("just before the limit", func(t *testing.T) {
		const topic = "leaders-last-moment"
		s, cl := limited(t, ctx, Subscription{Topic: topic, Ordering: "partition"})
		r, _ := s.encode(topic, &pb.Event{Id: "1", Writer: "transfer/2", Payload: []byte{1}})
		raw(t, ctx, s, r)
		sub, _, err := reopen(t, ctx, cl, 1)
		check(t, err)
		d := m6Receive(t, sub, "1")
		late := time.After(920 * time.Millisecond)
		ack(t, sub, d.Token, pb.Processing_PROCESSING_RETRY)
		d = m6Receive(t, sub, "1")
		<-late
		ack(t, sub, d.Token, pb.Processing_PROCESSING_RETRY)
		if err := end(sub); d.Attempt != 2 || status.Code(err) != codes.DeadlineExceeded {
			t.Fatal(d.Attempt, err)
		}
		sub, _, err = reopen(t, ctx, cl, 1)
		check(t, err)
		if d = m6Receive(t, sub, "1"); d.Attempt != 3 {
			t.Fatal("a failure is forgotten, and this is attempt", d.Attempt)
		}
		ack(t, sub, d.Token, pb.Processing_PROCESSING_RETRY)
		if err := end(sub); status.Code(err) != codes.Aborted || status.Convert(err).Message() != reason {
			t.Fatal(err)
		}
		if !blocked(s.metrics, "ledger") {
			t.Fatal("no signal")
		}
	})

	// Two events at a time. The healthy ones are slow, and one of them is always the
	// oldest when the time is up.
	t.Run("between slow events", func(t *testing.T) {
		const topic = "leaders-slow-others"
		s, cl := limited(t, ctx, Subscription{Topic: topic, Ordering: "none"})
		var records []*kgo.Record
		for i := range 20 {
			r, _ := s.encode(topic, &pb.Event{Id: fmt.Sprint(i), Writer: "transfer/2", Payload: []byte{1}})
			records = append(records, r)
		}
		raw(t, ctx, s, records...)
		tries := 0
		for range 5 {
			sub, _, err := reopen(t, ctx, cl, 2)
			check(t, err)
			var sending sync.Mutex // a stream takes one message at a time
			answer := func(d *pb.Delivery, after time.Duration, outcome pb.Processing) {
				time.AfterFunc(after, func() {
					sending.Lock()
					defer sending.Unlock()
					_ = sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: &pb.Results{Records: []*pb.ProcessingResult{{Token: d.Token, Outcome: outcome}}}}})
				})
			}
			for {
				m, err := sub.Recv()
				if status.Code(err) == codes.Aborted {
					if status.Convert(err).Message() != reason || tries != 3 {
						t.Fatalf("after %d attempts: %v", tries, err)
					}
					return
				}
				if err != nil {
					break
				}
				for _, d := range m.GetBatch().GetRecords() {
					if d.Event.Id == "0" {
						tries++
						answer(d, 200*time.Millisecond, pb.Processing_PROCESSING_RETRY)
					} else {
						answer(d, 400*time.Millisecond, pb.Processing_PROCESSING_SUCCESS)
					}
				}
			}
		}
		t.Fatal("never stopped after", tries, "attempts")
	})
}

// One handler needs longer for everything together than a page allows. It gets
// further each time, so the subscription must not stop.
func TestSlowProgress(t *testing.T) {
	const topic = "leaders-progress"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := limited(t, ctx, Subscription{Topic: topic, Ordering: "none"})
	var records []*kgo.Record
	for i := range 10 {
		r, _ := s.encode(topic, &pb.Event{Id: fmt.Sprint(i), Writer: "transfer/2", Payload: []byte{1}})
		records = append(records, r)
	}
	raw(t, ctx, s, records...)
	done, streams := map[string]bool{}, 0
	for ; len(done) < 10; streams++ {
		sub, _, err := reopen(t, ctx, cl, 64)
		check(t, err)
		end := make(chan error, 1)
		queue := make(chan *pb.Delivery, 64)
		go func() {
			for {
				m, err := sub.Recv()
				if err != nil {
					end <- err
					return
				}
				for _, d := range m.GetBatch().GetRecords() {
					queue <- d
				}
			}
		}()
	stream:
		for len(done) < 10 {
			select {
			case err := <-end:
				if status.Code(err) != codes.DeadlineExceeded {
					t.Fatal(err)
				}
				break stream
			case d := <-queue:
				time.Sleep(300 * time.Millisecond)
				done[d.Event.Id] = true
				_ = sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: &pb.Results{Records: []*pb.ProcessingResult{{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS}}}}})
			}
		}
	}
	if streams < 3 || blocked(s.metrics, "ledger") {
		t.Fatal("the page never expired, or the signal is set", streams)
	}
	t.Logf("SLOW_PROGRESS_OK streams=%d", streams)
}

// A handler that never returns keeps the SDK from coming back.
func TestMissingApplication(t *testing.T) {
	const topic = "leaders-missing-app"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	defer func(d time.Duration) { absentAfter = d }(absentAfter)
	absentAfter = time.Second
	s, cl := limited(t, ctx, Subscription{Topic: topic, Ordering: "partition"})
	r, _ := s.encode(topic, &pb.Event{Id: "1", Writer: "transfer/2", Payload: []byte{1}})
	raw(t, ctx, s, r)
	sub, _, err := reopen(t, ctx, cl, 1)
	check(t, err)
	m6Receive(t, sub, "1")
	if err := ended(t, sub); status.Code(err) != codes.DeadlineExceeded {
		t.Fatal(err)
	}
	if blocked(s.metrics, "ledger") {
		t.Fatal("too early")
	}
	for began := time.Now(); !blocked(s.metrics, "ledger"); time.Sleep(20 * time.Millisecond) {
		if time.Since(began) > 3*time.Second {
			t.Fatal("nobody noticed")
		}
	}
	// It comes back after all.
	sub, _, err = reopen(t, ctx, cl, 1)
	check(t, err)
	d := m6Receive(t, sub, "1")
	if d.Attempt != 2 {
		t.Fatal("attempts forgotten", d.Attempt)
	}
	ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	drain(t, sub)
	finish(t, sub)
}

// A rejected event that cannot go to quarantine stops the subscription.
func TestQuarantineImpossible(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	const topic = "leaders-large-reject"
	s, cl := limited(t, ctx, Subscription{Topic: topic, Ordering: "none", QuarantineTopic: "leaders-quarantine"})
	r, reason := s.encode(topic, &pb.Event{Id: "1", Writer: "transfer/2", Payload: make([]byte, 800<<10)})
	if reason != "" {
		t.Fatal(reason)
	}
	raw(t, ctx, s, r)
	sub, _, err := reopen(t, ctx, cl, 1)
	check(t, err)
	ack(t, sub, m6Receive(t, sub, "1").Token, pb.Processing_PROCESSING_REJECT)
	_, err = sub.Recv()
	if status.Code(err) != codes.Aborted || status.Convert(err).Message() != "the event at partition 0 offset 0 was rejected, and it is too large for quarantine" {
		t.Fatal(err)
	}
	if !blocked(s.metrics, "ledger") {
		t.Fatal("no signal")
	}

	defer func(d time.Duration) { topicWait = d }(topicWait)
	topicWait = time.Second
	_, cl = limited(t, ctx, Subscription{Topic: topic, Ordering: "none", QuarantineTopic: "leaders-no-quarantine"})
	sub, _, err = reopen(t, ctx, cl, 1)
	check(t, err)
	m, err := sub.Recv()
	if err == nil {
		t.Fatal("an event came before the check was over", m)
	}
	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != `the quarantine topic cannot be used: Kafka has no topic "leaders-no-quarantine"` {
		t.Fatal(err)
	}
}

// The limit also applies to events of other applications, and the error names the place.
func TestTooLargeEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	event := func(size int) []byte { return append([]byte{0, 0, 0, 0, 42}, make([]byte, size)...) }
	for topic, r := range map[string]*kgo.Record{
		"leaders-too-large":       {Value: event(1 << 20)},
		"leaders-too-large-by-1":  {Value: event(1<<20 + 1)},
		"leaders-too-large-twice": {Value: event(2 << 20)},
		"leaders-too-large-key":   {Key: make([]byte, 1024), Value: event(1<<20 - 100)},
	} {
		s, cl := limited(t, ctx, Subscription{Topic: topic, Ordering: "partition"})
		r.Topic, r.Partition = topic, 1
		raw(t, ctx, s, r)
		_, err := handle(t, ctx, cl, 1, func(string) bool { return false })
		if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "the event at partition 1 offset 0 is larger than the limit of 1 MiB" {
			t.Fatal(topic, err)
		}
	}
}
