package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestEveryAttemptIsLogged(t *testing.T) {
	var out bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&out)
	defer log.SetOutput(previous)
	s, state := &server{metrics: newTelemetry()}, &recoveryState{}
	p, b := failingPage(t, 1)
	now := time.Now()
	for _, reason := range []string{"SQLException", "", "customer 17 not found"} {
		b.Records[0].Outcome, b.Records[0].Reason = pb.Processing_PROCESSING_RETRY, reason
		check(t, s.resolve(context.Background(), "orders", Subscription{Ordering: "none"}, state, p, b))
		now = now.Add(time.Second)
		sent, err := p.Next(now, 1)
		check(t, err)
		if len(sent) > 0 {
			b.Records[0].Token = []byte(sent[0].Token)
		}
	}
	for _, want := range []string{
		`event=handler_failed subscription="orders" partition=0 offset=0 attempt=1 reason=SQLException`,
		`event=handler_failed subscription="orders" partition=0 offset=0 attempt=2 reason=NONE`,
		`event=handler_failed subscription="orders" partition=0 offset=0 attempt=3 reason=OTHER`,
		`event=record_blocked subscription="orders" partition=0 offset=0 attempts=3`,
	} {
		if strings.Count(out.String(), want) != 1 {
			t.Errorf("want one %q in:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "customer") {
		t.Error("free text in the log")
	}
	if !p.Stalled() || p.failure.reason != "the event at partition 0 offset 0 failed 3 times" {
		t.Error("wrong outcome", p.failure)
	}
}

func TestAttemptLogLimit(t *testing.T) {
	var out bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&out)
	defer log.SetOutput(previous)
	var state recoveryState
	start := time.Unix(1000, 0)
	for i := range 100 {
		state.failed("orders", &kgo.Record{Offset: int64(i)}, decision{tries: 1}, start.Add(time.Duration(i)*time.Millisecond))
	}
	if n := strings.Count(out.String(), "event=handler_failed "); n != 30 || strings.Count(out.String(), "event=handler_failed_more ") != 1 {
		t.Fatalf("%d lines:\n%s", n, out.String())
	}
	out.Reset()
	state.failed("orders", &kgo.Record{}, decision{tries: 1}, start.Add(11*time.Second))
	if strings.Count(out.String(), "event=handler_failed ") != 1 {
		t.Fatal("silent after the limit")
	}
}

// blocked reads the signal as a scraper sees it.
func blocked(m *telemetry, binding string) bool {
	return exposed(m, fmt.Sprintf("sidecar_subscription_blocked{binding=%q} 1", binding))
}

// exposed looks for a line in what Prometheus would collect.
func exposed(m *telemetry, line string) bool {
	w := httptest.NewRecorder()
	m.handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	return strings.Contains(w.Body.String(), line+"\n")
}

func TestBlockedSignal(t *testing.T) {
	m, state, start := newTelemetry(), &recoveryState{}, time.Unix(1000, 0)
	state.recovered(m, "orders", start)
	state.block(m, "orders", start)
	state.recovered(m, "orders", start.Add(59*time.Second))
	if !blocked(m, "orders") {
		t.Fatal("cleared too early")
	}
	state.block(m, "orders", start.Add(59*time.Second))
	state.recovered(m, "orders", start.Add(100*time.Second))
	if !blocked(m, "orders") {
		t.Fatal("a new failure must keep the signal")
	}
	state.recovered(m, "orders", start.Add(119*time.Second))
	if !blocked(m, "orders") {
		t.Fatal("cleared without a committed page")
	}
	state.progress = true
	state.recovered(m, "orders", start.Add(119*time.Second))
	if blocked(m, "orders") {
		t.Fatal("never cleared")
	}
}

type attempt struct {
	id    string
	n     uint32
	token string
}

// reopen waits until the previous consumer has left its group, as the SDK does.
func reopen(t *testing.T, ctx context.Context, cl pb.EventServiceClient, credit uint32) (pb.EventService_SubscribeClient, *pb.SubscribeResponse, error) {
	t.Helper()
	for {
		sub := subscribe(t, ctx, cl, "ledger", credit)
		opened, err := sub.Recv()
		if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "previous subscription closing" {
			return sub, opened, err
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// handle answers every event at once until the stream ends or the wanted events
// have succeeded. It returns the attempts in the order they arrived.
func handle(t *testing.T, ctx context.Context, cl pb.EventServiceClient, want int, fails func(id string) bool) ([]attempt, error) {
	t.Helper()
	sub, opened, err := reopen(t, ctx, cl, 64)
	if err != nil {
		return nil, err
	}
	if opened.GetOpened().GetMaxAttempts() != 3 {
		t.Fatal("attempts not announced", opened)
	}
	var seen []attempt
	done := map[string]bool{}
	for {
		m, err := sub.Recv()
		if err != nil {
			if token := sub.Trailer()["sidecar-token-bin"]; len(token) > 0 {
				seen = append(seen, attempt{token: token[0]}) // the event that ended the stream
			}
			return seen, err
		}
		if m.GetDrained() != nil {
			return seen, nil
		}
		results := &pb.Results{}
		for _, d := range m.GetBatch().GetRecords() {
			seen = append(seen, attempt{d.Event.Id, d.Attempt, string(d.Token)})
			r := &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS}
			if fails(d.Event.Id) {
				r.Outcome, r.Reason = pb.Processing_PROCESSING_RETRY, "SQLException"
			} else {
				done[d.Event.Id] = true
			}
			results.Records = append(results.Records, r)
		}
		if len(results.Records) > 0 {
			check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
			if len(done) == want {
				drain(t, sub)
				want = -1
			}
		}
	}
}

func committed(t *testing.T, ctx context.Context, c *kgo.Client, topic, group string, partition int32) int64 {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: []int32{partition}}}
	resp, err := req.RequestWith(ctx, c)
	check(t, err)
	return resp.Topics[0].Partitions[0].Offset
}

// repaired reads everything that is still uncommitted, and nothing else. The first
// page need not have held events of every partition.
func repaired(t *testing.T, ctx context.Context, s *server, cl pb.EventServiceClient, topic, group string) []attempt {
	t.Helper()
	from, left := map[string]int64{}, 0
	for p := range int32(4) {
		at := max(0, committed(t, ctx, s.producer, topic, group, p))
		from[fmt.Sprint(p)] = at
		left += int(10 - at)
	}
	seen, err := handle(t, ctx, cl, left, func(string) bool { return false })
	check(t, err)
	for _, a := range seen {
		if int64(a.id[2]-'0') < from[a.id[:1]] {
			t.Fatalf("%s came again although it was committed", a.id)
		}
	}
	for p := range int32(4) {
		if at := committed(t, ctx, s.producer, topic, group, p); len(seen) != left || at != 10 {
			t.Fatalf("%d of %d events after the repair, partition %d at %d", len(seen), left, p, at)
		}
	}
	return seen
}

// Four partitions with ten events each. The events with even numbers share a key.
func failures(t *testing.T, ctx context.Context, topic, ordering, onFailure string) (*server, pb.EventServiceClient, string) {
	t.Helper()
	s, _ := leaderServerWith(t, ctx, topic, ordering)
	cfg := s.cfg
	group := topic + "-" + ordering + onFailure
	cfg.Subscriptions = map[string]Subscription{"ledger": {Topic: topic, Group: group, Ordering: ordering, MissingOffset: "earliest", OnFailure: onFailure}}
	s, cl := serveLeader(t, cfg, ctx.Done())
	return s, cl, group
}
func fill(t *testing.T, ctx context.Context, s *server, topic string) {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(s.cfg.Broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(t, err)
	defer c.Close()
	for p := range int32(4) {
		for i := range 10 {
			key := "even"
			if i%2 == 1 {
				key = fmt.Sprint(i)
			}
			r, reason := s.encode(topic, &pb.Event{Id: fmt.Sprintf("%d-%d", p, i), Key: []byte(key), Writer: "transfer/2", Payload: []byte{1}})
			if reason != "" {
				t.Fatal(reason)
			}
			r.Partition = p
			check(t, c.ProduceSync(ctx, r).FirstErr())
		}
	}
}

// When everything fails, no event gets more than three attempts, and the stream
// ends at once instead of pausing. Nothing is lost.
func TestOutageStops(t *testing.T) {
	const topic = "leaders-outage"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for i, ordering := range []string{"none", "key", "partition"} {
		s, cl, group := failures(t, ctx, topic, ordering, "")
		if i == 0 {
			fill(t, ctx, s, topic)
		}
		var began time.Time
		seen, err := handle(t, ctx, cl, 40, func(string) bool {
			if began.IsZero() {
				began = time.Now()
			}
			return true
		})
		took := time.Since(began)
		if status.Code(err) != codes.Aborted || !strings.HasSuffix(status.Convert(err).Message(), "failed 3 times") {
			t.Fatal(ordering, err)
		}
		end := seen[len(seen)-1].token
		seen = seen[:len(seen)-1]
		if !slices.ContainsFunc(seen, func(a attempt) bool { return a.token == end && a.n == 3 }) {
			t.Fatal(ordering, "the error does not name the event")
		}
		next, last := map[string]uint32{}, uint32(0)
		for _, a := range seen {
			next[a.id]++
			last = max(last, a.n)
			if a.n != next[a.id] {
				t.Fatalf("%s: event %s came as attempt %d, expected %d", ordering, a.id, a.n, next[a.id])
			}
		}
		if last != 3 || took > 2*time.Second {
			t.Fatalf("%s: %d attempts in %v", ordering, last, took)
		}
		for p := range int32(4) {
			if at := committed(t, ctx, s.producer, topic, group, p); at > 0 {
				t.Fatalf("%s: committed %d without a success", ordering, at)
			}
		}
		if !blocked(s.metrics, "ledger") {
			t.Fatal("no signal")
		}
		// No pause. The next stream gets everything.
		if again := repaired(t, ctx, s, cl, topic, group); len(again) != 40 {
			t.Fatalf("%s: %d events after the outage", ordering, len(again))
		}
		t.Logf("OUTAGE_OK ordering=%s attempts=%d stopped_ms=%d", ordering, len(seen), took.Milliseconds())
	}
}

// One bad event. The rest of the page finishes and is committed as far as
// possible, so that little comes again.
func TestOneFailureCommitsTheRest(t *testing.T) {
	const topic = "leaders-one-failure"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for i, ordering := range []string{"none", "key", "partition"} {
		s, cl, group := failures(t, ctx, topic, ordering, "stop")
		if i == 0 {
			fill(t, ctx, s, topic)
		}
		seen, err := handle(t, ctx, cl, 40, func(id string) bool { return id == "2-4" })
		end := seen[len(seen)-1].token
		if !slices.ContainsFunc(seen, func(a attempt) bool { return a == attempt{"2-4", 3, end} }) {
			t.Fatal(ordering, "the error does not name the event")
		}
		if status.Code(err) != codes.Aborted || status.Convert(err).Message() != "the event at partition 2 offset 4 failed 3 times" {
			t.Fatal(ordering, err)
		}
		if at := committed(t, ctx, s.producer, topic, group, 2); at != 4 {
			t.Fatalf("%s: committed %d in the failed partition", ordering, at)
		}
		again := repaired(t, ctx, s, cl, topic, group)
		if !slices.ContainsFunc(again, func(a attempt) bool { return a.id == "2-4" }) {
			t.Fatalf("%s: the failed event is missing in %v", ordering, again)
		}
		t.Logf("ONE_FAILURE_OK ordering=%s again=%d", ordering, len(again))
	}
}

// The application asks to stop while an event fails for the last time. That is
// still a normal stop, and the event is not committed.
func TestStopDuringFailure(t *testing.T) {
	const topic = "leaders-stop-failure"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for i, onFailure := range []string{"stop", "wait"} {
		s, cl, group := failures(t, ctx, topic, "partition", onFailure)
		if i == 0 {
			fill(t, ctx, s, topic)
		}
		sub := subscribe(t, ctx, cl, "ledger", 64)
		m, err := sub.Recv()
		check(t, err)
		stopped := false
		for m.GetDrained() == nil {
			results := &pb.Results{}
			for _, d := range m.GetBatch().GetRecords() {
				r := &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS}
				if d.Event.Id == "2-4" {
					r.Outcome = pb.Processing_PROCESSING_RETRY
					stopped = d.Attempt == 3
				}
				results.Records = append(results.Records, r)
			}
			if stopped {
				drain(t, sub)
			}
			if len(results.Records) > 0 {
				check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
			}
			m, err = sub.Recv()
			check(t, err)
		}
		if at := committed(t, ctx, s.producer, topic, group, 2); !stopped || at != 4 {
			t.Fatalf("%s: committed %d in the failed partition", onFailure, at)
		}
		t.Logf("STOP_DURING_FAILURE_OK setting=%s", onFailure)
	}
}

// Another handler of the same page does not finish in time. The stream still ends
// because of the failed event. Otherwise the SDK would reconnect and try it again.
func TestSlowHandlerDuringFailure(t *testing.T) {
	const topic = "leaders-slow-failure"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, _, _ := failures(t, ctx, topic, "none", "")
	fill(t, ctx, s, topic)
	cfg := s.cfg
	cfg.PageSeconds = 2
	s, cl := serveLeader(t, cfg, ctx.Done())
	sub := subscribe(t, ctx, cl, "ledger", 64)
	_, err := sub.Recv()
	check(t, err)
	began, slow, tries := time.Now(), "", 0
	for {
		m, err := sub.Recv()
		if err != nil {
			if status.Code(err) != codes.Aborted || tries != 3 || time.Since(began) < cfg.deadline() {
				t.Fatalf("%v after %d attempts and %v", err, tries, time.Since(began))
			}
			break
		}
		results := &pb.Results{}
		for _, d := range m.GetBatch().GetRecords() {
			r := &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_SUCCESS}
			switch {
			case slow == "" || slow == d.Event.Id:
				slow = d.Event.Id // never answered
				continue
			case tries == 0 || d.Attempt > 1:
				r.Outcome = pb.Processing_PROCESSING_RETRY
				tries++
			}
			results.Records = append(results.Records, r)
		}
		if len(results.Records) > 0 {
			check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
		}
	}
	t.Logf("SLOW_DURING_FAILURE_OK ended_ms=%d", time.Since(began).Milliseconds())
}

// With "wait", the same event comes back after the pause, and the application
// sees only a reconnect.
func TestFailureWaits(t *testing.T) {
	const topic = "leaders-wait"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	defer func(d time.Duration) { failureWait = d }(failureWait)
	failureWait = 2 * time.Second
	s, cl, group := failures(t, ctx, topic, "key", "wait")
	fill(t, ctx, s, topic)
	for round := range 2 {
		seen, err := handle(t, ctx, cl, 40, func(id string) bool { return id == "2-4" })
		stopped := time.Now()
		if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "waiting after failed attempts" {
			t.Fatal(err)
		}
		if n := len(slices.DeleteFunc(seen, func(a attempt) bool { return a.id != "2-4" })); n != 3 {
			t.Fatalf("round %d: %d attempts", round, n)
		}
		for refused := 0; ; refused++ {
			sub := subscribe(t, ctx, cl, "ledger", 0)
			if _, err := sub.Recv(); err == nil {
				if waited := time.Since(stopped); waited < failureWait-100*time.Millisecond || refused == 0 {
					t.Fatalf("opened again after %v", waited)
				}
				drain(t, sub)
				finish(t, sub)
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if at := committed(t, ctx, s.producer, topic, group, 2); at != 4 {
		t.Fatalf("committed %d in the failed partition", at)
	}
	again := repaired(t, ctx, s, cl, topic, group)
	if !slices.ContainsFunc(again, func(a attempt) bool { return a.id == "2-4" }) {
		t.Fatalf("the failed event is missing in %v", again)
	}
	// The signal clears once a stream has worked for a while. The time since the
	// failure proves nothing.
	defer func(d time.Duration) { steadyAfter = d }(steadyAfter)
	steadyAfter = time.Second
	time.Sleep(steadyAfter)
	if !blocked(s.metrics, "ledger") {
		t.Fatal("no signal")
	}
	began := time.Now()
	sub, _, err := reopen(t, ctx, cl, 1)
	check(t, err)
	for ; blocked(s.metrics, "ledger"); time.Sleep(50 * time.Millisecond) {
		if time.Since(began) > 5*time.Second {
			t.Fatal("the signal never clears")
		}
	}
	if worked := time.Since(began); worked < steadyAfter {
		t.Fatalf("the signal cleared after %v", worked)
	}
	drain(t, sub)
	finish(t, sub)
	t.Logf("WAIT_OK again=%d", len(again))
}
