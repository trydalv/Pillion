package main

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// access runs a sidecar with its own user against the simulator of TestAccess. On
// the real broker of test.ps1 there is no sign-in, so only the admin's tests run.
func access(t *testing.T, ctx context.Context, user, password, topic, group string, options ...kgo.Opt) (*server, pb.EventServiceClient) {
	t.Helper()
	address, real := os.Getenv("ACCESS_SIMULATOR"), os.Getenv("M3_KAFKA") == "1" && user == "admin"
	if address == "" && !real {
		t.Skip("requires engine/simulator")
	}
	cfg := config(t)
	if !real {
		cfg.Broker = address
	}
	cfg.Destinations = map[string]string{"transfers": topic}
	cfg.Subscriptions = map[string]Subscription{"ledger": {Topic: topic, Group: group, Ordering: "partition", MissingOffset: "earliest"}}
	s, err := start(cfg, ctx.Done())
	check(t, err)
	if !real {
		s.producer.Close()
		s.kafka = append(s.kafka, kgo.SASL(plain.Auth{User: user, Pass: password}.AsMechanism()))
		s.kafka = append(s.kafka, options...)
		s.producer, err = newProducer(s.kafka)
		check(t, err)
	}
	t.Cleanup(s.producer.Close)
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	g := s.rpc()
	go g.Serve(l)
	t.Cleanup(g.Stop)
	return s, m6Client(t, l.Addr().String())
}

// send publishes one event and returns what the application is told about it.
func send(t *testing.T, ctx context.Context, cl pb.EventServiceClient, id string) *pb.Receipt {
	t.Helper()
	pub, err := cl.Publish(ctx)
	check(t, err)
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Open{Open: open("transfers")}}))
	_, err = pub.Recv()
	check(t, err)
	event := &pb.Event{Id: id, Writer: "transfer/2", Payload: []byte{1}}
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Batch{Batch: &pb.PublishBatch{Records: []*pb.Submission{{Attempt: 1, Event: event}}}}}))
	reply, err := pub.Recv()
	check(t, err)
	return reply.GetReceipts().GetRecords()[0]
}

// stopped opens a subscription and returns the error that ends it.
func stopped(t *testing.T, ctx context.Context, cl pb.EventServiceClient) error {
	t.Helper()
	sub := subscribe(t, ctx, cl, "ledger", 64)
	_, err := sub.Recv()
	check(t, err)
	_, err = sub.Recv()
	return err
}

// Without a check, a subscription to a missing topic is open and silent. Nothing
// may create the topic, although the broker would.
func TestMissingTopic(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	defer func(d time.Duration) { topicWait = d }(topicWait)
	topicWait = 2 * time.Second
	logged := logs(t)
	s, cl := access(t, ctx, "admin", "admin", "access-missing", "access-missing")
	began := time.Now()
	err := stopped(t, ctx, cl)
	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != `Kafka has no topic "access-missing"` || time.Since(began) < topicWait {
		t.Fatal(time.Since(began), err)
	}
	if r := send(t, ctx, cl, "lost"); r.Outcome != pb.Publication_PUBLICATION_REJECTED || r.Reason != "UNKNOWN_TOPIC" {
		t.Fatal(r)
	}
	if err := topicError(ctx, s.producer, "access-missing"); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatal("the topic exists now", err)
	}
	other := subscribe(t, ctx, cl, "unknown", 1)
	if _, err := other.Recv(); status.Code(err) != codes.PermissionDenied || status.Convert(err).Message() != `the sidecar has no subscription named "unknown"` {
		t.Fatal(err)
	}
	for _, line := range []string{
		`event=subscription_stopped subscription="ledger" code=FailedPrecondition reason="Kafka has no topic`,
		`event=subscription_stopped subscription="unknown" code=PermissionDenied`,
		`event=publish_refused destination="transfers" topic="access-missing" reason=UNKNOWN_TOPIC events=1`,
	} {
		if !strings.Contains(logged(), line) {
			t.Errorf("not in the log: %s", line)
		}
	}
	if !blocked(s.metrics, "ledger") {
		t.Error("no signal for the stopped subscription")
	}
	if !exposed(s.metrics, `sidecar_events_total{binding="transfers",operation="publish_problem",result="refused"} 1`) {
		t.Error("the refused event is not counted")
	}
	t.Logf("MISSING_TOPIC_OK stopped_ms=%d", time.Since(began).Milliseconds())
}

// logs returns a function that reads what the sidecar has logged so far.
func logs(t *testing.T) func() string {
	var mu sync.Mutex
	var out strings.Builder
	previous := log.Writer()
	log.SetOutput(writer(func(b []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return out.Write(b)
	}))
	t.Cleanup(func() { log.SetOutput(previous) })
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		return out.String()
	}
}

type writer func([]byte) (int, error)

func (w writer) Write(b []byte) (int, error) { return w(b) }

// While Kafka cannot be reached, nobody knows whether the topic exists.
func TestOutageHidesNoTopic(t *testing.T) {
	defer func(d time.Duration) { topicWait = d }(topicWait)
	topicWait = 50 * time.Millisecond
	answers := []error{kerr.UnknownTopicOrPartition, errors.New("connection refused"), kerr.UnknownTopicOrPartition, nil}
	id, err := awaitTopic(t.Context(), "ledger", "orders", func() ([16]byte, error) {
		answer := answers[0]
		answers = answers[1:]
		return [16]byte{1}, answer
	})
	if err != nil || len(answers) != 0 || id != [16]byte{1} {
		t.Fatal(err, len(answers), id)
	}
}

// The Kafka client never says that it cannot reach Kafka.
func TestUnreachableKafkaIsLogged(t *testing.T) {
	defer func(d time.Duration) { topicWait = d }(topicWait)
	topicWait = 20 * time.Millisecond
	var out bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&out)
	defer log.SetOutput(previous)
	asked := 0
	_, err := awaitTopic(t.Context(), "ledger", "orders", func() (id [16]byte, err error) {
		if asked++; asked == 10 {
			return id, nil
		}
		return id, errors.New("dial tcp 10.1.2.3:9092: connection refused")
	})
	check(t, err)
	if got := out.String(); strings.Count(got, `event=kafka_unreachable subscription="ledger" reason=CONNECTION seconds=0`) != 1 || strings.Contains(got, "10.1.2.3") {
		t.Fatalf("want one line without an address:\n%s", got)
	}
}

// An open stream proves nothing while Kafka cannot be reached.
func TestSignalStaysWithoutKafka(t *testing.T) {
	defer func(d time.Duration) { steadyAfter = d }(steadyAfter)
	steadyAfter = 50 * time.Millisecond
	cfg := config(t)
	cfg.Broker = "127.0.0.1:1" // nobody answers there
	s, cl := serveLeader(t, cfg, t.Context().Done())
	state := &recoveryState{}
	state.block(s.metrics, "ledger", time.Now())
	s.recovery.Store("ledger", state)
	_, _, err := reopen(t, t.Context(), cl, 1)
	check(t, err)
	time.Sleep(10 * steadyAfter)
	if !blocked(s.metrics, "ledger") {
		t.Fatal("the signal cleared without Kafka")
	}
}

func TestRolloutSharedOutage(t *testing.T) {
	if os.Getenv("ACCESS_SIMULATOR") == "" {
		t.Skip("requires the local SASL simulator")
	}
	// Disconnect the established worker and hold all new dials from both
	// processes. The health probes use independent loopback connections.
	var mu sync.Mutex
	var offline bool
	var connections []net.Conn
	dial := kgo.Dialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
		mu.Lock()
		defer mu.Unlock()
		if offline {
			return nil, errors.New("simulated broker interruption")
		}
		conn, err := new(net.Dialer).DialContext(ctx, network, addr)
		if err == nil {
			connections = append(connections, conn)
		}
		return conn, err
	})
	const topic = "access-rollout"
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	a, ca := access(t, ctx, "admin", "admin", topic, "shared-outage", dial)
	first := subscribe(t, ctx, ca, "ledger", 1)
	_, err := first.Recv()
	check(t, err)
	expectRollout(t, a, true)
	mu.Lock()
	offline = true
	for _, conn := range connections {
		conn.Close()
	}
	mu.Unlock()
	b, cb := access(t, ctx, "admin", "admin", topic, "shared-outage", dial)
	second := subscribe(t, ctx, cb, "ledger", 1)
	_, err = second.Recv()
	check(t, err)
	for _, worker := range []*server{a, b} {
		wait, stop := context.WithTimeout(ctx, 500*time.Millisecond)
		_, err := topicID(wait, worker.producer, topic)
		stop()
		if err == nil {
			t.Fatal("broker reachable during outage")
		}
	}
	// The incumbent retains admission during a short outage. Opening a
	// stream alone cannot promote the candidate. Both processes stay up.
	expectRollout(t, a, true)
	expectRollout(t, b, false)
	mu.Lock()
	offline = false
	mu.Unlock()
	expectRollout(t, b, true)
	expectRollout(t, a, true)
	drain(t, second)
	finish(t, second)
	drain(t, first)
	finish(t, first)
}

func TestRolloutQuietGroup(t *testing.T) {
	if os.Getenv("ACCESS_SIMULATOR") == "" {
		t.Skip("requires the one-partition simulator fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	// The second member cannot own a partition. Neither needs an event.
	a, ca := access(t, ctx, "admin", "admin", "access-rollout", "rollout-group")
	b, cb := access(t, ctx, "admin", "admin", "access-rollout", "rollout-group")
	first := subscribe(t, ctx, ca, "ledger", 1)
	_, err := first.Recv()
	check(t, err)
	expectRollout(t, a, true)
	second := subscribe(t, ctx, cb, "ledger", 1)
	_, err = second.Recv()
	check(t, err)
	expectRollout(t, b, true)
	expectRollout(t, a, true)
	drain(t, second)
	finish(t, second)
	expectRollout(t, b, false)
	drain(t, first)
	finish(t, first)
	expectRollout(t, a, false)
}

// A topic that appears in time is used without a restart.
func TestLateTopic(t *testing.T) {
	const topic = "access-late"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, cl := access(t, ctx, "admin", "admin", topic, topic)
	defer func(d time.Duration) { steadyAfter = d }(steadyAfter)
	steadyAfter = 1500 * time.Millisecond // longer than the pause between two checks
	state := &recoveryState{}
	state.block(s.metrics, "ledger", time.Now())
	s.recovery.Store("ledger", state)
	sub := subscribe(t, ctx, cl, "ledger", 64)
	_, err := sub.Recv()
	check(t, err)
	time.Sleep(2 * time.Second)
	expectRollout(t, s, false)
	began := time.Now()
	worked := make(chan time.Duration, 1)
	go func() {
		for blocked(s.metrics, "ledger") && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		worked <- time.Since(began)
	}()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
	created, err := req.RequestWith(ctx, s.producer)
	check(t, err)
	check(t, kerr.ErrorForCode(created.Topics[0].ErrorCode))
	if r := send(t, ctx, cl, "first"); r.Outcome != pb.Publication_PUBLICATION_PUBLISHED {
		t.Fatal(r)
	}
	ack(t, sub, m6Receive(t, sub, "first").Token, pb.Processing_PROCESSING_SUCCESS)
	expectRollout(t, s, true)
	// The time before the topic existed proves nothing.
	if got := <-worked; got < steadyAfter || ctx.Err() != nil {
		t.Fatalf("the signal cleared %v after the topic was created", got)
	}
	drain(t, sub)
	finish(t, sub)
}

// The mock cluster has a fixed test login. Replace the client twice while a
// record waits, first with unusable settings and then the correct settings.
func TestBacklogAfterCredentialChange(t *testing.T) {
	if os.Getenv("ACCESS_SIMULATOR") == "" {
		t.Skip("requires the local SASL simulator")
	}
	const topic, group = "access-backlog", "access-backlog"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	writer, cl := access(t, ctx, "admin", "admin", topic, group)
	if r := send(t, ctx, cl, "queued"); r.Outcome != pb.Publication_PUBLICATION_PUBLISHED {
		t.Fatal(r)
	}
	_, old := access(t, ctx, "admin", "expired", topic, group)
	if err := stopped(t, ctx, old); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}
	if at := committed(t, ctx, writer.producer, topic, group, 0); at > 0 {
		t.Fatal("advanced during outage", at)
	}
	_, current := access(t, ctx, "admin", "admin", topic, group)
	sub, _, err := reopen(t, ctx, current, 1)
	check(t, err)
	d := m6Receive(t, sub, "queued")
	ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
	drain(t, sub)
	finish(t, sub)
	if at := committed(t, ctx, writer.producer, topic, group, 0); at != 1 {
		t.Fatal("backlog remains", at)
	}
}

func TestAccessDenied(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	const topicDenied, groupDenied = "Kafka does not allow the sidecar to read the topic", "Kafka does not allow the sidecar to use the consumer group"
	for _, tc := range []struct {
		name, password, topic, group string
		code                         codes.Code
		message                      string
		outcome                      pb.Publication
		reason                       string
	}{
		{"hidden topic", "limited", "access-hidden", "access-group", codes.PermissionDenied, topicDenied, pb.Publication_PUBLICATION_REJECTED, "NOT_AUTHORIZED"},
		{"topic without access", "limited", "access-seen", "access-group", codes.PermissionDenied, topicDenied, pb.Publication_PUBLICATION_UNKNOWN, "NOT_AUTHORIZED"},
		{"group", "limited", "access-open", "access-other", codes.PermissionDenied, groupDenied, pb.Publication_PUBLICATION_PUBLISHED, ""},
		{"password", "wrong", "access-open", "access-group", codes.Unauthenticated, "Kafka does not accept the credentials of the sidecar", pb.Publication_PUBLICATION_REJECTED, "NOT_AUTHENTICATED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, cl := access(t, ctx, "limited", tc.password, tc.topic, tc.group)
			began := time.Now()
			err := stopped(t, ctx, cl)
			expectRollout(t, s, false)
			if status.Code(err) != tc.code || status.Convert(err).Message() != tc.message {
				t.Errorf("after %v: %v", time.Since(began), err)
			}
			if r := send(t, ctx, cl, "event"); r.Outcome != tc.outcome || r.Reason != tc.reason {
				t.Errorf("receipt %v %q", r.Outcome, r.Reason)
			}
		})
	}
}

func TestPreflightTopics(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, _ := access(t, ctx, "limited", "limited", "access-open", "access-group")
	check(t, checkTopics(ctx, s.producer, s.cfg))
	s.cfg.Destinations = map[string]string{"a": "access-hidden", "b": "access-open"}
	s.cfg.Subscriptions = map[string]Subscription{"c": {Topic: "access-seen", QuarantineTopic: "access-quarantine"}}
	err := checkTopics(ctx, s.producer, s.cfg)
	if err == nil || err.Error() != `topics that cannot be used: "access-hidden": TOPIC_AUTHORIZATION_FAILED, "access-quarantine": TOPIC_AUTHORIZATION_FAILED` {
		t.Fatal(err)
	}
}

func TestEndedLog(t *testing.T) {
	var out bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&out)
	defer log.SetOutput(previous)
	start := time.Unix(1000, 0)
	var state recoveryState
	lost := status.Error(codes.Unavailable, "fetch failed")
	state.ended(nil, "orders", nil, false, start)
	state.ended(nil, "orders", context.Canceled, true, start)
	state.ended(nil, "orders", waiting, false, start)
	for i := range 90 {
		state.ended(nil, "orders", lost, false, start.Add(time.Duration(i)*time.Second))
	}
	state.ended(nil, "orders", status.Error(codes.DeadlineExceeded, "poll processing expired"), false, start.Add(90*time.Second))
	state.ended(nil, "orders", status.Error(codes.FailedPrecondition, `Kafka has no topic "a"`), false, start)
	want := `event=subscription_closed subscription="orders" reason=drained
event=subscription_closed subscription="orders" reason=application_left
event=subscription_interrupted subscription="orders" reason="fetch failed"
event=subscription_interrupted subscription="orders" reason="fetch failed"
event=subscription_interrupted subscription="orders" reason="poll processing expired"
event=subscription_stopped subscription="orders" code=FailedPrecondition reason="Kafka has no topic \"a\""
`
	var got strings.Builder
	for line := range strings.Lines(out.String()) {
		got.WriteString(line[strings.Index(line, "event="):])
	}
	if got.String() != want {
		t.Fatalf("got\n%s", got.String())
	}
}
