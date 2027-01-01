package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const m6Source = "m6-events"
const m6DLQ = "m6-quarantine"
const m6Replay = "m6-target"

func m6Config(t *testing.T) Config {
	c := config(t)
	c.Broker = "broker2:29092"
	if host := os.Getenv("M6_SIMULATOR"); host != "" {
		name, _, err := net.SplitHostPort(host)
		if err != nil || !net.ParseIP(name).IsLoopback() {
			t.Fatal("simulator must be loopback")
		}
		c.Broker = host
	}
	c.Destinations = map[string]string{"transfers": m6Source}
	c.Subscriptions = map[string]Subscription{
		"recovery": {Topic: m6Source, Group: "m6-worker", Ordering: "none", QuarantineTopic: m6DLQ, MissingOffset: "earliest", OnFailure: "wait"},
		"ordered":  {Topic: m6Source, Group: "m6-ordered", Ordering: "partition", MissingOffset: "earliest"},
		"new":      {Topic: m6Source, Group: "m6-uninitialized", Ordering: "partition", MissingOffset: "stop"},
	}
	return c
}
func m6Client(t *testing.T, address string) pb.EventServiceClient {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(t, err)
	t.Cleanup(func() { conn.Close() })
	return pb.NewEventServiceClient(conn)
}
func m6Open(t *testing.T, ctx context.Context, cl pb.EventServiceClient, capacity uint32) pb.EventService_SubscribeClient {
	t.Helper()
	sub := subscribe(t, ctx, cl, "recovery", capacity)
	reply, err := sub.Recv()
	check(t, err)
	if reply.GetOpened() == nil {
		t.Fatal("no session")
	}
	return sub
}
func m6Receive(t *testing.T, sub pb.EventService_SubscribeClient, id string) *pb.Delivery {
	t.Helper()
	reply, err := sub.Recv()
	check(t, err)
	records := reply.GetBatch().GetRecords()
	if len(records) != 1 || records[0].Event.Id != id {
		t.Fatalf("expected single event %s", id)
	}
	return records[0]
}

// An exclusive marker is the synthetic business effect. Never use a check
// followed by a separate write to deduplicate concurrent handlers.
func m6Effect(t *testing.T, path string) bool {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if errors.Is(err, os.ErrExist) {
		return false
	}
	check(t, err)
	check(t, f.Close())
	return true
}
func killAt(t *testing.T, marker string) {
	check(t, os.WriteFile(marker, []byte("ready"), 0600))
	proc, err := os.FindProcess(os.Getpid())
	check(t, err)
	check(t, proc.Kill())
	select {}
}

// This test-only helper runs in a separate Linux process. No crash switch
// exists in the sidecar executable.
func TestM6Child(t *testing.T) {
	role := os.Getenv("M6_CHILD")
	if role == "" || os.Getenv("M6_RUN") != "1" {
		t.Skip("subprocess only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	dir := os.Getenv("M6_SCRATCH")
	if role == "app" {
		sub := m6Open(t, ctx, m6Client(t, os.Getenv("M6_ADDRESS")), 1)
		m6Receive(t, sub, "0")
		if !m6Effect(t, filepath.Join(dir, "effect")) {
			t.Fatal("preexisting effect")
		}
		killAt(t, filepath.Join(dir, "app-killed"))
	}
	s, err := start(m6Config(t), ctx.Done())
	check(t, err)
	defer s.producer.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	s.commit = func(c *kgo.Client, ctx context.Context, rs ...*kgo.Record) error {
		if len(rs) == 1 && strconv.FormatInt(rs[0].Offset, 10) == role {
			killAt(t, filepath.Join(dir, role+"-killed"))
		}
		return c.CommitRecords(ctx, rs...)
	}
	g := s.rpc()
	defer g.Stop()
	check(t, os.WriteFile(filepath.Join(dir, role+"-address"), []byte(l.Addr().String()), 0600))
	check(t, g.Serve(l))
}

func child(t *testing.T, ctx context.Context, dir, role, address string) *exec.Cmd {
	bin, err := os.Executable()
	check(t, err)
	cmd := exec.CommandContext(ctx, bin, "-test.run=^TestM6Child$", "-test.v")
	cmd.Env = append(os.Environ(), "M6_CHILD="+role, "M6_SCRATCH="+dir, "M6_ADDRESS="+address)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	check(t, cmd.Start())
	return cmd
}
func waitFile(t *testing.T, ctx context.Context, path string) string {
	t.Helper()
	for {
		if b, err := os.ReadFile(path); err == nil && len(b) > 0 {
			return string(b)
		}
		select {
		case <-ctx.Done():
			t.Fatal("waiting for", path)
		case <-time.After(50 * time.Millisecond):
		}
	}
}
func expectKilled(t *testing.T, dir, role string, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Wait(); err == nil || (runtime.GOOS != "windows" && cmd.ProcessState.ExitCode() != -1) {
		t.Fatal("missing process kill", role, err)
	}
	_, err := os.Stat(filepath.Join(dir, role+"-killed"))
	check(t, err)
}
func m6Crashes(t *testing.T, ctx context.Context, dir string) {
	for _, role := range []string{"0", "1"} {
		cmd := child(t, ctx, dir, role, "")
		addr := waitFile(t, ctx, filepath.Join(dir, role+"-address"))
		cl := m6Client(t, addr)
		if role == "0" {
			expectKilled(t, dir, "app", child(t, ctx, dir, "app", addr))
		}
		// Only this fixture has proof the previous process is dead. Its RPC
		// can still look live until the transport observes the disconnect.
		closingUntil := time.Now().Add(10 * time.Second)
		var sub pb.EventService_SubscribeClient
		for {
			sub = subscribe(t, ctx, cl, "recovery", 1)
			_, err := sub.Recv()
			code := status.Code(err)
			if role == "0" && time.Now().Before(closingUntil) && (code == codes.AlreadyExists || code == codes.Unavailable) {
				time.Sleep(100 * time.Millisecond)
				continue
			}
			check(t, err)
			break
		}
		event := m6Receive(t, sub, "0")
		if m6Effect(t, filepath.Join(dir, "effect")) {
			t.Fatal("duplicate business effect")
		}
		drain(t, sub)
		ack(t, sub, event.Token, pb.Processing_PROCESSING_SUCCESS)
		if role == "1" {
			finish(t, sub)
			sub = m6Open(t, ctx, cl, 1)
			event = m6Receive(t, sub, "1")
			drain(t, sub)
			ack(t, sub, event.Token, pb.Processing_PROCESSING_REJECT)
		}
		if _, err := sub.Recv(); err == nil {
			t.Fatal("acknowledged drain before process kill")
		}
		expectKilled(t, dir, role, cmd)
	}
	t.Log("M6_KILL_OK effects=1 attempts=3 app_kills=1 sidecar_kills=2")
}

func m6Markers() string {
	if os.Getenv("M6_SIMULATOR") != "" {
		return os.Getenv("M6_MARKERS")
	}
	return "/results"
}
func m6Seed(t *testing.T, ctx context.Context, cl pb.EventServiceClient) int {
	pub, err := cl.Publish(ctx)
	check(t, err)
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Open{Open: open("transfers")}}))
	_, err = pub.Recv()
	check(t, err)
	start := time.Now()
	total := 0
	seconds, err := strconv.Atoi(os.Getenv("M6_SECONDS"))
	check(t, err)
	for total < 2000 || time.Since(start) < time.Duration(seconds)*time.Second {
		batch := &pb.PublishBatch{}
		for j := 0; j < 100; j++ {
			id := total + j
			e := &pb.Event{Id: strconv.Itoa(id), Key: []byte("stable"), Writer: "transfer/1", Payload: []byte{14, 144, 3}}
			if id == 1 {
				e.Headers = []*pb.Header{{Name: "tag"}, {Name: "tag", Value: []byte{}}, {Name: "tag", Value: []byte{0, 255}}}
			}
			batch.Records = append(batch.Records, &pb.Submission{Attempt: uint64(id + 1), Event: e})
		}
		if total == 500 {
			check(t, os.WriteFile(filepath.Join(m6Markers(), "busy"), []byte("ready"), 0600))
		}
		sent := time.Now()
		check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Batch{Batch: batch}}))
		reply, err := pub.Recv()
		check(t, err)
		if len(reply.GetReceipts().GetRecords()) != 100 {
			t.Fatal("incomplete receipts")
		}
		for j, r := range reply.GetReceipts().Records {
			if r.Attempt != uint64(total+j+1) || r.Outcome != pb.Publication_PUBLICATION_PUBLISHED {
				t.Fatalf("unconfirmed attempt %d outcome %s reason %s after %v, %v into the run", r.Attempt, r.Outcome, r.Reason, time.Since(sent), time.Since(start))
			}
		}
		total += 100
		time.Sleep(100 * time.Millisecond)
	}
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Drain{Drain: &pb.Drain{}}}))
	_, err = pub.Recv()
	check(t, err)
	waitFile(t, ctx, filepath.Join(m6Markers(), "restored"))
	t.Logf("M6_PRODUCE_OK confirmed=%d elapsed=%s", total, time.Since(start))
	return total
}

// Read Kafka directly, independently of the sidecar group's offsets.
func m6Read(t *testing.T, ctx context.Context, topic string, n int, visit func(*kgo.Record)) {
	reader, err := kgo.NewClient(kgo.SeedBrokers(m6Config(t).Broker), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	check(t, err)
	defer reader.Close()
	seen := 0
	for seen < n {
		f := reader.PollRecords(ctx, 500)
		if err := f.Err(); err != nil {
			t.Fatal(err)
		}
		for _, r := range f.Records() {
			if r.Offset != int64(seen) {
				t.Fatal("unexpected source offset", r.Offset, seen)
			}
			visit(r)
			seen++
		}
	}
	if seen != n {
		t.Fatalf("expected %d records got %d", n, seen)
	}
}
func m6Position(t *testing.T, ctx context.Context, c *kgo.Client, group string, want int64) {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: m6Source, Partitions: []int32{0}}}
	resp, err := req.RequestWith(ctx, c)
	check(t, err)
	if resp.ErrorCode != 0 || len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatal("offset query failed")
	}
	pos := resp.Topics[0].Partitions[0]
	if pos.ErrorCode != 0 || pos.Offset != want {
		t.Fatalf("group %s expected commit %d, observed %d (error %d)", group, want, pos.Offset, pos.ErrorCode)
	}
}

func m6Poison(t *testing.T, ctx context.Context, cl pb.EventServiceClient, s *server) {
	t.Helper()
	ordered := subscribe(t, ctx, cl, "ordered", 8)
	_, err := ordered.Recv()
	check(t, err)
	for i := 0; i < 3; i++ {
		d := m6Receive(t, ordered, "0")
		ack(t, ordered, d.Token, pb.Processing_PROCESSING_RETRY)
	}
	if _, err = ordered.Recv(); status.Code(err) != codes.Aborted {
		t.Fatal("poison bypass", err)
	}
	m6Position(t, ctx, s.producer, "m6-ordered", -1)
	sub := m6Open(t, ctx, cl, 5)
	frame, err := sub.Recv()
	check(t, err)
	results := &pb.Results{}
	for _, d := range frame.GetBatch().GetRecords() {
		results.Records = append(results.Records, &pb.ProcessingResult{Token: d.Token, Outcome: pb.Processing_PROCESSING_REJECT})
	}
	if len(results.Records) != 5 {
		t.Fatal("expected five deliveries")
	}
	check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
	if err = ended(t, sub); status.Code(err) != codes.Unavailable {
		t.Fatal("outage not stopped", err)
	}
	retry := subscribe(t, ctx, cl, "recovery", 1)
	if _, err = retry.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatal("opened again without a pause", err)
	}
	m6Position(t, ctx, s.producer, "m6-worker", -1)
	t.Log("M6_BLOCK_OK ordered_attempts=3 outage_rejections=5 commits=0")
}

// Exercise capacity changes with an already fetched page. The source has
// one partition and many records, so ordered delivery can only send one.
func m6Pause(t *testing.T, ctx context.Context, cl pb.EventServiceClient, s *server) {
	t.Helper()
	sub := subscribe(t, ctx, cl, "pause", 0)
	_, err := sub.Recv()
	check(t, err)
	setCredit := func(n uint32) {
		window := &pb.Window{Records: n, BytesLimit: 1 << 20}
		check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Capacity{Capacity: window}}))
	}
	setCredit(1)
	first := m6Receive(t, sub, "0")
	started := time.Now()
	setCredit(0)
	ack(t, sub, first.Token, pb.Processing_PROCESSING_SUCCESS)
	if _, err := sub.Recv(); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("paused page should expire without another delivery, got %v", err)
	}
	elapsed := time.Since(started)
	m6Position(t, ctx, s.producer, "m6-pause", 1)
	replacement := subscribe(t, ctx, cl, "pause", 1)
	_, err = replacement.Recv()
	check(t, err)
	next := m6Receive(t, replacement, "1")
	drain(t, replacement)
	ack(t, replacement, next.Token, pb.Processing_PROCESSING_SUCCESS)
	finish(t, replacement)
	m6Position(t, ctx, s.producer, "m6-pause", 2)
	t.Logf("M6_PAUSE_OK elapsed=%s committed=1 resumed=1 final=2", elapsed)
}

func TestM6Recovery(t *testing.T) {
	if os.Getenv("M6_RUN") != "1" {
		t.Skip("requires isolated M6 cluster")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	defer cancel()
	cfg := m6Config(t)
	cfg.Subscriptions["pause"] = Subscription{Topic: m6Source, Group: "m6-pause", Ordering: "partition", MissingOffset: "earliest"}
	s, err := start(cfg, ctx.Done())
	check(t, err)
	defer s.producer.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	g := s.rpc()
	go g.Serve(l)
	defer g.Stop()
	cl := m6Client(t, l.Addr().String())
	total := m6Seed(t, ctx, cl)
	m6Pause(t, ctx, cl, s)
	var original *kgo.Record
	m6Read(t, ctx, m6Source, total, func(r *kgo.Record) {
		e, err := s.decode(r)
		check(t, err)
		if e.Id != fmt.Sprint(r.Offset) {
			t.Fatal("source ledger mismatch")
		}
		if r.Offset == 1 {
			original = r
		}
	})
	// Use a separate group member for the failure wave. A fresh process has
	// no memory of the failures, but must still resume at the broker checkpoint.
	peer, err := start(cfg, ctx.Done())
	check(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	service := peer.rpc()
	go service.Serve(listener)
	m6Poison(t, ctx, m6Client(t, listener.Addr().String()), peer)
	service.Stop()
	peer.producer.Close()
	m6Crashes(t, ctx, t.TempDir())
	m6Position(t, ctx, s.producer, "m6-worker", 1)
	sub := m6Open(t, ctx, cl, 100)
	next := 1
	for next < total {
		reply, err := sub.Recv()
		check(t, err)
		results := &pb.Results{}
		for _, d := range reply.GetBatch().GetRecords() {
			if d.Event.Id != fmt.Sprint(next) {
				t.Fatal("lost or reordered record", next, d.Event.Id)
			}
			action := pb.Processing_PROCESSING_SUCCESS
			if next == 1 {
				action = pb.Processing_PROCESSING_REJECT
			}
			results.Records = append(results.Records, &pb.ProcessingResult{Token: d.Token, Outcome: action})
			next++
		}
		if next == total {
			drain(t, sub)
		}
		check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: results}}))
	}
	finish(t, sub)
	m6Position(t, ctx, s.producer, "m6-worker", int64(total))
	var key []byte
	var q quarantined
	m6Read(t, ctx, m6DLQ, 2, func(r *kgo.Record) {
		q = quarantined{}
		check(t, json.Unmarshal(r.Value, &q))
		if !bytes.Equal(q.identity(), r.Key) || key != nil && !bytes.Equal(key, r.Key) || q.Version != 1 || q.ID != "1" || q.Offset != 1 || q.Topic != m6Source ||
			!reflect.DeepEqual(q.Headers, original.Headers) || !reflect.DeepEqual(q.Key, original.Key) || !reflect.DeepEqual(q.Value, original.Value) || !q.Timestamp.Equal(original.Timestamp) {
			t.Fatal("quarantine mismatch")
		}
		key = r.Key
	})
	// Only the test harness can publish this synthetic replay, to an isolated target.
	check(t, s.producer.ProduceSync(ctx, &kgo.Record{Topic: m6Replay, Key: q.Key, Value: q.Value, Headers: q.Headers}).FirstErr())
	m6Read(t, ctx, m6Replay, 1, func(r *kgo.Record) {
		e, err := s.decode(r)
		check(t, err)
		if e.Id != q.ID || e.Source != q.Source || e.Writer != q.Writer {
			t.Fatal("replay changed identity")
		}
	})
	blocked := subscribe(t, ctx, cl, "new", 1)
	_, err = blocked.Recv()
	check(t, err)
	if _, err = blocked.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("missing offset was not blocked", err)
	}
	t.Logf("M6_RECOVERY_OK source=%d processed=%d quarantined_unique=1 quarantine_copies=2 replayed=1 missing=0", total, total-1)
}
