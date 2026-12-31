package main

import (
	"context"
	"fmt"
	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

func config(t *testing.T) Config {
	b, err := os.ReadFile("local.json")
	if err != nil {
		t.Fatal(err)
	}
	c, err := load(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func TestConfig(t *testing.T) {
	config(t)
	b, _ := os.ReadFile("local.json")
	for old, value := range map[string]string{"127.0.0.1": "0.0.0.0", "500": "501", "local-analytics": "local-ledger", "partition": "unknown", "42": "41", "Listen": "Foo"} {
		if _, err := load(strings.NewReader(strings.Replace(string(b), old, value, 1))); err == nil {
			t.Fatal(old)
		}
	}
}
func TestEncoding(t *testing.T) {
	s := server{cfg: config(t)}
	for _, e := range []*pb.Event{{Id: "t", Key: []byte{}}, {Id: "e", Payload: []byte{}, Writer: "transfer/1", Headers: []*pb.Header{{Name: "x"}, {Name: "x", Value: []byte{}}}}} {
		r, reason := s.encode("topic", e)
		if reason != "" {
			t.Fatal(reason)
		}
		got, err := s.decode(r)
		if err != nil || got.Id != e.Id || (got.Payload == nil) != (e.Payload == nil) || (got.Key == nil) != (e.Key == nil) {
			t.Fatal(err)
		}
		if len(e.Headers) > 0 && (got.Headers[0].Value != nil || got.Headers[1].Value == nil) {
			t.Fatal("headers")
		}
	}
	if _, reason := s.encode("topic", &pb.Event{Id: "a", Headers: []*pb.Header{{Name: idHeader}}}); reason == "" {
		t.Fatal("forged identity")
	}
}
func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

const fixtureCatalog = "transfers-v1@sha256:de44d025bf3f10a1205ae910621a1af0b50f654441b845511bf598cd6ddf3a33"

func open(name string) *pb.Open { return &pb.Open{Name: name, Catalog: fixtureCatalog} }
func subscribe(t *testing.T, ctx context.Context, cl pb.EventServiceClient, name string, n uint32) pb.EventService_SubscribeClient {
	t.Helper()
	sub, err := cl.Subscribe(ctx)
	check(t, err)
	check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Open{Open: &pb.Subscription{Binding: open(name), Capacity: &pb.Window{Records: n, BytesLimit: 1 << 20}}}}))
	return sub
}
func ack(t *testing.T, sub pb.EventService_SubscribeClient, token []byte, outcome pb.Processing) {
	t.Helper()
	check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Results{Results: &pb.Results{Records: []*pb.ProcessingResult{{Token: token, Outcome: outcome}}}}}))
}
func drain(t *testing.T, sub pb.EventService_SubscribeClient) {
	check(t, sub.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Drain{Drain: &pb.Drain{}}}))
}

// ended returns the error of a stream that ends while the client holds events.
// A drain comes first, so that the application starts none of them meanwhile.
func ended(t *testing.T, sub pb.EventService_SubscribeClient) error {
	t.Helper()
	m, err := sub.Recv()
	check(t, err)
	if m.GetDrain() == nil {
		t.Fatal("no drain before the error", m)
	}
	_, err = sub.Recv()
	return err
}
func finish(t *testing.T, sub pb.EventService_SubscribeClient) {
	res, err := sub.Recv()
	check(t, err)
	if res.GetDrained() == nil {
		t.Fatal("expected drained")
	}
	if _, err = sub.Recv(); err != io.EOF {
		t.Fatal("expected EOF", err)
	}
}

func TestKafka(t *testing.T) {
	if os.Getenv("M3_KAFKA") != "1" {
		t.Skip("run engine/test.ps1")
	}
	c := config(t)
	c.PageSeconds = 15
	c.Subscriptions["handoff"] = Subscription{Topic: "m3-transfers", Group: "local-handoff", Ordering: "none"}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	s, err := start(c, ctx.Done())
	check(t, err)
	defer s.producer.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	g := s.rpc()
	go g.Serve(l)
	defer g.Stop()
	conn, err := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(t, err)
	defer conn.Close()
	cl := pb.NewEventServiceClient(conn)
	pub, err := cl.Publish(ctx)
	check(t, err)
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Open{Open: open("transfers")}}))
	res, err := pub.Recv()
	check(t, err)
	if res.GetOpened() == nil {
		t.Fatal("publisher")
	}
	batch := &pb.PublishBatch{}
	for i := 0; i < 500; i++ {
		e := &pb.Event{Id: fmt.Sprint(i), Writer: "transfer/1", Payload: []byte{14, 144, 3}, Key: []byte("one-partition")}
		batch.Records = append(batch.Records, &pb.Submission{Attempt: uint64(i + 1), Event: e})
	}
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Batch{Batch: batch}}))
	res, err = pub.Recv()
	check(t, err)
	if len(res.GetReceipts().GetRecords()) != 500 {
		t.Fatal("receipts")
	}
	for _, r := range res.GetReceipts().Records {
		if r.Outcome != pb.Publication_PUBLICATION_PUBLISHED {
			t.Fatal(r)
		}
	}
	check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Drain{Drain: &pb.Drain{}}}))
	res, err = pub.Recv()
	check(t, err)
	if res.GetDrained() == nil {
		t.Fatal("publish drain")
	}
	// Abort a real stream with no ACK. The replacement consumer must
	// replay the first record and reject its predecessor's token.
	lost, disconnect := context.WithCancel(ctx)
	previous := subscribe(t, lost, cl, "analytics", 1)
	_, err = previous.Recv()
	check(t, err)
	before, err := previous.Recv()
	check(t, err)
	abandoned := before.GetBatch().Records[0]
	if abandoned.Event.Id != "0" {
		t.Fatal("unexpected starting offset")
	}
	disconnect()
	for {
		if _, active := s.active.Load("analytics"); !active {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("consumer did not close")
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Log("M3_CANCEL_OK")
	sub := subscribe(t, ctx, cl, "analytics", 100)
	r, err := sub.Recv()
	check(t, err)
	if r.GetOpened().Ordering != pb.Ordering_ORDERING_NONE {
		t.Fatal("ordering")
	}
	ack(t, sub, abandoned.Token, pb.Processing_PROCESSING_SUCCESS)
	dup := subscribe(t, ctx, cl, "analytics", 1)
	if _, err := dup.Recv(); status.Code(err) != codes.AlreadyExists {
		t.Fatal(err)
	}
	ordered := subscribe(t, ctx, cl, "ledger", 0)
	r, err = ordered.Recv()
	check(t, err)
	if r.GetOpened().Ordering != pb.Ordering_ORDERING_PARTITION {
		t.Fatal("ordering")
	}
	var pending []*pb.Delivery
	for len(pending) < 100 {
		r, err := sub.Recv()
		check(t, err)
		pending = append(pending, r.GetBatch().Records...)
	}
	if len(pending) != 100 {
		t.Fatal("credit")
	}
	drain(t, sub)
	for i := 99; i >= 0; i-- {
		outcome := pb.Processing_PROCESSING_SUCCESS
		if i == 2 {
			outcome = pb.Processing_PROCESSING_RETRY
		}
		ack(t, sub, pending[i].Token, outcome)
	}
	finish(t, sub)
	// The next owner must start at 2, even though 3..99 succeeded.
	sub = subscribe(t, ctx, cl, "analytics", 100)
	_, err = sub.Recv()
	check(t, err)
	ack(t, sub, pending[2].Token, pb.Processing_PROCESSING_SUCCESS)
	consume := func(sub pb.EventService_SubscribeClient, next int, strict bool) {
		for next < 500 {
			r, err := sub.Recv()
			check(t, err)
			records := r.GetBatch().Records
			if strict && len(records) != 1 {
				t.Fatal("overlap")
			}
			for _, d := range records {
				if d.Event.Id != fmt.Sprint(next) {
					t.Fatalf("expected %d, got %s", next, d.Event.Id)
				}
				if strict && next == 0 {
					ack(t, sub, d.Token, pb.Processing_PROCESSING_RETRY)
					retry, err := sub.Recv()
					check(t, err)
					again := retry.GetBatch().Records[0]
					if again.Event.Id != "0" || string(again.Token) == string(d.Token) {
						t.Fatal("ordered retry")
					}
					d = again
				}
				next++
				if next == 500 {
					drain(t, sub)
				}
				ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
			}
		}
		finish(t, sub)
	}
	consume(sub, 2, false)
	check(t, ordered.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Capacity{Capacity: &pb.Window{Records: 100, BytesLimit: 1 << 20}}}))
	consume(ordered, 0, true)
	handoff(t, ctx, s, c, cl)
	t.Log("M3_KAFKA_OK published=500 replay=498 ordered=500")
}
