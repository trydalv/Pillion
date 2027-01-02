package main

import (
	"context"
	"net"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// Without credit, a subscription opens without Kafka. So this needs no broker.
func TestReadyWhenEverySubscriptionIsOpen(t *testing.T) {
	serve := func(c Config) (*server, string) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		check(t, err)
		s := &server{cfg: c, metrics: newTelemetry(), publishers: make(chan struct{}, publishStreams)}
		g := s.rpc()
		go g.Serve(l)
		t.Cleanup(g.Stop)
		return s, l.Addr().String()
	}
	none := config(t)
	none.Subscriptions = nil
	_, address := serve(none)
	check(t, probe(address, subscriptionsOpen))
	if probe(address, subscriptionsJoined) == nil {
		t.Fatal("a publisher needs a separate write check")
	}

	c := config(t)
	if len(c.Subscriptions) < 2 {
		t.Fatal("this test needs two subscriptions")
	}
	s, address := serve(c)
	want := func(ready bool, when string) {
		t.Helper()
		var got bool
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			if got = probe(address, subscriptionsOpen) == nil; got == ready {
				break
			}
		}
		if got != ready {
			t.Fatalf("%s: ready is %v", when, got)
		}
		check(t, probe(address, "")) // the application can start at any time
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(t, err)
	defer conn.Close()
	client := pb.NewEventServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	openAll := func(catalog string) (streams []pb.EventService_SubscribeClient, failed int) {
		for name := range c.Subscriptions {
			want(false, "before "+name+" is open")
			o := open(name)
			if catalog != "" {
				o.Catalog = catalog
			}
			stream, err := client.Subscribe(ctx)
			check(t, err)
			check(t, stream.Send(&pb.SubscribeRequest{Frame: &pb.SubscribeRequest_Open{Open: &pb.Subscription{Binding: o, Capacity: &pb.Window{}}}}))
			if _, err := stream.Recv(); err != nil {
				failed++
				continue
			}
			streams = append(streams, stream)
		}
		return streams, failed
	}
	if _, failed := openAll("another"); failed != len(c.Subscriptions) {
		t.Fatal("another catalog was accepted")
	}
	want(false, "after another catalog")
	streams, failed := openAll("")
	if failed != 0 {
		t.Fatal("a subscription did not open")
	}
	want(true, "with every subscription open")
	if probe(address, subscriptionsJoined) == nil {
		t.Fatal("open without credit passed rollout")
	}
	for _, stream := range streams {
		drain(t, stream)
		finish(t, stream)
		want(false, "after one has ended")
	}
	openAll("")
	want(true, "after every subscription is open again")

	s.health.Shutdown()
	if probe(address, subscriptionsOpen) == nil {
		t.Fatal("ready during a shutdown")
	}
}

func TestRolloutNeedsEveryCurrentStream(t *testing.T) {
	s := &server{cfg: config(t), health: health.NewServer()}
	for name := range s.cfg.Subscriptions {
		s.setStage(name, streamJoined)
	}
	expectRollout(t, s, true)
	s.setStage("ledger", streamClosed)
	expectRollout(t, s, false)
	s.setStage("ledger", streamOpen)
	expectRollout(t, s, false)
	s.setStage("ledger", streamJoined)
	expectRollout(t, s, true)
	s.health.Shutdown()
	s.setStage("ledger", streamJoined)
	expectRollout(t, s, false)
}

func expectRollout(t *testing.T, s *server, want bool) {
	t.Helper()
	for deadline := time.Now().Add(12 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		r, err := s.health.Check(t.Context(), &healthpb.HealthCheckRequest{Service: subscriptionsJoined})
		check(t, err)
		if (r.Status == healthpb.HealthCheckResponse_SERVING) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("rollout status %v, want ready=%v", r.Status, want)
		}
	}
}

func TestRolloutSilentBroker(t *testing.T) {
	// Accept a real Kafka request, but never send a response.
	broker, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer broker.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	request := make(chan struct{})
	go func() {
		conn, err := broker.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		var b [1]byte
		if _, err := conn.Read(b[:]); err == nil {
			close(request)
			<-ctx.Done()
		}
	}()
	c := config(t)
	delete(c.Subscriptions, "analytics")
	c.Broker = broker.Addr().String()
	s, err := start(c, ctx.Done())
	check(t, err)
	defer s.producer.Close()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	address := l.Addr().String()
	g := s.rpc()
	go g.Serve(l)
	defer g.Stop()
	stream := subscribe(t, ctx, m6Client(t, address), "ledger", 1)
	msg, err := stream.Recv()
	check(t, err)
	if msg.GetOpened() == nil {
		t.Fatal("expected an open stream")
	}
	select {
	case <-request:
	case <-time.After(5 * time.Second):
		t.Fatal("no broker request")
	}
	for i := 0; i < 8; i++ {
		if i > 0 {
			time.Sleep(50 * time.Millisecond)
		}
		check(t, probe(address, ""))
		check(t, probe(address, subscriptionsOpen))
		if probe(address, subscriptionsJoined) == nil {
			t.Fatal("rollout passed without a broker reply")
		}
	}
}
