package main

import (
	"context"
	"net"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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
