package main

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSubscriptionRetiring(t *testing.T) {
	for _, cause := range []string{"drain", "disconnect"} {
		t.Run(cause, func(t *testing.T) {
			s := &server{}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			owner, err := s.claimSubscription(ctx, "ledger")
			check(t, err)
			if cause == "drain" {
				owner.closing.Store(true)
			} else {
				cancel()
			}
			if _, err := s.claimSubscription(t.Context(), "ledger"); status.Code(err) != codes.Unavailable {
				t.Fatalf("during teardown got %v", err)
			}
			if current, _ := s.active.Load("ledger"); current != owner {
				t.Fatal("replacement stole the binding before cleanup")
			}
			s.active.Delete("ledger")
			_, err = s.claimSubscription(t.Context(), "ledger")
			check(t, err)
		})
	}
}

func TestSubscriptionExclusivity(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := start(config(t), ctx.Done())
	check(t, err)
	defer s.producer.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	g := s.rpc()
	go g.Serve(l)
	defer g.Stop()
	client := m6Client(t, l.Addr().String())
	// Zero credit isolates stream ownership from Kafka availability.
	first := subscribe(t, ctx, client, "ledger", 0)
	opened, err := first.Recv()
	check(t, err)
	if opened.GetOpened() == nil {
		t.Fatal("subscription did not open")
	}
	other := subscribe(t, ctx, client, "ledger", 0)
	if _, err := other.Recv(); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("competing open got %v", err)
	}
	drain(t, first)
	finish(t, first)
	next := subscribe(t, ctx, client, "ledger", 0)
	reopened, err := next.Recv()
	check(t, err)
	if reopened.GetOpened() == nil || string(reopened.GetOpened().Stream.Session) == string(opened.GetOpened().Stream.Session) {
		t.Fatal("replacement needs a fresh session")
	}
	drain(t, next)
	finish(t, next)
}
