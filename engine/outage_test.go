package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTransient(t *testing.T) {
	for _, err := range []error{context.DeadlineExceeded, io.EOF, &net.OpError{Op: "dial", Err: errors.New("refused")},
		kerr.NotCoordinator, kerr.CoordinatorNotAvailable, kerr.CoordinatorLoadInProgress, kerr.RequestTimedOut} {
		if !transient(fmt.Errorf("wrapped: %w", err)) {
			t.Errorf("should keep the consumer: %v", err)
		}
	}
	// Retrying these could never succeed, or would hide a configuration error.
	for _, err := range []error{errors.New("unknown"), context.Canceled, kerr.IllegalGeneration, kerr.UnknownMemberID,
		kerr.RebalanceInProgress, kerr.FencedInstanceID, kerr.GroupAuthorizationFailed, kerr.SaslAuthenticationFailed} {
		if transient(err) {
			t.Errorf("should close the consumer: %v", err)
		}
	}
	start := time.Unix(1000, 0)
	state := recoveryState{lostAt: start}
	if !state.tolerate(start.Add(outageLimit-1)) || state.tolerate(start.Add(outageLimit)) {
		t.Error("outage limit")
	}
	// A page can hold back a rebalance for its own deadline plus an outage.
	if 15*time.Second+outageLimit >= 45*time.Second {
		t.Error("an outage must end before the rebalance timeout")
	}
}

// Fail commits before they reach a real broker, as if the group's coordinator
// had failed.
func TestCommitOutage(t *testing.T) {
	if os.Getenv("M3_KAFKA") != "1" {
		t.Skip("run engine/test.ps1")
	}
	cfg := config(t)
	cfg.Destinations["outage"] = "outage"
	cfg.Subscriptions["outage"] = Subscription{Topic: "outage", Group: "outage", Ordering: "partition", MissingOffset: "earliest"}
	run := func(t *testing.T, group string, commit func(int64) error) (context.Context, *server, pb.EventServiceClient) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		t.Cleanup(cancel)
		c := cfg
		c.Subscriptions = map[string]Subscription{"outage": cfg.Subscriptions["outage"]}
		sub := c.Subscriptions["outage"]
		sub.Group = group
		c.Subscriptions["outage"] = sub
		s, err := start(c, ctx.Done())
		check(t, err)
		t.Cleanup(s.producer.Close)
		var calls atomic.Int64
		s.commit = func(k *kgo.Client, ctx context.Context, rs ...*kgo.Record) error {
			if err := commit(calls.Add(1)); err != nil {
				return err
			}
			return k.CommitRecords(ctx, rs...)
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		check(t, err)
		g := s.rpc()
		go g.Serve(l)
		t.Cleanup(g.Stop)
		return ctx, s, m6Client(t, l.Addr().String())
	}
	position := func(t *testing.T, ctx context.Context, s *server, group string, want int64) {
		t.Helper()
		req := kmsg.NewPtrOffsetFetchRequest()
		req.Group = group
		req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: "outage", Partitions: []int32{0}}}
		resp, err := req.RequestWith(ctx, s.producer)
		check(t, err)
		if got := resp.Topics[0].Partitions[0].Offset; got != want {
			t.Fatalf("committed %d, want %d", got, want)
		}
	}
	open := func(t *testing.T, ctx context.Context, cl pb.EventServiceClient) pb.EventService_SubscribeClient {
		t.Helper()
		sub := subscribe(t, ctx, cl, "outage", 8)
		_, err := sub.Recv()
		check(t, err)
		return sub
	}
	unavailable := func(t *testing.T, sub pb.EventService_SubscribeClient) {
		t.Helper()
		if m, err := sub.Recv(); status.Code(err) != codes.Unavailable {
			t.Fatalf("want Unavailable, got %v %v", m, err)
		}
	}
	const count = 3
	ctx, s, _ := run(t, "outage-seed", func(int64) error { return nil })
	for i := range count {
		r, reason := s.encode("outage", &pb.Event{Id: fmt.Sprint(i), Writer: "transfer/1", Key: []byte("k"), Payload: []byte{14, 144, 3}})
		if reason != "" {
			t.Fatal(reason)
		}
		check(t, s.producer.ProduceSync(ctx, r).FirstErr())
	}

	t.Run("cases", func(t *testing.T) {
		t.Run("short outage keeps the consumer", func(t *testing.T) {
			t.Parallel()
			var failed atomic.Int64
			ctx, s, cl := run(t, "outage-short", func(n int64) error {
				if n <= 12 {
					failed.Add(1)
					return kerr.NotCoordinator
				}
				return nil
			})
			sub := open(t, ctx, cl)
			for i := range count {
				d := m6Receive(t, sub, fmt.Sprint(i))
				ack(t, sub, d.Token, pb.Processing_PROCESSING_SUCCESS)
			}
			for failed.Load() < 12 {
				time.Sleep(20 * time.Millisecond)
			}
			time.Sleep(time.Second)
			position(t, ctx, s, "outage-short", count)
			drain(t, sub)
			finish(t, sub)
		})
		t.Run("lost membership replays", func(t *testing.T) {
			t.Parallel()
			ctx, s, cl := run(t, "outage-moved", func(n int64) error {
				if n == 1 {
					return kerr.UnknownMemberID
				}
				return nil
			})
			sub := open(t, ctx, cl)
			ack(t, sub, m6Receive(t, sub, "0").Token, pb.Processing_PROCESSING_SUCCESS)
			// The next event may already be on its way when the commit fails.
			for {
				if _, err := sub.Recv(); err != nil {
					if status.Code(err) != codes.Unavailable {
						t.Fatal(err)
					}
					break
				}
			}
			position(t, ctx, s, "outage-moved", -1)
			for {
				sub = subscribe(t, ctx, cl, "outage", 8)
				if _, err := sub.Recv(); err == nil {
					break
				} else if status.Code(err) != codes.Unavailable {
					t.Fatal(err)
				}
				time.Sleep(100 * time.Millisecond)
			}
			for i := range count {
				ack(t, sub, m6Receive(t, sub, fmt.Sprint(i)).Token, pb.Processing_PROCESSING_SUCCESS)
			}
			drain(t, sub)
			finish(t, sub)
			position(t, ctx, s, "outage-moved", count)
		})
		t.Run("drain never reports unsaved work", func(t *testing.T) {
			t.Parallel()
			started := make(chan struct{})
			ctx, s, cl := run(t, "outage-drain", func(n int64) error {
				if n == 1 {
					close(started)
				}
				return kerr.CoordinatorNotAvailable
			})
			sub := open(t, ctx, cl)
			for i := range count {
				ack(t, sub, m6Receive(t, sub, fmt.Sprint(i)).Token, pb.Processing_PROCESSING_SUCCESS)
			}
			<-started
			drain(t, sub)
			unavailable(t, sub)
			position(t, ctx, s, "outage-drain", -1)
		})
		t.Run("long outage reaches the application", func(t *testing.T) {
			t.Parallel()
			ctx, s, cl := run(t, "outage-long", func(int64) error { return context.DeadlineExceeded })
			sub := open(t, ctx, cl)
			for i := range count {
				ack(t, sub, m6Receive(t, sub, fmt.Sprint(i)).Token, pb.Processing_PROCESSING_SUCCESS)
			}
			started := time.Now()
			unavailable(t, sub)
			if waited := time.Since(started); waited < outageLimit-2*time.Second || waited > outageLimit+3*time.Second {
				t.Fatalf("stream ended after %v", waited)
			}
			position(t, ctx, s, "outage-long", -1)
		})
	})
}
