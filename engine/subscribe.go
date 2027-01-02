package main

import (
	"context"
	"errors"
	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/delivery"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"log"
	"sync/atomic"
	"time"
)

type input struct {
	msg *pb.SubscribeRequest
	err error
}

// Keep the binding reserved until the old consumer has left its group.
// A replacement may retry teardown, but a second live owner is a caller error.
type subscriptionOwner struct {
	ctx     context.Context
	closing atomic.Bool
}

func (s *server) claimSubscription(ctx context.Context, name string) (*subscriptionOwner, error) {
	owner := &subscriptionOwner{ctx: ctx}
	if current, busy := s.active.LoadOrStore(name, owner); busy {
		previous := current.(*subscriptionOwner)
		if previous.ctx.Err() != nil || previous.closing.Load() {
			return nil, status.Error(codes.Unavailable, "previous subscription closing")
		}
		return nil, status.Error(codes.AlreadyExists, "subscription active")
	}
	return owner, nil
}

func receive(ctx context.Context, stream pb.EventService_SubscribeServer, ch chan<- input) {
	for {
		m, err := stream.Recv()
		select {
		case ch <- input{m, err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

const (
	// A broker sends compressed batches, and the client decompresses a whole
	// response at once. This bounds what each partition can expand to.
	partitionFetch = 256 << 10
	// After a crash or the loss of the group's coordinator, the old member holds
	// its partitions for this long. The client heartbeats every three seconds.
	sessionTimeout = 12 * time.Second
	// A broker without new events answers after this. Until then the client cannot ask
	// it for a partition that was just added. Its default of 5 seconds is that slow.
	quietFetch = 500 * time.Millisecond
)

type poll struct {
	*delivery.Page
	records              []*kgo.Record
	events               []*pb.Event
	deadline, lastCommit time.Time
	// Set while a failed commit waits for its next attempt.
	retryAt time.Time
	// Why the stream ends once the rest of the page is finished.
	failure *failure
}

// A commit is retried by the same group member while this page blocks any
// rebalance. If the group has moved on, the broker refuses the old generation.
func (p *poll) retrying() bool { return !p.retryAt.IsZero() }

func (s *server) pollRecords(ctx, wait context.Context, c *kgo.Client, name string, state *recoveryState) ([]*kgo.Record, error) {
	f := c.PollRecords(wait, s.cfg.PollRecords)
	for _, failure := range f.Errors() {
		if errors.Is(failure.Err, kerr.OffsetOutOfRange) {
			log.Printf("event=offset_out_of_range partition=%d", failure.Partition)
			return nil, status.Errorf(codes.FailedPrecondition, "the saved position in partition %d is outside what the topic still holds", failure.Partition)
		}
		if err := refused(failure.Err); err != nil {
			return nil, err
		}
		// The wait ended, not the subscription.
		if errors.Is(failure.Err, context.DeadlineExceeded) || errors.Is(failure.Err, context.Canceled) && ctx.Err() == nil {
			continue
		}
		if ctx.Err() == nil {
			now := time.Now()
			state.lost(name, "fetch", failure.Err, now)
			// The client rejoins by itself. Records in the same poll still count.
			if state.tolerate(now) && (transient(failure.Err) || lostMembership(failure.Err)) {
				continue
			}
		}
		return nil, status.Error(codes.Unavailable, "fetch failed")
	}
	return f.Records(), nil
}

var errTooLarge = errors.New("is larger than the limit of 1 MiB")

func unusable(r *kgo.Record, err error) error {
	return status.Errorf(codes.FailedPrecondition, "the event at partition %d offset %d %v", r.Partition, r.Offset, err)
}

// fetch returns the next page, or nil without records. A page with records blocks
// rebalances until the caller allows them. Ordered subscriptions read ahead.
func (s *server) fetch(ctx context.Context, c *kgo.Client, w *session.Window, name string, state *recoveryState, ahead *lookahead) (*poll, error) {
	wait, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if ahead != nil && ahead.more() {
		// Do not wait for new records. A canceled poll still waits for a
		// running rebalance and blocks the next one, which settles ownership of
		// the waiting records.
		cancel()
	}
	records, err := s.pollRecords(ctx, wait, c, name, state)
	if err != nil {
		return nil, err
	}
	if len(records) > 0 {
		state.resumed(name, time.Now())
	}
	if ahead != nil {
		for more := records; ; {
			if !ahead.add(more) {
				return nil, status.Error(codes.Unavailable, "fetch position moved back")
			}
			if ahead.bytes >= lookaheadBytes {
				break
			}
			// Without a context, the client returns only what has arrived.
			if more, err = s.pollRecords(ctx, nil, c, name, state); err != nil {
				return nil, err
			}
			if len(more) == 0 {
				break
			}
		}
		records = ahead.take(s.cfg.PollRecords)
	}
	if len(records) == 0 {
		c.AllowRebalance()
		return nil, nil
	}
	now := time.Now()
	p := &poll{records: records, deadline: now.Add(s.cfg.deadline()), lastCommit: now}
	var items []delivery.Item
	for _, r := range p.records {
		e, err := s.decode(r)
		if err != nil {
			return nil, unusable(r, err)
		}
		if e.Id == "" {
			if err := state.identify(e, r); err != nil {
				return nil, err
			}
		}
		size := uint64(proto.Size(e))
		if size > session.MaxEvent {
			return nil, unusable(r, errTooLarge)
		}
		p.events = append(p.events, e)
		items = append(items, delivery.Item{Partition: r.Partition, Offset: r.Offset, Size: size})
	}
	var page *delivery.Page
	if s.cfg.Subscriptions[name].Ordering == "key" {
		var keys [][]byte
		for _, r := range p.records {
			keys = append(keys, r.Key)
		}
		page, err = delivery.NewKeyed(items, keys, w)
	} else {
		page, err = delivery.New(items, w, ahead != nil)
	}
	if err != nil {
		return nil, status.Error(codes.ResourceExhausted, "invalid poll")
	}
	for i, r := range p.records {
		if len(state.tried) == 0 {
			break
		}
		if tries := state.tried[position(r)]; tries > 0 {
			page.Tried(i, tries)
		}
	}
	p.Page = page
	return p, nil
}

func (p *poll) commit(ctx context.Context, c *kgo.Client, s *server, name string, state *recoveryState, retry bool) error {
	p.retryAt = time.Time{}
	return p.Commit(func(indices []int) error {
		var records []*kgo.Record
		for _, i := range indices {
			records = append(records, p.records[i])
		}
		wait, cancel := context.WithTimeout(ctx, min(time.Until(p.deadline), 3*time.Second))
		defer cancel()
		_, finish := s.metrics.begin(ctx, name, "commit", len(records))
		if err := s.commit(c, wait, records...); err != nil {
			finish(true)
			s.metrics.count(name, "commit", "uncertain", 1)
			if ctx.Err() == nil {
				now := time.Now()
				state.lost(name, "commit", err, now)
				if retry && transient(err) && state.tolerate(now) {
					// Finished work must not expire while the group moves to another
					// broker. With PageSeconds this stays below the rebalance timeout.
					if limit := state.lostAt.Add(outageLimit); limit.After(p.deadline) {
						p.deadline = limit
					}
					p.retryAt = now.Add(250 * time.Millisecond)
					return errRetryCommit
				}
			}
			return status.Error(codes.Unavailable, "commit uncertain")
		}
		finish(false)
		s.metrics.count(name, "commit", "confirmed", 1)
		state.resumed(name, time.Now())
		return nil
	})
}

// Preserve the first terminal handler decision across unrelated transport
// failures. A caller that requested drain or cancelled owns its shutdown.
func (s *server) terminal(ctx context.Context, name string, cfg Subscription, state *recoveryState, p *poll, err error) error {
	if p != nil && p.failure != nil && !p.Draining() && ctx.Err() == nil && interrupted(err) {
		return s.giveUp(ctx, name, cfg, state, p.failure)
	}
	return err
}

func (s *server) Subscribe(stream pb.EventService_SubscribeServer) (err error) {
	first, err := stream.Recv()
	if err != nil {
		return recvError(err)
	}
	req := first.GetOpen()
	name := req.GetBinding().GetName()
	cfg := s.cfg.Subscriptions[name]
	hello, err := s.open(req.GetBinding(), "subscription", cfg.Topic)
	if err != nil {
		new(recoveryState).ended(nil, name, err, false, time.Now())
		return err
	}
	w := session.New([16]byte(hello.Session))
	capacity := req.Capacity
	if capacity == nil || w.Set(capacity.Records, capacity.BytesLimit) != nil {
		return invalid()
	}
	owner, err := s.claimSubscription(stream.Context(), name)
	if err != nil {
		return err
	}
	defer s.active.Delete(name)
	gauge := s.metrics.active.WithLabelValues(name, "subscribe")
	gauge.Inc()
	defer gauge.Dec()
	pending := s.metrics.inflight.WithLabelValues(name)
	defer pending.Set(0)
	value, _ := s.recovery.LoadOrStore(name, &recoveryState{})
	state := value.(*recoveryState)
	if state.absent != nil {
		state.absent.Stop()
	}
	if time.Now().Before(state.waitUntil) {
		return waiting
	}
	var missing atomic.Bool
	checkOffsets := func(_ context.Context, _ *kgo.Client, response *kmsg.OffsetFetchResponse) error {
		if s.cfg.stopOnMissingOffset(cfg) && missingOffset(response) {
			missing.Store(true)
			return errors.New("uninitialized group position")
		}
		return nil
	}
	var c *kgo.Client
	var check chan topicCheck // runs before the first event
	var ahead *lookahead
	var p *poll
	broken := false // a failed or stalled send may still run, and another must not overlap
	defer func() {
		err = s.terminal(stream.Context(), name, cfg, state, p, err)
		state.ended(s.metrics, name, err, stream.Context().Err() != nil, time.Now())
		owner.closing.Store(true)
		// After an error, events can still wait in the application. Keep it from
		// starting them, because leaving the group gives their partitions away.
		if p != nil && p.Pending() > 0 && !p.Draining() && !broken && stream.Context().Err() == nil {
			bounded(stream.Context(), time.Second, func() error {
				return stream.Send(&pb.SubscribeResponse{Frame: &pb.SubscribeResponse_Drain{Drain: &pb.Drain{}}})
			})
		}
		if c != nil {
			c.CloseAllowingRebalance()
		}
		if interrupted(err) && stream.Context().Err() == nil {
			s.expect(name, state)
		}
	}()
	defer w.Invalidate()
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	mode := pb.Ordering_ORDERING_NONE
	switch cfg.Ordering {
	case "partition":
		mode = pb.Ordering_ORDERING_PARTITION
	case "key":
		mode = pb.Ordering_ORDERING_KEY
	}
	opened := &pb.Subscribed{Stream: hello, Ordering: mode, ReturnsUnstarted: true, MaxAttempts: delivery.MaxAttempts}
	if err := stream.Send(&pb.SubscribeResponse{Frame: &pb.SubscribeResponse_Opened{Opened: opened}}); err != nil {
		return err
	}
	s.setStage(name, streamOpen)
	defer s.setStage(name, streamClosed)
	// Only the owning loop reports readiness. A late callback from a retired
	// client cannot qualify its replacement. Idle group members count too.
	var joined atomic.Bool
	admitted := false
	ch := make(chan input, 1)
	go receive(ctx, stream, ch)
	stop := s.stop
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !admitted && check == nil && joined.Load() && !owner.closing.Load() && !missing.Load() {
			admitted = true
			s.setStage(name, streamJoined)
		}
		if c != nil && check == nil && p == nil && capacity.Records > 0 && capacity.BytesLimit > 0 && !owner.closing.Load() {
			state.recovered(s.metrics, name, time.Now())
		}
		if p != nil {
			if time.Now().After(p.deadline) {
				if p.retrying() {
					return status.Error(codes.Unavailable, "commit uncertain")
				}
				if p.failure != nil {
					// A slow handler must not turn a failure into a reconnect.
					return s.giveUp(ctx, name, cfg, state, p.failure)
				}
				return s.expired(ctx, name, cfg, state, p)
			}
			if !time.Now().Before(p.retryAt) && (p.retrying() || p.Done() || p.Stalled() || w.Drained() || time.Since(p.lastCommit) >= 250*time.Millisecond) {
				// Shutdown and blocked partitions keep their prompt outcome.
				retry := !owner.closing.Load() && p.failure == nil
				if err := p.commit(ctx, c, s, name, state, retry); err == errRetryCommit {
					continue
				} else if err != nil {
					return err
				}
				p.lastCommit = time.Now()
				// A requested stop stays a normal stop. The event comes again later.
				if p.Stalled() && !w.Drained() {
					return s.giveUp(ctx, name, cfg, state, p.failure)
				}
				if p.Done() {
					state.progress = true
					c.AllowRebalance()
					p = nil
				}
			}
		}
		if w.Drained() && (p == nil || !p.retrying()) {
			return stream.Send(&pb.SubscribeResponse{Frame: &pb.SubscribeResponse_Drained{Drained: &pb.Drained{}}})
		}
		var in input
		select {
		case <-stop:
			stop = nil
			if !owner.closing.Swap(true) {
				s.setStage(name, streamOpen)
				w.Drain()
				if err := bounded(ctx, time.Second, func() error {
					return stream.Send(&pb.SubscribeResponse{Frame: &pb.SubscribeResponse_Drain{Drain: &pb.Drain{}}})
				}); err != nil {
					return err
				}
			}
			continue
		case in = <-ch:
		default:
			if check == nil && !owner.closing.Load() && capacity.Records > 0 && capacity.BytesLimit > 0 {
				if p == nil {
					// Opening with no credit must not join a group or block shutdown on Kafka.
					if c == nil {
						// One bounded page per ownership interval. No poll or commit survives a
						// rebalance boundary. Abandoning a page always closes this consumer.
						// Allow one fetch per broker, which is -1. Zero would fetch only
						// during a poll and delay events on quiet topics. With fewer slots than leaders, an idle
						// broker can hold a slot for its whole wait and stall the others.
						opts := []kgo.Opt{kgo.ConsumerGroup(cfg.Group), kgo.ConsumeTopics(cfg.Topic),
							kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) { joined.Store(true) }),
							kgo.FetchIsolationLevel(kgo.ReadCommitted()),
							kgo.DisableAutoCommit(), kgo.OnOffsetsFetched(checkOffsets), kgo.ConsumeResetOffset(kgo.NoResetOffset().AtStart()), kgo.BlockRebalanceOnPoll(),
							kgo.RebalanceTimeout(45 * time.Second), kgo.SessionTimeout(sessionTimeout), kgo.MaxConcurrentFetches(-1), kgo.FetchMaxWait(quietFetch), kgo.FetchMaxBytes(4 << 20), kgo.FetchMaxPartitionBytes(partitionFetch)}
						if cfg.Ordering != "none" {
							ahead = newLookahead()
							opts = append(opts, ahead.options()...)
						}
						c, err = s.newConsumer(name, opts...)
						if err != nil {
							return status.Error(codes.Internal, "consumer configuration")
						}
						// Joining the group takes longer, so it does not wait for this.
						check = make(chan topicCheck, 1)
						go func() { check <- s.findTopics(ctx, name, cfg) }()
						continue
					}
					p, err = s.fetch(ctx, c, w, name, state, ahead)
					if missing.Load() {
						s.metrics.count(name, "fetch", "missing_offset", 1)
						log.Printf("event=offset_missing subscription=%q", name)
						return status.Error(codes.FailedPrecondition, "the group has no saved position for at least one partition. MissingOffset earliest would start with the oldest event there")
					}
					if p != nil {
						s.observePoll(name, p.records)
						prev := state.lastWarning
						now := time.Now()
						state.watch(name, cfg, p, now)
						if prev != state.lastWarning {
							s.metrics.count(name, "recovery", "retention_risk", 1)
						}
						var oldest time.Time
						for _, r := range p.records {
							if !r.Timestamp.IsZero() && (oldest.IsZero() || r.Timestamp.Before(oldest)) {
								oldest = r.Timestamp
							}
						}
						if !oldest.IsZero() {
							s.metrics.age.WithLabelValues(name).Observe(max(0, now.Sub(oldest).Seconds()))
						}
					}
					if err != nil {
						s.metrics.count(name, "fetch", "error", 1)
						return err
					}
					continue
				}
				batch, err := p.Next(time.Now(), 64)
				if err != nil {
					return status.Error(codes.ResourceExhausted, "delivery exceeds capacity")
				}
				if len(batch) > 0 {
					b := &pb.Deliveries{}
					for _, x := range batch {
						b.Records = append(b.Records, &pb.Delivery{Token: []byte(x.Token), Event: p.events[x.Index], Attempt: uint32(x.Attempt)})
					}
					response := &pb.SubscribeResponse{Frame: &pb.SubscribeResponse_Batch{Batch: b}}
					pending.Set(float64(p.Pending()))
					span, finish := s.metrics.begin(ctx, name, "deliver", len(batch))
					for _, d := range b.Records {
						linkEvent(span, d.Event)
					}
					err = bounded(ctx, time.Until(p.deadline), func() error { return stream.Send(response) })
					finish(err != nil)
					if err == nil {
						s.metrics.count(name, "deliver", "sent", len(batch))
					}
					if err != nil {
						broken = true
						return err
					}
					continue
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case found := <-check:
				if found.err != nil {
					return found.err
				}
				state.started(found.id, time.Now())
				check = nil
				continue
			case in = <-ch:
			case <-ticker.C:
				continue
			}
		}
		if in.err != nil {
			return recvError(in.err)
		}
		switch {
		case in.msg.GetDrain() != nil:
			owner.closing.Store(true)
			s.setStage(name, streamOpen)
			w.Drain()
		case in.msg.GetCapacity() != nil:
			capacity = in.msg.GetCapacity()
			// A drain from this side can cross with the application's first credit.
			if err := w.Set(capacity.Records, capacity.BytesLimit); err != nil && err != session.ErrDraining {
				return invalid()
			}
		case in.msg.GetResults() != nil:
			if err := s.resolve(ctx, name, cfg, state, p, in.msg.GetResults()); err != nil {
				return err
			}
			if p != nil {
				pending.Set(float64(p.Pending()))
			}
		default:
			return invalid()
		}
	}
}
