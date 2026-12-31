package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/delivery"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Subscription ownership (server.active) serializes access across reconnects.
type recoveryState struct {
	breaker     delivery.Breaker
	lastWarning time.Time
	lostAt      time.Time
	lastFailure string
}

// Losing Kafka closes the consumer, and the application reconnects. Several
// attempts can fail before messages flow again, so the pause spans all of them.
func (r *recoveryState) lost(name, operation string, err error, now time.Time) {
	if r.lostAt.IsZero() {
		r.lostAt = now
	}
	// Retries repeat the same failure several times a second.
	if failure := operation + failureReason(err); failure != r.lastFailure {
		r.lastFailure = failure
		log.Printf("event=consumer_lost subscription=%q operation=%s reason=%s", name, operation, failureReason(err))
	}
}

const outageLimit = 25 * time.Second

// Keep the consumer through a short outage. A longer one closes the stream, so
// the application sees it.
func (r *recoveryState) tolerate(now time.Time) bool {
	return now.Sub(r.lostAt) < outageLimit
}

var errRetryCommit = errors.New("commit will be retried")

// Outages that the same consumer can survive. Anything else, including failed
// authentication and an outdated group generation, closes it.
func transient(err error) bool {
	var code *kerr.Error
	if errors.As(err, &code) {
		switch code {
		case kerr.NotCoordinator, kerr.CoordinatorNotAvailable, kerr.CoordinatorLoadInProgress, kerr.RequestTimedOut:
			return true
		}
		return false
	}
	var network net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.As(err, &network)
}

// Without a page, a member that lost its place can safely join again.
func lostMembership(err error) bool {
	return errors.Is(err, kerr.UnknownMemberID) || errors.Is(err, kerr.IllegalGeneration) || errors.Is(err, kerr.RebalanceInProgress)
}

func (r *recoveryState) resumed(name string, now time.Time) {
	if r.lostAt.IsZero() {
		return
	}
	log.Printf("event=consumer_resumed subscription=%q paused_ms=%d", name, now.Sub(r.lostAt).Milliseconds())
	r.lostAt, r.lastFailure = time.Time{}, ""
}

// Fixed names only. Error text can contain broker addresses.
func failureReason(err error) string {
	var code *kerr.Error
	switch {
	case errors.As(err, &code):
		return code.Message
	case errors.Is(err, context.DeadlineExceeded):
		return "TIMEOUT"
	}
	return "CONNECTION"
}

func (r *recoveryState) watch(name string, cfg Subscription, p *poll, now time.Time) {
	if cfg.WarnAgeSeconds == 0 || now.Sub(r.lastWarning) < time.Minute {
		return
	}
	for _, record := range p.records {
		age := now.Sub(record.Timestamp)
		if !record.Timestamp.IsZero() && age >= time.Duration(cfg.WarnAgeSeconds)*time.Second {
			log.Printf("event=retention_risk subscription=%q partition=%d age_seconds=%d", name, record.Partition, int64(age/time.Second))
			r.lastWarning = now
			return
		}
	}
}

func missingOffset(resp *kmsg.OffsetFetchResponse) bool {
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode == 0 && p.Offset < 0 {
				return true
			}
		}
	}
	for _, g := range resp.Groups {
		for _, t := range g.Topics {
			for _, p := range t.Partitions {
				if p.ErrorCode == 0 && p.Offset < 0 {
					return true
				}
			}
		}
	}
	return false
}

// A JSON envelope preserves even a Kafka tombstone as a non-null quarantine
// value. Binary fields retain null versus empty and ordered duplicate headers.
type quarantined struct {
	Version                             int
	Subscription, Group, Topic          string
	Partition                           int32
	Offset                              int64
	Timestamp                           time.Time
	Source, ID, Writer, Catalog, Reason string
	Attempts                            int
	Key, Value                          []byte
	Headers                             []kgo.RecordHeader
}

func (q quarantined) identity() []byte {
	key, _ := json.Marshal([]any{q.Subscription, q.Group, q.Topic, q.Partition, q.Offset})
	return key
}

func (s *server) quarantine(ctx context.Context, name string, cfg Subscription, p *poll, index, attempts int) error {
	r, e := p.records[index], p.events[index]
	q := quarantined{Version: 1, Subscription: name, Group: cfg.Group, Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
		Timestamp: r.Timestamp, Source: e.Source, ID: e.Id, Writer: e.Writer, Catalog: s.cfg.Catalog, Reason: "HANDLER_REJECTED",
		Attempts: attempts, Key: r.Key, Value: r.Value, Headers: r.Headers}
	value, err := json.Marshal(q)
	if err != nil || len(value) > 2<<20 {
		return status.Error(codes.ResourceExhausted, "quarantine envelope too large")
	}
	record := &kgo.Record{Topic: cfg.QuarantineTopic, Key: q.identity(), Value: value}
	wait, cancel := context.WithDeadline(ctx, p.deadline)
	defer cancel()
	result := make(chan error, 1)
	s.producer.Produce(wait, record, func(_ *kgo.Record, err error) { result <- err })
	select {
	case err = <-result:
	case <-wait.Done():
		err = wait.Err()
	}
	if err != nil {
		s.metrics.count(name, "quarantine", "uncertain", 1)
		log.Printf("event=quarantine_uncertain subscription=%q partition=%d offset=%d", name, r.Partition, r.Offset)
		return status.Error(codes.Unavailable, "quarantine unconfirmed")
	}
	s.metrics.count(name, "quarantine", "confirmed", 1)
	log.Printf("event=quarantine_confirmed subscription=%q partition=%d offset=%d", name, r.Partition, r.Offset)
	return nil
}

type decision struct {
	token        string
	index, tries int
	result       delivery.Outcome
}

var unavailable = status.Error(codes.Unavailable, "handler outage cooldown")

func (s *server) resolve(ctx context.Context, name string, cfg Subscription, state *recoveryState, p *poll, b *pb.Results) error {
	if len(b.Records) == 0 || len(b.Records) > session.MaxBatch {
		return invalid()
	}
	now := time.Now()
	var work []decision
	seen := map[string]bool{}
	for _, r := range b.Records {
		if r == nil || len(r.Token) == 0 || len(r.Token) > 64 || len(r.Reason) > 64 {
			return invalid()
		}
		var outcome delivery.Outcome
		switch r.Outcome {
		case pb.Processing_PROCESSING_SUCCESS:
			outcome = delivery.Success
		case pb.Processing_PROCESSING_RETRY:
			outcome = delivery.Retry
		case pb.Processing_PROCESSING_REJECT:
			outcome = delivery.Reject
		case pb.Processing_PROCESSING_NOT_STARTED:
			if p != nil && !p.Draining() {
				return invalid()
			}
			outcome = delivery.Unstarted
		default:
			return invalid()
		}
		token := string(r.Token)
		if p == nil || seen[token] {
			continue
		}
		i, n, ok := p.Active(token)
		if !ok {
			continue
		}
		seen[token] = true
		work = append(work, decision{token, i, n, outcome})
	}
	var success, retry, reject, returned int
	for _, d := range work {
		switch d.result {
		case delivery.Success:
			success++
		case delivery.Retry:
			retry++
		case delivery.Reject:
			reject++
		case delivery.Unstarted:
			returned++
		}
	}
	s.metrics.count(name, "handler", "success", success)
	s.metrics.count(name, "handler", "retry", retry)
	s.metrics.count(name, "handler", "reject", reject)
	s.metrics.count(name, "handler", "returned", returned)
	// Assess the entire frame before any quarantine write. Expired tokens and
	// repeated replies never count toward the failure threshold.
	for _, d := range work {
		if d.result == delivery.Success || d.result == delivery.Unstarted {
			continue
		}
		r := p.records[d.index]
		if state.breaker.Fail(delivery.Position{Partition: r.Partition, Offset: r.Offset}, now) {
			s.metrics.count(name, "recovery", "outage", 1)
			log.Printf("event=handler_outage subscription=%q cooldown_seconds=30", name)
			return unavailable
		}
	}
	for _, d := range work {
		if d.result == delivery.Reject && cfg.Ordering == "none" && cfg.QuarantineTopic != "" {
			if err := s.quarantine(ctx, name, cfg, p, d.index, d.tries); err != nil {
				return err
			}
			d.result = delivery.Success
		}
		if err := p.Resolve(d.token, d.result, now); errors.Is(err, delivery.ErrBlocked) {
			r := p.records[d.index]
			s.metrics.count(name, "recovery", "blocked", 1)
			log.Printf("event=record_blocked subscription=%q partition=%d offset=%d attempts=%d", name, r.Partition, r.Offset, d.tries)
			if cfg.Ordering != "partition" {
				return status.Error(codes.FailedPrecondition, "record unresolved")
			}
			p.Block(d.token)
		} else if err != nil {
			return fmt.Errorf("delivery result: %w", err)
		}
	}
	return nil
}
