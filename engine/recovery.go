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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Subscription ownership (server.active) serializes access across reconnects.
type recoveryState struct {
	breaker     delivery.Breaker
	lastWarning time.Time
	lostAt      time.Time
	lastFailure string
	// Set while an event that failed for the last time holds the subscription.
	blockedAt time.Time
	progress  bool // A clean page was committed since the last block.
	// The topic that this stream reads. A new topic can have the name of a deleted one.
	topicID [16]byte
	// No new consumer before this time, with OnFailure "wait".
	waitUntil time.Time
	logged    int
	logStart  time.Time
	// The last reason why a stream ended that the SDK opens again by itself.
	lastEnd   string
	endLogged time.Time
	// Failed attempts at events that are not finished yet. They count across streams.
	tried map[delivery.Position]int
	// Runs out if the application never opens the subscription again.
	absent *time.Timer
}

var (
	// How long a waiting subscription pauses before it tries the event again.
	failureWait = 30 * time.Second
	// How long a stream has to read its topic before the blocked signal clears.
	steadyAfter = time.Minute
	// How long the application has to open an interrupted subscription again. The SDK
	// waits up to five seconds between its attempts.
	absentAfter = 30 * time.Second
)

var waiting = status.Error(codes.Unavailable, "waiting after failed attempts")

// block records that an event failed for the last time.
func (r *recoveryState) block(m *telemetry, name string, now time.Time) {
	r.blockedAt = now
	r.progress = false
	m.block(name, 1)
}

// recovered clears the signal once the stream has worked for a while. The event may
// also have moved to another pod, which this one cannot see.
func (r *recoveryState) recovered(m *telemetry, name string, now time.Time) {
	if r.progress && r.lostAt.IsZero() && !r.blockedAt.IsZero() && now.Sub(r.blockedAt) >= steadyAfter {
		r.blockedAt = time.Time{}
		m.block(name, 0)
	}
}

// carry remembers the attempts at an event for the next stream. Without that, an
// event that no stream can finish would start from the beginning each time.
func (r *recoveryState) carry(record *kgo.Record, tries int) bool {
	if r.tried == nil {
		r.tried = map[delivery.Position]int{}
	}
	pos := position(record)
	if _, known := r.tried[pos]; !known && len(r.tried) >= 1000 {
		// Other pods can finish records. We cannot safely guess which ones.
		return false
	}
	r.tried[pos] = tries
	return true
}

var historyFull = status.Error(codes.ResourceExhausted, "retry history full at 1000 positions, check group ownership before restarting the sidecar")

func position(r *kgo.Record) delivery.Position {
	return delivery.Position{Partition: r.Partition, Offset: r.Offset}
}

// failed logs an attempt. In an outage every event fails, so there is a limit.
// The metric counts them all.
func (r *recoveryState) failed(name string, record *kgo.Record, d decision, now time.Time) {
	const lines = 30
	if now.Sub(r.logStart) >= 10*time.Second {
		r.logStart, r.logged = now, 0
	}
	if r.logged++; r.logged <= lines {
		log.Printf("event=handler_failed subscription=%q partition=%d offset=%d attempt=%d reason=%s", name, record.Partition, record.Offset, d.tries, reasonCode(d.reason))
	} else if r.logged == lines+1 {
		log.Printf("event=handler_failed_more subscription=%q", name)
	}
}

// Applications send the type of an exception. Anything that looks like free text
// could contain customer data and stays out of the log.
func reasonCode(reason string) string {
	if reason == "" {
		return "NONE"
	}
	for _, c := range reason {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '$' && c != '.' {
			return "OTHER"
		}
	}
	return reason
}

// A failure is why the stream has to end. The token tells the SDK which of its
// events caused it.
type failure struct{ reason, token string }

// giveUp ends the stream. By default the application gets the reason, and the
// subscription ends there too. With "wait" the SDK reconnects instead, and gets
// the event again after the pause.
func (s *server) giveUp(ctx context.Context, name string, cfg Subscription, state *recoveryState, f *failure) error {
	if cfg.OnFailure == "wait" {
		state.waitUntil = time.Now().Add(failureWait)
		log.Printf("event=subscription_waiting subscription=%q seconds=%d", name, int(failureWait/time.Second))
		return waiting
	}
	_ = grpc.SetTrailer(ctx, metadata.Pairs("sidecar-token-bin", f.token)) // the reason alone is enough
	return status.Error(codes.Aborted, f.reason)
}

// expired ends a page that ran out of time. The event that the application has had
// for the longest counts as failed, and the last attempt ends the subscription.
// Events behind it may not have started, so they keep their attempts.
func (s *server) expired(ctx context.Context, name string, cfg Subscription, state *recoveryState, p *poll) error {
	oldest, ok := p.Oldest()
	if !ok {
		return status.Error(codes.DeadlineExceeded, "poll processing expired")
	}
	r, now := p.records[oldest.Index], time.Now()
	s.metrics.count(name, "handler", "timeout", 1)
	state.failed(name, r, decision{tries: oldest.Attempt, reason: "TIMEOUT"}, now)
	if oldest.Attempt < delivery.MaxAttempts {
		if !state.carry(r, oldest.Attempt) {
			return historyFull
		}
		return status.Error(codes.DeadlineExceeded, "poll processing expired")
	}
	s.blockEvent(name, state, r, oldest.Attempt, now)
	return s.giveUp(ctx, name, cfg, state, &failure{fmt.Sprintf("the event at partition %d offset %d was not finished within %d seconds, %d times",
		r.Partition, r.Offset, s.cfg.PageSeconds, oldest.Attempt), oldest.Token})
}

// blockEvent records that an event had its last attempt.
func (s *server) blockEvent(name string, state *recoveryState, r *kgo.Record, tries int, now time.Time) {
	delete(state.tried, position(r)) // it starts from the beginning after a repair
	s.metrics.count(name, "recovery", "blocked", 1)
	log.Printf("event=record_blocked subscription=%q partition=%d offset=%d attempts=%d", name, r.Partition, r.Offset, tries)
	state.block(s.metrics, name, now)
}

// expect watches for the application after an interruption. A handler that never
// returns keeps the SDK from opening the subscription again, and nobody would notice.
func (s *server) expect(name string, state *recoveryState) {
	state.absent = time.AfterFunc(absentAfter, func() {
		owner := &subscriptionOwner{ctx: context.Background()}
		owner.closing.Store(true) // the SDK tries again if it comes just now
		if _, busy := s.active.LoadOrStore(name, owner); busy {
			return
		}
		defer s.active.Delete(name)
		select {
		case <-s.stop:
			return
		default:
		}
		log.Printf("event=subscription_missing subscription=%q seconds=%d", name, int(absentAfter/time.Second))
		state.block(s.metrics, name, time.Now())
	})
}

// interrupted tells whether the SDK opens the subscription again by itself.
func interrupted(err error) bool {
	code := status.Code(err)
	return err != waiting && (code == codes.Unavailable || code == codes.DeadlineExceeded)
}

// ended says why a stream is over. After some errors the SDK opens the next one by
// itself, so the same reason comes only once a minute. Any other error needs
// somebody to act, and the signal stays until the subscription works again.
func (r *recoveryState) ended(m *telemetry, name string, err error, left bool, now time.Time) {
	reason := status.Convert(err)
	switch code := reason.Code(); {
	case left:
		log.Printf("event=subscription_closed subscription=%q reason=application_left", name)
	case err == nil:
		log.Printf("event=subscription_closed subscription=%q reason=drained", name)
	case err == waiting:
		// Already in the log as subscription_waiting.
	case interrupted(err):
		if reason.Message() != r.lastEnd || now.Sub(r.endLogged) >= time.Minute {
			r.lastEnd, r.endLogged = reason.Message(), now
			log.Printf("event=subscription_interrupted subscription=%q reason=%q", name, reason.Message())
		}
	default:
		r.block(m, name, now)
		log.Printf("event=subscription_stopped subscription=%q code=%s reason=%q", name, code, reason.Message())
	}
}

// refused recognizes answers that another attempt cannot change. The Kafka client
// would try again without end.
func refused(err error) error {
	switch {
	case errors.Is(err, kerr.TopicAuthorizationFailed):
		return status.Error(codes.PermissionDenied, "Kafka does not allow the sidecar to read the topic")
	case errors.Is(err, kerr.GroupAuthorizationFailed):
		return status.Error(codes.PermissionDenied, "Kafka does not allow the sidecar to use the consumer group")
	case errors.Is(err, kerr.SaslAuthenticationFailed):
		return status.Error(codes.Unauthenticated, "Kafka does not accept the credentials of the sidecar")
	}
	return nil
}

type topicCheck struct {
	id  [16]byte
	err error // why the subscription can never start
}

// findTopics waits until Kafka has the topic and the quarantine topic. Without the
// second one, handlers would work on events that the subscription cannot finish.
func (s *server) findTopics(ctx context.Context, name string, cfg Subscription) topicCheck {
	var found topicCheck
	exists := func(topic string) ([16]byte, error) {
		return awaitTopic(ctx, name, topic, func() ([16]byte, error) { return topicID(ctx, s.producer, topic) })
	}
	if found.id, found.err = exists(cfg.Topic); found.err != nil || cfg.QuarantineTopic == "" {
		return found
	}
	if _, err := exists(cfg.QuarantineTopic); err != nil {
		found.err = status.Errorf(status.Code(err), "the quarantine topic cannot be used: %s", status.Convert(err).Message())
	}
	return found
}

// started notes which topic the stream reads. Attempts belong to events of that topic.
func (r *recoveryState) started(id [16]byte, now time.Time) {
	if r.topicID != id {
		r.topicID, r.tried = id, nil
		r.breaker = delivery.Breaker{}
		r.progress = false
	}
	if !r.blockedAt.IsZero() {
		r.blockedAt = now // from here on, the stream has to prove that it recovered
	}
}

// How long Kafka has to call a topic unknown before the subscription stops. A broker
// that has just started, or a topic that is brand new, can need a moment.
var topicWait = 10 * time.Second

// awaitTopic returns the ID of a topic, or why a subscription can never start.
// The Kafka client would wait for a missing topic without a word. It also hides that
// it cannot reach Kafka, so the log says that once a minute.
func awaitTopic(ctx context.Context, name, topic string, ask func() ([16]byte, error)) (id [16]byte, err error) {
	var since, silence, logged time.Time
	for {
		asked := time.Now()
		id, err = ask()
		switch {
		case err == nil:
			return id, nil
		case errors.Is(err, kerr.UnknownTopicOrPartition):
			silence = time.Time{}
			if since.IsZero() {
				since = time.Now()
			}
			if time.Since(since) >= topicWait {
				return id, status.Errorf(codes.FailedPrecondition, "Kafka has no topic %q", topic)
			}
		case errors.Is(err, kerr.InvalidTopicException):
			return id, status.Errorf(codes.FailedPrecondition, "Kafka does not accept %q as the name of a topic", topic)
		case refused(err) != nil:
			return id, refused(err)
		default:
			since = time.Time{} // an outage says nothing about the topic
			if silence.IsZero() {
				silence = asked
			}
			now := time.Now()
			if ctx.Err() == nil && now.Sub(silence) >= topicWait && now.Sub(logged) >= time.Minute {
				logged = now
				log.Printf("event=kafka_unreachable subscription=%q reason=%s seconds=%d", name, failureReason(err), int(now.Sub(silence)/time.Second))
			}
		}
		select {
		case <-ctx.Done():
			return id, ctx.Err()
		case <-time.After(min(time.Second, topicWait)):
		}
	}
}

// identify names an event that another application wrote.
func (r *recoveryState) identify(e *pb.Event, record *kgo.Record) error {
	if r.topicID == [16]byte{} {
		return status.Error(codes.FailedPrecondition, "Kafka gives the topic no ID, so events without the headers "+idHeader+" and "+sourceHeader+" cannot be told apart")
	}
	foreign(e, r.topicID, record)
	return nil
}

func topicError(ctx context.Context, c *kgo.Client, topic string) error {
	_, err := topicID(ctx, c, topic)
	return err
}

// topicID asks Kafka about one topic. It never creates one. Kafka before 2.8 has no
// IDs and answers with zeros.
func topicID(ctx context.Context, c *kgo.Client, topic string) (id [16]byte, err error) {
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	asked := kmsg.NewMetadataRequestTopic()
	asked.Topic = &topic
	req.Topics = append(req.Topics, asked)
	resp, err := req.RequestWith(ctx, c)
	if err != nil {
		return id, err
	}
	if len(resp.Topics) != 1 {
		return id, errors.New("Kafka answered for another topic")
	}
	return resp.Topics[0].TopicID, kerr.ErrorForCode(resp.Topics[0].ErrorCode)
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
	if err != nil {
		return err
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
	if problem := quarantineProblem(err); problem != "" {
		s.metrics.count(name, "quarantine", "refused", 1)
		log.Printf("event=quarantine_refused subscription=%q partition=%d offset=%d reason=%q", name, r.Partition, r.Offset, problem)
		return err
	}
	if err != nil {
		s.metrics.count(name, "quarantine", "uncertain", 1)
		log.Printf("event=quarantine_uncertain subscription=%q partition=%d offset=%d", name, r.Partition, r.Offset)
		return err
	}
	s.metrics.count(name, "quarantine", "confirmed", 1)
	log.Printf("event=quarantine_confirmed subscription=%q partition=%d offset=%d", name, r.Partition, r.Offset)
	return nil
}

// quarantineProblem recognizes answers that another attempt cannot change.
func quarantineProblem(err error) string {
	switch {
	case errors.Is(err, kerr.MessageTooLarge):
		return "it is too large for quarantine"
	case errors.Is(err, kerr.UnknownTopicOrPartition), errors.Is(err, kerr.UnknownTopicID):
		return "Kafka does not have the quarantine topic"
	case errors.Is(err, kerr.TopicAuthorizationFailed):
		return "Kafka does not allow the sidecar to write to the quarantine topic"
	}
	return ""
}

type decision struct {
	token        string
	index, tries int
	result       delivery.Outcome
	reason       string
}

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
		work = append(work, decision{token, i, n, outcome, r.Reason})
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
	quarantines := cfg.Ordering == "none" && cfg.QuarantineTopic != ""
	// Assess the entire frame before any quarantine write. Expired tokens and
	// repeated replies never count toward the threshold.
	var outage *failure
	for _, d := range work {
		if d.result == delivery.Success || d.result == delivery.Unstarted {
			continue
		}
		r := p.records[d.index]
		state.failed(name, r, d, now)
		if d.result == delivery.Reject && quarantines && state.breaker.Fail(position(r), now) {
			outage = &failure{"five events were rejected within ten seconds", d.token}
		}
	}
	if outage != nil {
		s.metrics.count(name, "recovery", "outage", 1)
		log.Printf("event=handler_outage subscription=%q", name)
		state.block(s.metrics, name, now)
		return s.giveUp(ctx, name, cfg, state, outage)
	}
	// An uncertain write must not discard terminal decisions elsewhere in this
	// frame. Leave that token unresolved and finish assessing the other results.
	var pending error
	for _, d := range work {
		r, problem := p.records[d.index], ""
		if d.result == delivery.Reject && quarantines {
			if err := s.quarantine(ctx, name, cfg, p, d.index, d.tries); err == nil {
				d.result = delivery.Success
			} else if problem = quarantineProblem(err); problem == "" {
				if d.tries < delivery.MaxAttempts {
					if !state.carry(r, d.tries) {
						pending = historyFull
					} else if pending == nil {
						pending = status.Error(codes.Unavailable, "quarantine unconfirmed")
					}
					continue
				}
				problem = fmt.Sprintf("Kafka did not confirm it in quarantine, %d times", d.tries)
			}
		}
		if err := p.Resolve(d.token, d.result, now); errors.Is(err, delivery.ErrBlocked) {
			s.blockEvent(name, state, r, d.tries, now)
			if p.failure == nil {
				reason := fmt.Sprintf("the event at partition %d offset %d failed %d times", r.Partition, r.Offset, d.tries)
				if d.result == delivery.Reject {
					reason = fmt.Sprintf("the event at partition %d offset %d was rejected", r.Partition, r.Offset)
				}
				if problem != "" {
					reason += ", and " + problem
				}
				p.failure = &failure{reason, d.token}
			}
			p.Block(d.token)
		} else if err != nil {
			return fmt.Errorf("delivery result: %w", err)
		} else if d.result == delivery.Success {
			delete(state.tried, position(r))
		} else if d.result == delivery.Retry && !state.carry(r, d.tries) {
			pending = historyFull
		}
	}
	return pending
}
