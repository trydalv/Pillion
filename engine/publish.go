package main

import (
	"context"
	"errors"
	"fmt"
	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"io"
	"log"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const idHeader = "sidecar.event-id"
const sourceHeader = "sidecar.source"

func (s *server) encode(topic string, e *pb.Event) (*kgo.Record, string) {
	if e == nil || e.Id == "" || len(e.Id) > 128 || e.Source != "" || proto.Size(e) > session.MaxEvent {
		return nil, "INVALID_EVENT"
	}
	var id uint32
	if e.Payload != nil {
		id = s.writers(topic)[e.Writer]
		if id == 0 {
			return nil, "UNKNOWN_WRITER"
		}
	} else if e.Writer != "" {
		return nil, "INVALID_TOMBSTONE"
	}
	wire, err := session.Frame(id, e.Payload)
	if err != nil {
		return nil, "INVALID_EVENT"
	}
	r := &kgo.Record{Topic: topic, Key: e.Key, Value: wire}
	for _, h := range e.Headers {
		if h.Name == "" || strings.HasPrefix(h.Name, "sidecar.") {
			return nil, "INVALID_HEADER"
		}
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: h.Name, Value: h.Value})
	}
	r.Headers = append(r.Headers, kgo.RecordHeader{Key: idHeader, Value: []byte(e.Id)}, kgo.RecordHeader{Key: sourceHeader, Value: []byte(s.cfg.Source)})
	if proto.Size(e)+len(s.cfg.Source)+6 > session.MaxEvent {
		return nil, "EVENT_TOO_LARGE"
	}
	return r, ""
}

// decode leaves the source and ID empty for an event that another application wrote.
// foreign fills them in.
func (s *server) decode(r *kgo.Record) (*pb.Event, error) {
	if len(r.Value) > session.MaxEvent+5 { // the schema ID takes five bytes
		return nil, errTooLarge
	}
	id, data, err := session.Unframe(r.Value)
	if err != nil {
		return nil, errors.New("has no schema ID in front of its value")
	}
	e := &pb.Event{Key: r.Key, Payload: data}
	if data != nil {
		for ref, n := range s.writers(r.Topic) {
			if n == id {
				e.Writer = ref
				break
			}
		}
		if e.Writer == "" {
			return nil, fmt.Errorf("has schema ID %d, which is not configured", id)
		}
	}
	for _, h := range r.Headers {
		if !utf8.ValidString(h.Key) || h.Key == "" {
			return nil, errors.New("has a header without a valid name")
		}
		switch h.Key {
		case idHeader:
			if e.Id != "" || len(h.Value) == 0 || len(h.Value) > 128 || !utf8.Valid(h.Value) {
				return nil, errors.New("has more than one or an invalid header " + idHeader)
			}
			e.Id = string(h.Value)
		case sourceHeader:
			if e.Source != "" || len(h.Value) == 0 || !utf8.Valid(h.Value) {
				return nil, errors.New("has more than one or an invalid header " + sourceHeader)
			}
			e.Source = string(h.Value)
		default:
			e.Headers = append(e.Headers, &pb.Header{Name: h.Key, Value: h.Value})
		}
	}
	if e.Id == "" && e.Source == "" {
		return e, nil
	}
	if e.Id == "" {
		return nil, errors.New("has no header " + idHeader)
	}
	if e.Source == "" {
		return nil, errors.New("has no header " + sourceHeader)
	}
	return e, nil
}

// foreignSource is the source of every event that Pillion did not publish.
const foreignSource = "kafka"

// foreign names an event after its place in Kafka, which stays the same each time it
// is delivered. The ID of the topic is part of it, because a topic that is deleted and
// created again starts from offset 0. Applications store these IDs to recognize
// repeats, so the format must not change.
func foreign(e *pb.Event, topic [16]byte, r *kgo.Record) {
	e.Source = foreignSource
	e.Id = fmt.Sprintf("%x/%d/%d", topic, r.Partition, r.Offset)
}

func recvError(err error) error {
	if err == io.EOF {
		return status.Error(codes.FailedPrecondition, "closed before drain")
	}
	return err
}

// Send may block on HTTP/2 flow control. Returning from the RPC cancels the
// transport and releases the outstanding sender. Never start a second send.
func bounded(ctx context.Context, timeout time.Duration, send func() error) error {
	done := make(chan error, 1)
	go func() { done <- send() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(timeout):
		return status.Error(codes.DeadlineExceeded, "stream stalled")
	}
}

// outcome translates what Kafka said about an event. An event without a partition
// was never sent, so it is certainly not stored.
func outcome(r *kgo.Record, err error) (pb.Publication, string) {
	refused := pb.Publication_PUBLICATION_UNKNOWN
	if r.Partition < 0 {
		refused = pb.Publication_PUBLICATION_REJECTED
	}
	switch {
	case err == nil:
		return pb.Publication_PUBLICATION_PUBLISHED, ""
	case errors.Is(err, kerr.MessageTooLarge):
		// Refused by the client or the broker, so certainly not stored.
		return pb.Publication_PUBLICATION_REJECTED, "EVENT_TOO_LARGE"
	case errors.Is(err, kerr.UnknownTopicOrPartition), errors.Is(err, kerr.UnknownTopicID):
		return refused, "UNKNOWN_TOPIC"
	case errors.Is(err, kerr.TopicAuthorizationFailed):
		return refused, "NOT_AUTHORIZED"
	case errors.Is(err, kerr.SaslAuthenticationFailed):
		return refused, "NOT_AUTHENTICATED"
	}
	return pb.Publication_PUBLICATION_UNKNOWN, "DELIVERY_UNCERTAIN"
}

// Every publish stream can hold a batch of up to 4 MiB, so their number has a limit.
// Most of them publish one event and end within milliseconds, and the next one waits.
const publishStreams = 32

var publishWait = 10 * time.Second

func (s *server) admit(ctx context.Context) error {
	wait := time.NewTimer(publishWait)
	defer wait.Stop()
	select {
	case s.publishers <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stop:
		return status.Error(codes.Unavailable, "stopping")
	case <-wait.C:
		return status.Errorf(codes.ResourceExhausted, "all %d publish streams are in use. Send more events through each of them", publishStreams)
	}
}

func (s *server) Publish(stream pb.EventService_PublishServer) error {
	if err := s.admit(stream.Context()); err != nil {
		return err
	}
	defer func() { <-s.publishers }()
	first, err := stream.Recv()
	if err != nil {
		return recvError(err)
	}
	binding := first.GetOpen().GetName()
	topic := s.cfg.Destinations[binding]
	hello, err := s.open(first.GetOpen(), "destination", topic)
	if err != nil {
		return err
	}
	gauge := s.metrics.active.WithLabelValues(binding, "publish")
	gauge.Inc()
	defer gauge.Dec()
	if err := stream.Send(&pb.PublishResponse{Frame: &pb.PublishResponse_Opened{Opened: hello}}); err != nil {
		return err
	}
	var last uint64
	for {
		msg, err := stream.Recv()
		if err != nil {
			return recvError(err)
		}
		if msg.GetDrain() != nil {
			return stream.Send(&pb.PublishResponse{Frame: &pb.PublishResponse_Drained{Drained: &pb.Drained{}}})
		}
		select {
		case <-s.stop:
			return status.Error(codes.Unavailable, "stopping")
		default:
		}
		batch := msg.GetBatch().GetRecords()
		if len(batch) == 0 || len(batch) > session.MaxBatch {
			return invalid()
		}
		for _, sub := range batch {
			if sub.GetAttempt() <= last {
				return invalid()
			}
			last = sub.Attempt
		}
		span, finishBatch := s.metrics.begin(stream.Context(), binding, "publish", len(batch))
		receipts := &pb.Receipts{}
		var wg sync.WaitGroup
		for _, sub := range batch {
			receipt := &pb.Receipt{Attempt: sub.Attempt, Outcome: pb.Publication_PUBLICATION_REJECTED}
			receipts.Records = append(receipts.Records, receipt)
			linkEvent(span, sub.Event)
			r, reason := s.encode(topic, sub.Event)
			if reason != "" {
				receipt.Reason = reason
				continue
			}
			r.Partition = -1 // the client replaces it as soon as it knows the topic
			wg.Add(1)
			s.producer.Produce(stream.Context(), r, func(r *kgo.Record, err error) {
				defer wg.Done()
				receipt.Outcome, receipt.Reason = outcome(r, err)
			})
		}
		wg.Wait()
		finishBatch(s.recordReceipts(binding, topic, receipts))
		response := &pb.PublishResponse{Frame: &pb.PublishResponse_Receipts{Receipts: receipts}}
		if err := bounded(stream.Context(), s.cfg.deadline(), func() error { return stream.Send(response) }); err != nil {
			return err
		}
	}
}

// A refusal explains a receipt. It must never replace its delivery outcome.
func (s *server) recordReceipts(binding, topic string, receipts *pb.Receipts) bool {
	var published, rejected, unknown, refused int
	problems := map[string]int{}
	for _, r := range receipts.Records {
		switch r.Reason {
		case "UNKNOWN_TOPIC", "NOT_AUTHORIZED", "NOT_AUTHENTICATED":
			// Every event for this topic fails until somebody corrects the cause.
			problems[r.Reason]++
			refused++
		}
		switch r.Outcome {
		case pb.Publication_PUBLICATION_PUBLISHED:
			published++
		case pb.Publication_PUBLICATION_REJECTED:
			rejected++
		default:
			unknown++
		}
	}
	for _, reason := range names(problems) {
		log.Printf("event=publish_refused destination=%q topic=%q reason=%s events=%d", binding, topic, reason, problems[reason])
	}
	s.metrics.count(binding, "publish", "published", published)
	s.metrics.count(binding, "publish", "rejected", rejected)
	s.metrics.count(binding, "publish", "unknown", unknown)
	s.metrics.count(binding, "publish_problem", "refused", refused)
	return rejected+unknown > 0
}
