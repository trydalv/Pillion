package main

import (
	"context"
	"errors"
	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"io"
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
func (s *server) decode(r *kgo.Record) (*pb.Event, error) {
	id, data, err := session.Unframe(r.Value)
	if err != nil {
		return nil, err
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
			return nil, invalid()
		}
	}
	for _, h := range r.Headers {
		if !utf8.ValidString(h.Key) || h.Key == "" {
			return nil, invalid()
		}
		switch h.Key {
		case idHeader:
			if e.Id != "" || len(h.Value) == 0 || len(h.Value) > 128 || !utf8.Valid(h.Value) {
				return nil, invalid()
			}
			e.Id = string(h.Value)
		case sourceHeader:
			if e.Source != "" || len(h.Value) == 0 || !utf8.Valid(h.Value) {
				return nil, invalid()
			}
			e.Source = string(h.Value)
		default:
			e.Headers = append(e.Headers, &pb.Header{Name: h.Key, Value: h.Value})
		}
	}
	if e.Id == "" || e.Source == "" {
		return nil, invalid()
	}
	return e, nil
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

func (s *server) Publish(stream pb.EventService_PublishServer) error {
	select {
	case s.publishers <- struct{}{}:
		defer func() { <-s.publishers }()
	default:
		return status.Error(codes.ResourceExhausted, "publisher limit")
	}
	first, err := stream.Recv()
	if err != nil {
		return recvError(err)
	}
	binding := first.GetOpen().GetName()
	topic := s.cfg.Destinations[binding]
	hello, err := s.open(first.GetOpen(), topic)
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
			wg.Add(1)
			s.producer.Produce(stream.Context(), r, func(_ *kgo.Record, err error) {
				defer wg.Done()
				if errors.Is(err, kerr.MessageTooLarge) {
					// Refused by the client or the broker, so certainly not stored.
					receipt.Reason = "EVENT_TOO_LARGE"
				} else if err != nil {
					receipt.Outcome = pb.Publication_PUBLICATION_UNKNOWN
					receipt.Reason = "DELIVERY_UNCERTAIN"
				} else {
					receipt.Outcome = pb.Publication_PUBLICATION_PUBLISHED
				}
			})
		}
		wg.Wait()
		var published, rejected, unknown int
		for _, r := range receipts.Records {
			switch r.Outcome {
			case pb.Publication_PUBLICATION_PUBLISHED:
				published++
			case pb.Publication_PUBLICATION_REJECTED:
				rejected++
			default:
				unknown++
			}
		}
		s.metrics.count(binding, "publish", "published", published)
		s.metrics.count(binding, "publish", "rejected", rejected)
		s.metrics.count(binding, "publish", "unknown", unknown)
		finishBatch(rejected+unknown > 0)
		response := &pb.PublishResponse{Frame: &pb.PublishResponse_Receipts{Receipts: receipts}}
		if err := bounded(stream.Context(), s.cfg.deadline(), func() error { return stream.Send(response) }); err != nil {
			return err
		}
	}
}
