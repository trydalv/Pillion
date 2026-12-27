// The probe is a deterministic contract peer. It never connects to Kafka.
// Only synthetic data is accepted. Do not deploy it as a sidecar.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"sync"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type writer struct {
	Ref, FramedHex string
	RegistryID     uint32
}
type server struct {
	pb.UnimplementedEventServiceServer
	mu      sync.Mutex
	active  bool
	events  []*pb.Event
	writers map[string]writer
}

func main() {
	var catalog struct {
		ID      string
		Writers []writer
	}
	b, err := os.ReadFile("fixtures/catalog.json")
	if err != nil {
		log.Fatal(err)
	}
	if err = json.Unmarshal(b, &catalog); err != nil || catalog.ID != "transfers-v1" {
		log.Fatal("bad catalog")
	}
	srv := &server{writers: map[string]writer{}}
	for _, w := range catalog.Writers {
		srv.writers[w.Ref] = w
	}
	listener, err := net.Listen("tcp", "127.0.0.1:7000")
	if err != nil {
		log.Fatal(err)
	}
	g := grpc.NewServer(grpc.MaxRecvMsgSize(session.MaxFrame), grpc.MaxSendMsgSize(session.MaxFrame))
	pb.RegisterEventServiceServer(g, srv)
	if err = g.Serve(listener); err != nil {
		log.Fatal(err)
	}
}

func invalid() error { return status.Error(codes.InvalidArgument, "invalid frame") }
func open(o *pb.Open) (*pb.Opened, error) {
	if o == nil || o.Name == "" {
		return nil, invalid()
	}
	if o.Name != "transfers" {
		return nil, status.Error(codes.PermissionDenied, "unknown binding")
	}
	if o.Catalog != "transfers-v1" {
		return nil, status.Error(codes.FailedPrecondition, "catalog mismatch")
	}
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return nil, status.Error(codes.Internal, "session unavailable")
	}
	return &pb.Opened{Session: id, Minor: 0, Limits: &pb.Limits{
		MaxFrameBytes: session.MaxFrame, MaxEventBytes: session.MaxEvent, MaxBatchRecords: session.MaxBatch,
		Ceiling: &pb.Window{Records: session.MaxRecords, BytesLimit: session.MaxBytes},
	}}, nil
}

func (srv *server) accept(item *pb.Submission) *pb.Receipt {
	r := &pb.Receipt{Attempt: item.Attempt, Outcome: pb.Publication_PUBLICATION_REJECTED, Reason: "INVALID_EVENT"}
	e := item.Event
	if e == nil || e.Id == "" || len(e.Id) > 128 || e.Source != "" || proto.Size(e) > session.MaxEvent {
		return r
	}
	for _, h := range e.Headers {
		if h.Name == "" {
			return r
		}
	}
	if e.Payload == nil {
		if e.Writer != "" {
			return r
		}
	} else {
		w, ok := srv.writers[e.Writer]
		if !ok {
			r.Reason = "UNKNOWN_WRITER"
			return r
		}
		wire, err := session.Frame(w.RegistryID, e.Payload)
		if err != nil || hex.EncodeToString(wire) != w.FramedHex {
			return r
		}
		id, datum, err := session.Unframe(wire)
		if err != nil || id != w.RegistryID {
			return r
		}
		e.Payload = datum
	}
	r.Reason = ""
	if e.Id == "simulate-unknown" {
		r.Outcome = pb.Publication_PUBLICATION_UNKNOWN
		r.Reason = "DELIVERY_UNCERTAIN"
		return r
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.events) >= 64 {
		r.Reason = "PROBE_FULL"
		return r
	}
	copyEvent := proto.Clone(e).(*pb.Event)
	copyEvent.Source = "urn:bench"
	srv.events = append(srv.events, copyEvent)
	r.Outcome = pb.Publication_PUBLICATION_PUBLISHED
	return r
}

func (srv *server) Publish(stream grpc.BidiStreamingServer[pb.PublishRequest, pb.PublishResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return endError(err)
	}
	hello, err := open(first.GetOpen())
	if err != nil {
		return err
	}
	if err = stream.Send(&pb.PublishResponse{Frame: &pb.PublishResponse_Opened{Opened: hello}}); err != nil {
		return err
	}
	var last uint64
	for {
		msg, err := stream.Recv()
		if err != nil {
			return endError(err)
		}
		if msg.GetDrain() != nil {
			return stream.Send(&pb.PublishResponse{Frame: &pb.PublishResponse_Drained{Drained: &pb.Drained{}}})
		}
		records := msg.GetBatch().GetRecords()
		if len(records) == 0 || len(records) > session.MaxBatch {
			return invalid()
		}
		// Validate the full batch envelope before accepting even its first item.
		for _, item := range records {
			if item.GetAttempt() <= last {
				return invalid()
			}
			last = item.Attempt
		}
		receipts := &pb.Receipts{}
		for _, item := range records {
			receipts.Records = append(receipts.Records, srv.accept(item))
		}
		if err = stream.Send(&pb.PublishResponse{Frame: &pb.PublishResponse_Receipts{Receipts: receipts}}); err != nil {
			return err
		}
	}
}

func endError(err error) error {
	if err == io.EOF {
		return status.Error(codes.FailedPrecondition, "closed before drain")
	}
	return err
}

func setCapacity(window *session.Window, c *pb.Window) error {
	if c == nil || window.Set(c.Records, c.BytesLimit) != nil {
		return invalid()
	}
	return nil
}

func (srv *server) Subscribe(stream grpc.BidiStreamingServer[pb.SubscribeRequest, pb.SubscribeResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return endError(err)
	}
	req := first.GetOpen()
	hello, err := open(req.GetBinding())
	if err != nil {
		return err
	}
	window := session.New([16]byte(hello.Session))
	if err = setCapacity(window, req.Capacity); err != nil {
		return err
	}
	srv.mu.Lock()
	if srv.active {
		srv.mu.Unlock()
		return status.Error(codes.AlreadyExists, "subscription in use")
	}
	srv.active = true
	// Replay a fresh snapshot per test session. No persistent group state.
	queue := append([]*pb.Event(nil), srv.events...)
	srv.mu.Unlock()
	defer func() { srv.mu.Lock(); srv.active = false; srv.mu.Unlock() }()
	opened := &pb.Subscribed{Stream: hello, Ordering: pb.Ordering_ORDERING_NONE}
	if err = stream.Send(&pb.SubscribeResponse{Frame: &pb.SubscribeResponse_Opened{Opened: opened}}); err != nil {
		return err
	}
	pending := map[string]*pb.Event{}
	draining := false
	for {
		if window.Drained() {
			return stream.Send(&pb.SubscribeResponse{Frame: &pb.SubscribeResponse_Drained{Drained: &pb.Drained{}}})
		}
		if !draining && len(queue) > 0 {
			token, err := window.Issue(uint64(proto.Size(queue[0])))
			if errors.Is(err, session.ErrLimit) {
				return status.Error(codes.ResourceExhausted, "event exceeds window")
			}
			if err == nil {
				e := queue[0]
				queue = queue[1:]
				pending[token] = e
				batch := &pb.Deliveries{Records: []*pb.Delivery{{Token: []byte(token), Event: e}}}
				if err = stream.Send(&pb.SubscribeResponse{Frame: &pb.SubscribeResponse_Batch{Batch: batch}}); err != nil {
					return err
				}
				continue
			}
		}
		msg, err := stream.Recv()
		if err != nil {
			return endError(err)
		}
		switch {
		case msg.GetCapacity() != nil:
			if err = setCapacity(window, msg.GetCapacity()); err != nil {
				return err
			}
		case msg.GetDrain() != nil:
			draining = true
			window.Drain()
		case msg.GetResults() != nil:
			results := msg.GetResults().Records
			if len(results) == 0 || len(results) > session.MaxBatch {
				return invalid()
			}
			for _, r := range results {
				if len(r.Token) == 0 || len(r.Token) > 64 || len(r.Reason) > 64 {
					return invalid()
				}
				switch r.Outcome {
				case pb.Processing_PROCESSING_SUCCESS, pb.Processing_PROCESSING_RETRY, pb.Processing_PROCESSING_REJECT:
				default:
					return invalid()
				}
			}
			for _, r := range results {
				token := string(r.Token)
				if !window.Release(token) {
					continue
				}
				if r.Outcome == pb.Processing_PROCESSING_RETRY {
					queue = append(queue, pending[token])
				}
				delete(pending, token)
			}
		default:
			return invalid()
		}
	}
}
