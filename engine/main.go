// The sidecar supports isolated development and mounted Confluent credentials.
package main

import (
	"context"
	"crypto/rand"
	"flag"
	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/contract/session"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type server struct {
	pb.UnimplementedEventServiceServer
	cfg        Config
	metrics    *telemetry
	health     *health.Server
	ready      readiness
	catalog    cloud.Catalog
	kafka      []kgo.Opt
	producer   *kgo.Client
	active     sync.Map
	recovery   sync.Map
	commit     func(*kgo.Client, context.Context, ...*kgo.Record) error
	stop       <-chan struct{}
	publishers chan struct{}
}

func start(c Config, stop <-chan struct{}) (*server, error) {
	opts, cat, err := connectivity(c)
	if err != nil {
		return nil, err
	}
	producer, err := newProducer(opts)
	if err != nil {
		return nil, err
	}
	return &server{cfg: c, metrics: newTelemetry(), commit: (*kgo.Client).CommitRecords, catalog: cat, kafka: opts, producer: producer, stop: stop, publishers: make(chan struct{}, publishStreams)}, nil
}

func newProducer(base []kgo.Opt) (*kgo.Client, error) {
	// Brokers refuse record batches over about 1 MiB by default. The client does
	// not split a refused batch, so every event in it would fail.
	//
	// A broker gets 5 seconds to store a batch. After 3 more without an answer it counts
	// as silent, which leaves time for the next leader within the 15 seconds of an event.
	return newKafka(base, kgo.ProduceRequestTimeout(5*time.Second), kgo.RequestTimeoutOverhead(3*time.Second), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ProducerLinger(3*time.Millisecond), kgo.RecordDeliveryTimeout(15*time.Second), kgo.MaxBufferedRecords(session.MaxRecords), kgo.MaxBufferedBytes(session.MaxBytes), kgo.ProducerBatchMaxBytes(1<<20))
}
func (s *server) rpc() *grpc.Server {
	// Far more than there are publish streams, so that a subscription can open while
	// many publishers wait for their turn. The client keeps back what exceeds this.
	g := grpc.NewServer(grpc.MaxRecvMsgSize(session.MaxFrame), grpc.MaxSendMsgSize(session.MaxFrame), grpc.MaxConcurrentStreams(256))
	pb.RegisterEventServiceServer(g, s)
	s.health = health.NewServer()
	healthpb.RegisterHealthServer(g, s.health)
	s.reportReady()
	return g
}
func invalid() error { return status.Error(codes.InvalidArgument, "invalid frame") }
func (s *server) open(o *pb.Open, kind, topic string) (*pb.Opened, error) {
	if o == nil || o.Name == "" {
		return nil, invalid()
	}
	if topic == "" {
		return nil, status.Errorf(codes.PermissionDenied, "the sidecar has no %s named %q", kind, o.Name)
	}
	if o.Catalog != s.cfg.catalogID(topic) {
		return nil, status.Errorf(codes.FailedPrecondition, "catalog mismatch: the application and the sidecar have different schemas for the %s %q", kind, o.Name)
	}
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return nil, status.Error(codes.Internal, "session unavailable")
	}
	return &pb.Opened{Session: id, Limits: &pb.Limits{MaxFrameBytes: session.MaxFrame, MaxEventBytes: session.MaxEvent, MaxBatchRecords: session.MaxBatch, Ceiling: &pb.Window{Records: session.MaxRecords, BytesLimit: session.MaxBytes}}}, nil
}

// The build of the image sets this. See deployment/confluent/Dockerfile.
var version = "dev"

func main() {
	action := flag.String("action", "serve", "serve, check, compare, preflight, probe, ready, or rollout")
	requireCloud := flag.Bool("require-cloud", false, "reject local mode")
	flag.Parse()
	if *action == "compare" {
		if !compareFiles(flag.Args(), *requireCloud, os.Stdout) {
			os.Exit(1)
		}
		return
	}
	if flag.NArg() != 1 {
		log.Fatal("usage: sidecar config.json")
	}
	f, err := os.Open(flag.Arg(0))
	if err != nil {
		log.Fatal(err)
	}
	c, err := load(f)
	f.Close()
	if err != nil {
		log.Fatal(err)
	}
	if *requireCloud && c.Mode != "confluent" {
		log.Fatal("cloud mode required")
	}
	switch *action {
	case "check":
		log.Print("configuration valid")
		return
	case "probe":
		if err := probe(c.Listen, ""); err != nil {
			log.Fatal("loopback health check failed")
		}
		return
	case "ready":
		if err := probe(c.Listen, subscriptionsOpen); err != nil {
			log.Fatal("not every subscription is open")
		}
		return
	case "rollout":
		if err := probe(c.Listen, subscriptionsJoined); err != nil {
			log.Fatal("waiting for subscription topic checks and group joins")
		}
		return
	case "preflight":
		if c.Mode != "confluent" {
			log.Fatal("preflight requires cloud mode")
		}
		if err := preflight(c); err != nil {
			log.Fatal(err)
		}
		log.Print("registry pins and broker connectivity verified")
		return
	case "serve":
	default:
		log.Fatal("unknown action")
	}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	s, err := start(c, ctx.Done())
	if err != nil {
		log.Fatal(err)
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := s.metrics.start(ctx, c); err != nil {
		s.producer.Close()
		log.Fatal("metrics and traces cannot start: ", err)
	}
	defer s.metrics.close()
	g := s.rpc()
	go func() {
		if err := g.Serve(listener); err != nil {
			log.Print("server stopped")
			cancel()
		}
	}()
	slog.Info("serving", "version", version, "listen", listener.Addr().String(), "metrics", c.MetricsListen, "tracing", c.OTLP != "")
	if c.OpenToNetwork {
		slog.Warn("anyone who can reach this address can publish and read events, for development only")
	}
	<-ctx.Done()
	s.shutdown(g, 15*time.Second)
}

func (s *server) shutdown(g *grpc.Server, grace time.Duration) {
	s.health.Shutdown()
	slog.Info("draining")
	timer := time.AfterFunc(grace, func() { slog.Warn("forcing stream shutdown"); g.Stop() })
	g.GracefulStop()
	timer.Stop()
	s.producer.Close()
	slog.Info("stopped")
}
