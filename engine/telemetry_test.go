package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	otlp "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
)

func TestTelemetryConfig(t *testing.T) {
	c := config(t)
	for _, pair := range [][2]string{{"0.0.0.0:9464", ""}, {"127.0.0.1:7000", ""}, {"", "collector:4317"}, {"", "127.0.0.1:4317"}} {
		c.MetricsListen, c.OTLP = pair[0], pair[1]
		b, _ := json.Marshal(c)
		if _, err := load(strings.NewReader(string(b))); err == nil {
			t.Fatal(pair)
		}
	}
	c.TraceSample = .01
	b, _ := json.Marshal(c)
	_, err := load(strings.NewReader(string(b)))
	check(t, err)
}

type capture struct {
	otlp.UnimplementedTraceServiceServer
	got chan *otlp.ExportTraceServiceRequest
}

func (c *capture) Export(ctx context.Context, r *otlp.ExportTraceServiceRequest) (*otlp.ExportTraceServiceResponse, error) {
	c.got <- r
	return &otlp.ExportTraceServiceResponse{}, nil
}
func TestTelemetry(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	g := grpc.NewServer()
	cap := &capture{got: make(chan *otlp.ExportTraceServiceRequest, 1)}
	otlp.RegisterTraceServiceServer(g, cap)
	go g.Serve(l)
	defer g.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	m := newTelemetry()
	check(t, m.start(ctx, Config{OTLP: l.Addr().String(), TraceSample: 1}))
	defer m.close()
	span, end := m.begin(ctx, "ledger", "deliver", 1)
	linkEvent(span, &pb.Event{Id: "private", Key: []byte("private"), Payload: []byte("private"), Headers: []*pb.Header{{Name: "baggage", Value: []byte("private")}, {Name: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")}}})
	end(false)
	m.count("ledger", "deliver", "sent", 1)
	check(t, m.provider.ForceFlush(ctx))
	select {
	case r := <-cap.got:
		if strings.Contains(r.String(), "private") || len(r.ResourceSpans[0].ScopeSpans[0].Spans[0].Links) != 1 {
			t.Fatal("unexpected trace")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	w := httptest.NewRecorder()
	m.handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 || strings.Contains(w.Body.String(), "private") || !strings.Contains(w.Body.String(), `sidecar_events_total{binding="ledger",operation="deliver",result="sent"} 1`) {
		t.Fatal("metrics")
	}
	g.Stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 3000; i++ {
			_, finish := m.begin(ctx, "ledger", "commit", 1)
			finish(false)
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked during collector outage")
	}
}

func TestShutdown(t *testing.T) {
	for _, force := range []bool{false, true} {
		stop := make(chan struct{})
		s, err := start(config(t), stop)
		check(t, err)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		check(t, err)
		g := s.rpc()
		go g.Serve(l)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client := m6Client(t, l.Addr().String())
		sub := subscribe(t, ctx, client, "ledger", 0)
		res, err := sub.Recv()
		check(t, err)
		if res.GetOpened() == nil {
			t.Fatal("open")
		}
		grace := 2 * time.Second
		var pub pb.EventService_PublishClient
		if force {
			grace = 250 * time.Millisecond
			pub, err = client.Publish(ctx)
			check(t, err)
			check(t, pub.Send(&pb.PublishRequest{Frame: &pb.PublishRequest_Open{Open: open("transfers")}}))
			_, err = pub.Recv()
			check(t, err)
		}
		close(stop)
		done := make(chan struct{})
		go func() { s.shutdown(g, grace); close(done) }()
		res, err = sub.Recv()
		check(t, err)
		if res.GetDrain() == nil {
			t.Fatal("expected drain")
		}
		finish(t, sub)
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("shutdown timed out")
		}
		if force {
			if _, err = pub.Recv(); err == nil {
				t.Fatal("publisher still open")
			}
		}
		cancel()
	}
}
