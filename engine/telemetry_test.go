package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	otlp "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// Metrics and traces may leave the pod. Messaging may not.
func TestTelemetryConfig(t *testing.T) {
	for _, pair := range [][2]string{{"127.0.0.1:9464", ""}, {"0.0.0.0:9464", ""}, {"[::]:9464", ""}, {"", "127.0.0.1:4317"}, {"0.0.0.0:9464", "collector.monitoring:4317"}} {
		c := config(t)
		c.MetricsListen, c.OTLP = pair[0], pair[1]
		if c.OTLP != "" {
			c.TraceSample = .01
		}
		b, _ := json.Marshal(c)
		_, err := load(strings.NewReader(string(b)))
		check(t, err)
	}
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
	if w.Code != 200 || strings.Contains(w.Body.String(), "private") || !strings.Contains(w.Body.String(), `sidecar_events_total{binding="ledger",operation="deliver",result="sent"} 1`) || !strings.Contains(w.Body.String(), `sidecar_build_info{version="dev"} 1`) {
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

// A server outside the pod reads the metrics, but finds nothing else there.
func TestMetricsOutside(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	address := ""
	addresses, err := net.InterfaceAddrs()
	check(t, err)
	for _, a := range addresses {
		if n, ok := a.(*net.IPNet); ok && !n.IP.IsLoopback() && n.IP.To4() != nil {
			address = n.IP.String()
		}
	}
	if address == "" {
		t.Skip("this machine has no network")
	}
	free, err := net.Listen("tcp4", "0.0.0.0:0")
	check(t, err)
	_, port, _ := net.SplitHostPort(free.Addr().String())
	check(t, free.Close())
	m := newTelemetry()
	c := Config{MetricsListen: "0.0.0.0:" + port, Subscriptions: map[string]Subscription{"ledger": {Topic: "private"}}}
	check(t, m.start(ctx, c))
	defer m.close()
	for path, want := range map[string]int{"/metrics": 200, "/": 404, "/debug/pprof/": 404} {
		req, err := http.NewRequestWithContext(ctx, "GET", "http://"+net.JoinHostPort(address, port)+path, nil)
		check(t, err)
		res, err := (&http.Client{Transport: &http.Transport{}}).Do(req)
		check(t, err)
		body, err := io.ReadAll(res.Body)
		check(t, err)
		res.Body.Close()
		if res.StatusCode != want || strings.Contains(string(body), "private") || want == 200 && !strings.Contains(string(body), `sidecar_subscription_blocked{binding="ledger"} 0`) {
			t.Errorf("%s answers %d", path, res.StatusCode)
		}
	}
	second := newTelemetry()
	if err := second.start(ctx, c); err == nil || err.Error() != "the address in MetricsListen cannot be used" {
		t.Fatal(err)
	}
}

// Traces that leave the pod are encrypted, and only for a collector that proves who
// it is.
func TestTracesOutside(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"}, NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	check(t, err)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	check(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	g := grpc.NewServer(grpc.Creds(credentials.NewServerTLSFromCert(&tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key})))
	collector := &capture{got: make(chan *otlp.ExportTraceServiceRequest, 1)}
	otlp.RegisterTraceServiceServer(g, collector)
	go g.Serve(l)
	defer g.Stop()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	for file, arrives := range map[string]bool{ca: true, "": false} {
		m := newTelemetry()
		check(t, m.start(t.Context(), Config{OTLP: "localhost:" + port, OTLPCAFile: file, TraceSample: 1}))
		_, end := m.begin(t.Context(), "ledger", "deliver", 1)
		end(false)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		m.provider.ForceFlush(ctx)
		cancel()
		if got := len(collector.got) == 1; got != arrives {
			t.Errorf("a collector with file %q: arrived is %v", file, got)
		} else if got {
			<-collector.got
		}
		m.close()
	}
	empty := filepath.Join(t.TempDir(), "empty.pem")
	check(t, os.WriteFile(empty, nil, 0o600))
	for file, want := range map[string]string{"/missing.pem": "OTLPCAFile cannot be read", empty: "OTLPCAFile has no certificate"} {
		if err := newTelemetry().start(t.Context(), Config{OTLP: "collector:4317", OTLPCAFile: file, TraceSample: 1}); err == nil || err.Error() != want {
			t.Error(err)
		}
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
