package main

import (
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	pb "github.com/trydalv/kafka-tcp-sidecar/contract/gen/sidecar/v1"
	"github.com/trydalv/kafka-tcp-sidecar/engine/internal/cloud"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// One registry per process. Labels come from validated bindings and fixed
// outcomes. Never use an event ID, a token, a topic or caller-supplied errors.
type telemetry struct {
	registry         *prometheus.Registry
	counts           *prometheus.CounterVec
	active, inflight *prometheus.GaugeVec
	blocked          *prometheus.GaugeVec
	seconds          *prometheus.HistogramVec
	age              *prometheus.HistogramVec
	http             *http.Server
	provider         *sdk.TracerProvider
	conn             *grpc.ClientConn
	tracer           trace.Tracer
}

func newTelemetry() *telemetry {
	m := &telemetry{
		registry: prometheus.NewRegistry(),
		counts:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sidecar_events_total", Help: "Sidecar operations by binding and result. Delivery counts include retries."}, []string{"binding", "operation", "result"}),
		active:   prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "sidecar_streams", Help: "Currently open messaging streams."}, []string{"binding", "direction"}),
		inflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "sidecar_inflight_records", Help: "Dispatched records awaiting a handler result."}, []string{"binding"}),
		blocked:  prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "sidecar_subscription_blocked", Help: "1 after a subscription stopped or an event failed for the last time, until a page commits after the block and a stream has been healthy for a minute."}, []string{"binding"}),
		seconds:  prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "sidecar_operation_seconds", Help: "Elapsed time per batch or commit.", Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 3, 10, 30}}, []string{"binding", "operation"}),
		age:      prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "sidecar_oldest_fetch_age_seconds", Help: "Age of the oldest timestamp in each nonempty fetch.", Buckets: []float64{1, 10, 60, 300, 1800, 3600, 21600, 86400, 604800}}, []string{"binding"}),
	}
	build := prometheus.NewGauge(prometheus.GaugeOpts{Name: "sidecar_build_info", Help: "Always 1. The label has the version of the sidecar.", ConstLabels: prometheus.Labels{"version": version}})
	build.Set(1)
	m.registry.MustRegister(build, m.counts, m.active, m.inflight, m.blocked, m.seconds, m.age, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}
func (m *telemetry) count(binding, operation, result string, n int) {
	if m != nil && n > 0 {
		m.counts.WithLabelValues(binding, operation, result).Add(float64(n))
	}
}
func (m *telemetry) block(binding string, value float64) {
	if m != nil {
		m.blocked.WithLabelValues(binding).Set(value)
	}
}
func (m *telemetry) handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{MaxRequestsInFlight: 2, Timeout: 3 * time.Second}))
	return mux
}

func (m *telemetry) start(ctx context.Context, c Config) error {
	// Emit zero baselines before the first scrape so rare failures are visible to increase().
	for binding := range c.Subscriptions {
		for op, results := range map[string][]string{
			"handler": {"success", "retry", "reject", "returned", "timeout"}, "fetch": {"error", "missing_offset"},
			"commit": {"confirmed", "uncertain"}, "recovery": {"outage", "blocked", "retention_risk"},
			"quarantine": {"confirmed", "uncertain", "refused"}, "deliver": {"sent"},
		} {
			for _, result := range results {
				m.counts.WithLabelValues(binding, op, result)
			}
		}
		m.active.WithLabelValues(binding, "subscribe")
		m.inflight.WithLabelValues(binding)
		m.blocked.WithLabelValues(binding)
	}
	for binding := range c.Destinations {
		m.counts.WithLabelValues(binding, "publish_problem", "refused")
		for _, result := range []string{"published", "unknown", "rejected"} {
			m.counts.WithLabelValues(binding, "publish", result)
		}
	}
	if c.OTLP != "" {
		transport, err := traceTransport(c)
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient(c.OTLP, grpc.WithTransportCredentials(transport))
		if err != nil {
			return err
		}
		m.conn = conn
		exporter, err := otlptracegrpc.New(ctx, otlptracegrpc.WithGRPCConn(conn), otlptracegrpc.WithTimeout(2*time.Second))
		if err != nil {
			conn.Close()
			return err
		}
		m.provider = sdk.NewTracerProvider(sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", "pillion"))),
			sdk.WithSampler(sdk.TraceIDRatioBased(c.TraceSample)), sdk.WithBatcher(exporter, sdk.WithMaxQueueSize(512), sdk.WithMaxExportBatchSize(64), sdk.WithBatchTimeout(time.Second)))
		m.tracer = m.provider.Tracer("sidecar.engine")
	}
	if c.MetricsListen != "" {
		listener, err := net.Listen("tcp", c.MetricsListen)
		if err != nil {
			m.close()
			return errors.New("the address in MetricsListen cannot be used")
		}
		m.http = &http.Server{Handler: m.handler(), ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8192}
		go func() {
			if err := m.http.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("metrics listener stopped")
			}
		}()
	}
	return nil
}

// traceTransport encrypts traces that leave the pod.
func traceTransport(c Config) (credentials.TransportCredentials, error) {
	if c.localTraces() {
		return insecure.NewCredentials(), nil
	}
	settings := cloud.TLS()
	if c.OTLPCAFile != "" {
		pem, err := os.ReadFile(c.OTLPCAFile)
		if err != nil {
			return nil, errors.New("OTLPCAFile cannot be read")
		}
		settings.RootCAs = x509.NewCertPool()
		if !settings.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("OTLPCAFile has no certificate")
		}
	}
	return credentials.NewTLS(settings), nil
}

func (m *telemetry) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if m.http != nil {
		if err := m.http.Shutdown(ctx); err != nil {
			m.http.Close()
		}
	}
	if m.provider != nil {
		if err := m.provider.Shutdown(ctx); err != nil {
			slog.Warn("trace flush incomplete")
		}
	}
	if m.conn != nil {
		m.conn.Close()
	}
}

// Only link standard traceparent values. Neither baggage nor arbitrary Kafka
// headers are copied into spans. Sampling is controlled by the platform.
func linkEvent(span trace.Span, e *pb.Event) {
	if span == nil || !span.IsRecording() {
		return
	}
	for _, h := range e.GetHeaders() {
		if h.Name != "traceparent" || len(h.Value) != 55 {
			continue
		}
		ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": string(h.Value)})
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			span.AddLink(trace.Link{SpanContext: sc})
		}
		return
	}
}
func (m *telemetry) begin(ctx context.Context, binding, op string, n int) (trace.Span, func(bool)) {
	now := time.Now()
	var span trace.Span
	if m.tracer != nil {
		_, span = m.tracer.Start(ctx, "sidecar."+op, trace.WithAttributes(attribute.String("sidecar.binding", binding), attribute.Int("sidecar.batch.size", n)))
	}
	return span, func(failed bool) {
		m.seconds.WithLabelValues(binding, op).Observe(time.Since(now).Seconds())
		if span != nil {
			if failed {
				span.SetStatus(codes.Error, "operation incomplete")
			}
			span.End()
		}
	}
}
