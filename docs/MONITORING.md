# Production Monitoring Guide

This guide covers how to monitor the Kafka Sidecar in production, what metrics to track, and how to set up alerts.

## Table of Contents

- [Metrics Overview](#metrics-overview)
- [Key Metrics to Monitor](#key-metrics-to-monitor)
- [Prometheus Integration](#prometheus-integration)
- [Grafana Dashboards](#grafana-dashboards)
- [Alerting Rules](#alerting-rules)
- [Health Checks](#health-checks)
- [Troubleshooting with Metrics](#troubleshooting-with-metrics)

---

## Metrics Overview

The Kafka Sidecar exposes metrics on port **9090** via HTTP endpoints:

| Endpoint | Purpose | Format |
|----------|---------|--------|
| `/actuator/prometheus` | Prometheus scrape endpoint | Prometheus text format |
| `/metrics` | Alternative metrics endpoint | Prometheus text format |
| `/health` | Health check with uptime | JSON |
| `/ready` | Readiness probe | JSON |
| `/alive` | Liveness probe | JSON |

### Accessing Metrics

```bash
# In Kubernetes (port-forward to local machine)
kubectl port-forward svc/kafka-sidecar-test 9090:9090 -n confluent-operator
curl http://localhost:9090/actuator/prometheus

# Or using make command (requires port-forward first)
make metrics

# Health check
curl http://localhost:9090/health
```

---

## Key Metrics to Monitor

### 1. Message Production Metrics

#### `kafka_producer_messages_sent_total`

**What it tracks:** Total number of messages successfully sent to Kafka.

**Labels:**
- `topic`: Kafka topic name

**Example:**
```prometheus
kafka_producer_messages_sent_total{topic="orders.created.v1"} 15432
kafka_producer_messages_sent_total{topic="payments.completed.v1"} 8921
```

**What to look for:**
- Steady increase during business hours
- Flat line when you expect messages (production stopped?)
- Sudden spikes (traffic surge or retry storm?)

**Alert rule:**
```yaml
# No messages sent in 5 minutes (when expected)
- alert: KafkaProducerNoMessages
  expr: rate(kafka_producer_messages_sent_total[5m]) == 0
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "No messages produced to {{ $labels.topic }}"
```

#### `kafka_producer_errors_total`

**What it tracks:** Failed message send attempts.

**Labels:**
- `topic`: Kafka topic name
- `error_type`: Error classification (e.g., `timeout`, `unknown_topic`)

**Example:**
```prometheus
kafka_producer_errors_total{topic="orders.created.v1",error_type="timeout"} 3
```

**What to look for:**
- Should be 0 or very low
- Increasing errors indicates Kafka broker issues

**Alert rule:**
```yaml
- alert: KafkaProducerHighErrorRate
  expr: rate(kafka_producer_errors_total[5m]) > 10
  for: 2m
  labels:
    severity: critical
  annotations:
    summary: "High producer error rate: {{ $value }} errors/sec"
```

### 2. Message Consumption Metrics

#### `kafka_consumer_messages_received_total`

**What it tracks:** Total number of messages consumed from Kafka.

**Labels:**
- `topic`: Kafka topic name
- `consumer_group`: Consumer group ID

**Example:**
```prometheus
kafka_consumer_messages_received_total{topic="orders.created.v1",consumer_group="order-processor"} 15430
```

**What to look for:**
- Should roughly match producer rate (with some lag)
- Growing gap between produced and consumed = consumer lag

**Alert rule:**
```yaml
- alert: KafkaConsumerLagging
  expr: |
    kafka_producer_messages_sent_total - kafka_consumer_messages_received_total > 10000
  for: 10m
  labels:
    severity: warning
  annotations:
    summary: "Consumer lagging behind producer by {{ $value }} messages"
```

#### `kafka_consumer_lag`

**What it tracks:** Number of messages behind the latest offset.

**Labels:**
- `topic`: Kafka topic name
- `partition`: Partition number
- `consumer_group`: Consumer group ID

**Example:**
```prometheus
kafka_consumer_lag{topic="orders.created.v1",partition="0",consumer_group="order-processor"} 245
```

**What to look for:**
- Lag < 1000 for most applications
- Lag > 10000 means consumers can't keep up
- Consistently increasing lag = need more consumer instances

**Alert rule:**
```yaml
- alert: KafkaConsumerHighLag
  expr: kafka_consumer_lag > 10000
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Consumer lag is {{ $value }} for {{ $labels.topic }}"
```

### 3. Connection Metrics

#### `tcp_connections_active`

**What it tracks:** Number of active TCP connections to the sidecar.

**Example:**
```prometheus
tcp_connections_active 5
```

**What to look for:**
- Stable number (usually 1-10 for most apps)
- Zero connections = app not connected to sidecar
- Hundreds of connections = connection leak

**Alert rule:**
```yaml
- alert: SidecarNoConnections
  expr: tcp_connections_active == 0
  for: 2m
  labels:
    severity: critical
  annotations:
    summary: "No active connections to Kafka sidecar"

- alert: SidecarTooManyConnections
  expr: tcp_connections_active > 50
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Too many connections: {{ $value }}"
```

#### `tcp_connections_total`

**What it tracks:** Total number of connections created since startup.

**Example:**
```prometheus
tcp_connections_total 127
```

**What to look for:**
- Slowly increasing (reconnections are normal)
- Rapidly increasing = connection churn (investigate client)

#### `connection_pool_active`

**What it tracks:** Number of connections currently in use from the pool.

**Example:**
```prometheus
connection_pool_active 3
```

**What to look for:**
- Should be < `connection_pool_size` (default 10)
- Consistently at max = need larger pool

**Alert rule:**
```yaml
- alert: ConnectionPoolExhausted
  expr: connection_pool_active >= connection_pool_size
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Connection pool exhausted ({{ $value }}/{{ connection_pool_size }})"
```

### 4. Request Metrics

#### `tcp_requests_total`

**What it tracks:** Total number of requests processed by type.

**Labels:**
- `message_type`: Request type (e.g., `PRODUCE_REQUEST`, `CONSUME_REQUEST`)
- `status`: `success` or `error`

**Example:**
```prometheus
tcp_requests_total{message_type="PRODUCE_REQUEST",status="success"} 15432
tcp_requests_total{message_type="CONSUME_REQUEST",status="success"} 8921
```

**What to look for:**
- Success rate > 99.9%
- Increasing errors

**Alert rule:**
```yaml
- alert: HighRequestErrorRate
  expr: |
    rate(tcp_requests_total{status="error"}[5m]) /
    rate(tcp_requests_total[5m]) > 0.01
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Error rate is {{ $value | humanizePercentage }}"
```

#### `tcp_request_duration_seconds`

**What it tracks:** Request latency histogram.

**Labels:**
- `message_type`: Request type
- `quantile`: Percentile (0.5, 0.95, 0.99)

**Example:**
```prometheus
tcp_request_duration_seconds{message_type="PRODUCE_REQUEST",quantile="0.5"} 0.001
tcp_request_duration_seconds{message_type="PRODUCE_REQUEST",quantile="0.95"} 0.003
tcp_request_duration_seconds{message_type="PRODUCE_REQUEST",quantile="0.99"} 0.010
```

**What to look for:**
- p50 < 1ms, p95 < 5ms, p99 < 10ms (same-pod)
- p95 > 50ms indicates performance issues

**Alert rule:**
```yaml
- alert: HighRequestLatency
  expr: |
    histogram_quantile(0.95,
      rate(tcp_request_duration_seconds_bucket[5m])
    ) > 0.050
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "p95 latency is {{ $value }}s"
```

### 5. JVM Metrics

#### `jvm_memory_used_bytes`

**What it tracks:** JVM heap memory usage.

**Labels:**
- `area`: `heap` or `nonheap`
- `id`: Memory pool name

**Example:**
```prometheus
jvm_memory_used_bytes{area="heap"} 268435456  # 256MB
```

**What to look for:**
- < 80% of max heap
- > 90% of max heap = risk of OutOfMemoryError

**Alert rule:**
```yaml
- alert: HighHeapUsage
  expr: |
    jvm_memory_used_bytes{area="heap"} /
    jvm_memory_max_bytes{area="heap"} > 0.9
  for: 10m
  labels:
    severity: warning
  annotations:
    summary: "Heap usage at {{ $value | humanizePercentage }}"
```

#### `jvm_gc_pause_seconds_count`

**What it tracks:** Number of GC pauses.

**Example:**
```prometheus
jvm_gc_pause_seconds_count 1523
```

**What to look for:**
- Infrequent minor GCs (< 1/sec)
- Frequent GCs or long pauses = heap pressure

---

## Prometheus Integration

### Prometheus Configuration

Add the sidecar as a scrape target in `prometheus.yml`:

```yaml
scrape_configs:
  - job_name: 'kafka-sidecar'
    kubernetes_sd_configs:
      - role: pod
        namespaces:
          names:
            - default
            - production
    relabel_configs:
      # Only scrape pods with the kafka-sidecar container
      - source_labels: [__meta_kubernetes_pod_container_name]
        regex: kafka-sidecar
        action: keep

      # Use the metrics port (9090)
      - source_labels: [__meta_kubernetes_pod_container_port_number]
        regex: "9090"
        action: keep

      # Add pod labels as metric labels
      - source_labels: [__meta_kubernetes_pod_label_app]
        target_label: app
      - source_labels: [__meta_kubernetes_namespace]
        target_label: namespace
      - source_labels: [__meta_kubernetes_pod_name]
        target_label: pod

    scrape_interval: 15s
    scrape_timeout: 10s
    metrics_path: /actuator/prometheus
```

### Verify Scraping

```bash
# Check Prometheus targets page
http://prometheus:9090/targets

# Should see kafka-sidecar targets with state "UP"
```

### ServiceMonitor (Prometheus Operator)

If using Prometheus Operator, create a `ServiceMonitor`:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: kafka-sidecar
  namespace: monitoring
spec:
  selector:
    matchLabels:
      app: kafka-sidecar
  endpoints:
  - port: metrics  # Named port in service
    path: /actuator/prometheus
    interval: 15s
    scrapeTimeout: 10s
```

---

## Grafana Dashboards

### Dashboard JSON

Create a Grafana dashboard with these panels:

#### Panel 1: Message Throughput

```promql
# Producer rate
rate(kafka_producer_messages_sent_total[5m])

# Consumer rate
rate(kafka_consumer_messages_received_total[5m])
```

#### Panel 2: Consumer Lag

```promql
kafka_consumer_lag
```

#### Panel 3: Request Latency (p50, p95, p99)

```promql
histogram_quantile(0.50, rate(tcp_request_duration_seconds_bucket[5m]))
histogram_quantile(0.95, rate(tcp_request_duration_seconds_bucket[5m]))
histogram_quantile(0.99, rate(tcp_request_duration_seconds_bucket[5m]))
```

#### Panel 4: Active Connections

```promql
tcp_connections_active
```

#### Panel 5: Error Rate

```promql
rate(kafka_producer_errors_total[5m])
rate(tcp_requests_total{status="error"}[5m])
```

#### Panel 6: JVM Memory

```promql
jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}
```

### Import Pre-built Dashboard

```bash
# TODO: Create and publish Grafana dashboard JSON
# grafana_dashboard_id: TBD
```

---

## Alerting Rules

### Prometheus AlertManager Rules

Create `kafka-sidecar-alerts.yml`:

```yaml
groups:
  - name: kafka_sidecar
    interval: 30s
    rules:
      # Critical Alerts
      - alert: KafkaSidecarDown
        expr: up{job="kafka-sidecar"} == 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Kafka sidecar is down"
          description: "Sidecar {{ $labels.pod }} has been down for 2 minutes"

      - alert: HighProducerErrorRate
        expr: |
          rate(kafka_producer_errors_total[5m]) /
          rate(kafka_producer_messages_sent_total[5m]) > 0.05
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Producer error rate > 5%"
          description: "Error rate is {{ $value | humanizePercentage }}"

      - alert: NoMessagesProduced
        expr: rate(kafka_producer_messages_sent_total[10m]) == 0
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "No messages produced in 10 minutes"
          description: "Check if application stopped or Kafka broker is down"

      # Warning Alerts
      - alert: HighConsumerLag
        expr: kafka_consumer_lag > 10000
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Consumer lag is high"
          description: "Lag is {{ $value }} for {{ $labels.topic }}"

      - alert: HighRequestLatency
        expr: |
          histogram_quantile(0.95,
            rate(tcp_request_duration_seconds_bucket[5m])
          ) > 0.050
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "p95 latency > 50ms"
          description: "Current p95: {{ $value }}s"

      - alert: HighHeapUsage
        expr: |
          jvm_memory_used_bytes{area="heap"} /
          jvm_memory_max_bytes{area="heap"} > 0.9
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "JVM heap usage > 90%"
          description: "Heap at {{ $value | humanizePercentage }}"

      - alert: ConnectionPoolExhausted
        expr: connection_pool_active >= connection_pool_size * 0.9
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Connection pool nearly exhausted"
          description: "{{ $value }} connections in use"
```

### Load Rules into Prometheus

```bash
# Add to prometheus.yml
rule_files:
  - /etc/prometheus/kafka-sidecar-alerts.yml

# Reload Prometheus
curl -X POST http://prometheus:9090/-/reload
```

---

## Health Checks

### Kubernetes Probes

Configure liveness and readiness probes in your deployment:

```yaml
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
      - name: kafka-sidecar
        livenessProbe:
          httpGet:
            path: /alive
            port: 9090
          initialDelaySeconds: 30
          periodSeconds: 10
          timeoutSeconds: 5
          failureThreshold: 3

        readinessProbe:
          httpGet:
            path: /ready
            port: 9090
          initialDelaySeconds: 10
          periodSeconds: 5
          timeoutSeconds: 3
          failureThreshold: 2
```

### Health Endpoint Response

```bash
# Liveness check
curl http://localhost:9090/alive
# Response: {"status":"ALIVE"}

# Readiness check
curl http://localhost:9090/ready
# Response: {"status":"READY"}

# Detailed health
curl http://localhost:9090/health
# Response: {"status":"UP","uptime":123456,"kafka":"connected"}
```

---

## Troubleshooting with Metrics

### Scenario 1: Messages Not Being Produced

**Check these metrics:**

```bash
# 1. Is producer sending messages?
curl http://localhost:9090/metrics | grep kafka_producer_messages_sent_total

# 2. Are there producer errors?
curl http://localhost:9090/metrics | grep kafka_producer_errors_total

# 3. Are requests reaching the sidecar?
curl http://localhost:9090/metrics | grep 'tcp_requests_total{message_type="PRODUCE_REQUEST"}'

# 4. Are connections active?
curl http://localhost:9090/metrics | grep tcp_connections_active
```

### Scenario 2: High Latency

**Check these metrics:**

```bash
# 1. Request latency percentiles
curl http://localhost:9090/metrics | grep tcp_request_duration_seconds

# 2. Connection pool usage
curl http://localhost:9090/metrics | grep connection_pool_active

# 3. JVM GC pauses
curl http://localhost:9090/metrics | grep jvm_gc_pause

# 4. Heap usage
curl http://localhost:9090/metrics | grep 'jvm_memory_used_bytes{area="heap"}'
```

### Scenario 3: Consumer Lag Growing

**Check these metrics:**

```bash
# 1. Current lag
curl http://localhost:9090/metrics | grep kafka_consumer_lag

# 2. Consumer throughput
curl http://localhost:9090/metrics | grep kafka_consumer_messages_received_total

# 3. Compare with producer throughput
curl http://localhost:9090/metrics | grep kafka_producer_messages_sent_total

# 4. Check if consumers are active
curl http://localhost:9090/metrics | grep 'tcp_requests_total{message_type="CONSUME_REQUEST"}'
```

---

## Metrics Reference

### Complete Metrics List

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `kafka_producer_messages_sent_total` | Counter | `topic` | Messages successfully sent |
| `kafka_producer_errors_total` | Counter | `topic`, `error_type` | Failed send attempts |
| `kafka_consumer_messages_received_total` | Counter | `topic`, `consumer_group` | Messages consumed |
| `kafka_consumer_lag` | Gauge | `topic`, `partition`, `consumer_group` | Consumer lag |
| `tcp_connections_active` | Gauge | - | Active connections |
| `tcp_connections_total` | Counter | - | Total connections created |
| `tcp_requests_total` | Counter | `message_type`, `status` | Requests processed |
| `tcp_request_duration_seconds` | Histogram | `message_type` | Request latency |
| `connection_pool_active` | Gauge | - | Active pool connections |
| `connection_pool_size` | Gauge | - | Pool size |
| `jvm_memory_used_bytes` | Gauge | `area`, `id` | JVM memory usage |
| `jvm_memory_max_bytes` | Gauge | `area`, `id` | JVM memory limit |
| `jvm_gc_pause_seconds_count` | Counter | `action`, `cause` | GC pause count |

---

## Next Steps

- **[QUICKSTART.md](QUICKSTART.md)** - Getting started guide
- **[TROUBLESHOOTING.md](TROUBLESHOOTING.md)** - Common issues and fixes
- **[TOPICS.md](TOPICS.md)** - Topic management
- **[CLAUDE.md](CLAUDE.md)** - Implementation details
