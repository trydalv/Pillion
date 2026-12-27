> **Historical Kotlin prototype (5901687).** See the [Go sidecar plan](../README.md) for current guidance.

# Sidecar-Only Architecture

## Design Philosophy

**One Principle**: The Kafka sidecar runs ONLY as a co-located container in the same Kubernetes pod, communicating exclusively over localhost (127.0.0.1).

## Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│ Kubernetes Pod                                                      │
│ ┌─────────────────────────┐   ┌─────────────────────────┐          │
│ │ App Container           │   │ Kafka Sidecar           │          │
│ │                         │   │                         │          │
│ │ - Python/Java/Go app    │   │ - gRPC server           │          │
│ │ - gRPC client           │   │ - Kafka client          │          │
│ │ - Business logic        │   │ - Connection pooling    │          │
│ │                         │   │ - Metrics               │          │
│ │ Port: 8080 (HTTP)       │   │ Port: 7000 (gRPC)       │          │
│ │                         │   │ Bind: 127.0.0.1 ONLY    │          │
│ └──────────┬──────────────┘   └──────────┬──────────────┘          │
│            │                              │                         │
│            │ ◄──── localhost ────────────►│                         │
│            │    (127.0.0.1:7000)          │                         │
│            │    gRPC over TCP             │                         │
│            │    50-200μs latency          │                         │
│            │                              │                         │
│            │                              │ Network (pod IP)        │
│            │                              ▼                         │
└────────────┼──────────────────────────────┼─────────────────────────┘
             │                              │
             │                              │ TCP (port 9092)
             │                              │ Kafka Protocol
             │                              │ 5-20ms latency
             │                              ▼
             │                   ┌──────────────────────┐
             │                   │ Kafka Cluster        │
             │                   │ ├─ Broker 0          │
             │                   │ ├─ Broker 1          │
             │                   │ └─ Broker 2          │
             │                   └──────────────────────┘
             │
             ▼
      ┌──────────────────┐
      │ External Clients │
      │ (HTTP/REST)      │
      └──────────────────┘
```

## Traffic Flow

### 1. App → Sidecar (Localhost)

```
┌──────────┐                    ┌──────────┐
│   App    │ ─────gRPC─────────►│ Sidecar  │
│Container │  127.0.0.1:7000    │Container │
└──────────┘  (localhost only)  └──────────┘
              ✓ Fast (50-200μs)
              ✓ Secure (no network)
              ✓ Isolated (per pod)
```

### 2. Sidecar → Kafka (Network)

```
┌──────────┐                    ┌──────────┐
│ Sidecar  │ ──Kafka Protocol──►│  Kafka   │
│Container │  kafka:9092        │ Brokers  │
└──────────┘  (TCP network)     └──────────┘
              ⚠ Slower (5-20ms)
              ✓ Batched
              ✓ Compressed
```

### 3. External → App (HTTP/REST)

```
┌──────────┐                    ┌──────────┐
│ External │ ──────HTTP────────►│   App    │
│ Client   │  Service:80        │Container │
└──────────┘  (via K8s Service) └──────────┘
              (normal K8s traffic)
```

## What is NOT Exposed

```
❌ App → Other Pod's Sidecar (blocked by localhost binding)
❌ External → Sidecar (no Service, no ports exposed)
❌ Other Pods → Sidecar (localhost only)
❌ Internet → Sidecar (completely isolated)
```

## Security Model

### Network Isolation

```
Pod A                           Pod B
┌─────────────────┐            ┌─────────────────┐
│ App-A │ Sidecar │            │ App-B │ Sidecar │
│       │ (7000)  │            │       │ (7000)  │
└───────┴─────────┘            └───────┴─────────┘
        ▲                              ▲
        │                              │
        └──────────────────────────────┘
           ❌ Cannot communicate
           (sidecars only listen on 127.0.0.1)
```

### Attack Surface

**Eliminated:**
- ❌ Network-based attacks on sidecar
- ❌ Unauthorized access from other pods
- ❌ Need for TLS/mTLS
- ❌ Need for authentication/authorization
- ❌ Service discovery vulnerabilities
- ❌ Load balancer vulnerabilities

**Remaining:**
- ✅ App → Sidecar (trusted, same pod)
- ✅ Sidecar → Kafka (Kafka's security model)

### Why Localhost is Secure

1. **Process Isolation**: Linux kernel enforces process boundaries
2. **Network Stack**: Localhost never hits physical network
3. **No External Exposure**: Port 7000 not accessible outside pod
4. **Pod Identity**: Both containers share pod security context

## Resource Model

### Scaling

```
Deployment replicas: 3

Pod 1: App-1 + Sidecar-1 ─────┐
Pod 2: App-2 + Sidecar-2 ─────┼─►  Kafka Cluster
Pod 3: App-3 + Sidecar-3 ─────┘

Each sidecar is independent:
- Separate connections to Kafka
- Separate consumer groups (if desired)
- Separate metrics
- Scales with application
```

### Resource Allocation

```yaml
containers:
- name: app
  resources:
    requests:
      memory: "512Mi"
      cpu: "500m"
    limits:
      memory: "1Gi"
      cpu: "1000m"

- name: kafka-sidecar
  resources:
    requests:
      memory: "256Mi"   # Smaller than app
      cpu: "250m"
    limits:
      memory: "512Mi"
      cpu: "500m"

# Total pod resources:
#   Requests: 768Mi memory, 750m CPU
#   Limits: 1.5Gi memory, 1.5 CPU
```

### Why This is Efficient

1. **No Over-Provisioning**: Sidecar resources match app load
2. **Auto-Scaling**: Sidecar scales with app HPA
3. **Isolation**: Resource limits per container
4. **Locality**: No network overhead between app and sidecar

## Deployment Patterns

### Pattern 1: Simple Web App

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: web-app
spec:
  replicas: 3
  template:
    spec:
      containers:
      - name: web
        image: web-app:latest
        env:
        - name: KAFKA_HOST
          value: "127.0.0.1"  # Sidecar
        - name: KAFKA_PORT
          value: "7000"

      - name: kafka-sidecar
        image: kafka-sidecar-grpc:latest
        # Sidecar config...
```

### Pattern 2: Microservice with Multiple Replicas

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: order-service
spec:
  replicas: 10  # High traffic service
  template:
    spec:
      containers:
      - name: order-service
        image: order-service:latest
        # Each replica gets its own sidecar

      - name: kafka-sidecar
        image: kafka-sidecar-grpc:latest
        # 10 sidecars, one per replica
        # Each independently connects to Kafka
```

### Pattern 3: Batch Job

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: data-import
spec:
  template:
    spec:
      restartPolicy: OnFailure
      containers:
      - name: importer
        image: data-importer:latest

      - name: kafka-sidecar
        image: kafka-sidecar-grpc:latest
        # Sidecar terminates when job completes
```

## Comparison with Alternatives

### Alternative 1: Shared Sidecar (Anti-Pattern)

```
❌ DON'T DO THIS:

Multiple apps → Single sidecar deployment
- Complex service discovery
- Single point of failure
- Resource contention
- Security issues (multi-tenancy)
```

### Alternative 2: Client Library (No Sidecar)

```
Each app embeds Kafka client library

Pros:
+ No sidecar overhead
+ Direct connection

Cons:
- Must be same language as app
- Duplicate connections to Kafka
- No centralized metrics
- Hard to upgrade Kafka client
- Each team reimplements patterns
```

### Why Sidecar-Only is Best

```
✅ Sidecar-Only (Our Approach):

+ Language-agnostic (gRPC)
+ Connection pooling (per pod)
+ Centralized patterns (batching, retry)
+ Easy to upgrade
+ Isolated resources
+ Simple security model
+ Scales naturally with app
```

## Metrics and Observability

### Metrics per Pod

```
Pod A: App-A + Sidecar-A
       │
       └─► Exposes metrics on :9090 (localhost)
           - kafka_producer_messages_sent_total{pod="A"}
           - kafka_consumer_lag{pod="A"}

Pod B: App-B + Sidecar-B
       │
       └─► Exposes metrics on :9090 (localhost)
           - kafka_producer_messages_sent_total{pod="B"}
           - kafka_consumer_lag{pod="B"}

Prometheus scrapes both:
- Discovers via pod annotations
- Aggregates across all sidecars
- Per-pod and aggregate views
```

### Prometheus Configuration

```yaml
apiVersion: v1
kind: Pod
metadata:
  annotations:
    prometheus.io/scrape: "true"
    prometheus.io/port: "9090"
    prometheus.io/path: "/metrics"
spec:
  containers:
  - name: kafka-sidecar
    ports:
    - name: metrics
      containerPort: 9090  # Metrics exposed on localhost
```

Prometheus can scrape localhost metrics from within the pod.

## Troubleshooting

### Is Sidecar Running?

```bash
kubectl get pods -l app=my-app
# Expected: 2/2 Running (app + sidecar)
```

### Can App Reach Sidecar?

```bash
kubectl exec $POD -c app -- nc -zv 127.0.0.1 7000
# Expected: succeeded
```

### Is Sidecar Reaching Kafka?

```bash
kubectl logs $POD -c kafka-sidecar | grep "Kafka"
# Expected: "Connected to Kafka" or similar
```

### Check Sidecar Metrics

```bash
kubectl port-forward $POD 9090:9090
curl http://localhost:9090/metrics
```

## Summary

**Sidecar-Only Architecture:**

✅ **Secure**: Localhost communication, no network exposure
✅ **Simple**: No service discovery, load balancing, TLS
✅ **Fast**: Localhost is optimal (50-200μs)
✅ **Isolated**: Each app has dedicated sidecar
✅ **Scalable**: Sidecar scales with app automatically
✅ **Observable**: Metrics per pod, aggregate views

**Key Decisions:**
1. ✅ Bind to 127.0.0.1 (never 0.0.0.0)
2. ✅ No Kubernetes Service for sidecar
3. ✅ No cross-pod sidecar communication
4. ✅ One sidecar per application pod
5. ✅ gRPC over localhost (no TLS needed)

This is the simplest, most secure, and most performant architecture for a Kafka sidecar.
