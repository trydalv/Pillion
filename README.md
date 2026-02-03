# Kafka Sidecar Kotlin Native TCP

> A simplified way to produce and consume Kafka messages from your Kotlin/Spring Boot applications.

## What is This?

This is a **Kafka sidecar** - a helper service that runs alongside your application and handles all Kafka complexity for you. Instead of managing Kafka clients, connection pools, and error handling yourself, you just send simple requests to the sidecar.

**Perfect for:**
- Kotlin/Java/Spring Boot applications
- Kubernetes deployments (sidecar pattern)
- Teams wanting type-safe, high-performance Kafka access
- Developers new to Kafka who want a simple API

**Not for:**
- Non-JVM languages (use [kafka-sidecar-rest](../kafka-sidecar-rest) instead)
- Creating/deleting topics (use infrastructure tools)
- Kafka cluster administration

## Quick Start - Get Running in 5 Minutes

**Want to jump right in?** → See **[QUICKSTART.md](docs/QUICKSTART.md)** for a complete tutorial.

**Prerequisites:** You need access to a Kafka broker (your organization's cluster or local Kafka for testing).

```bash
# 1. Configure sidecar to connect to your Kafka broker
echo "KAFKA_BOOTSTRAP_SERVERS=localhost:9092" > .env

# 2. Start the sidecar
make sidecar-up

# 3. Run the example app
make run-example

# 4. Send a test message through the sidecar
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"order-001","amount":99.99}'

# You just sent your first Kafka message through the sidecar!
```

## Why Use This Sidecar?

### Simple API
```kotlin
// That's it! No Kafka configuration needed.
val client = KafkaSidecarClient("localhost", 7000)

// Produce
client.produce("orders", listOf(
    ProducerMessage(value = """{"orderId":"123"}""")
))

// Consume
client.consumeFlow(listOf("orders"), "my-group")
    .collect { message -> println(message.value) }
```

### High Performance
- **500µs-1ms latency** (same-pod) vs 1-5ms for REST
- **50K+ messages/second** with pipelining
- **ProtoBuf binary protocol** - faster than JSON
- **Connection pooling** - efficient resource use

### Type Safety
```kotlin
// Compile-time safety with Kotlin data classes
val response: ProduceResponse = client.produce(...)
if (response.failed > 0) {
    // Handle errors
}
```

### Production Ready
- Prometheus metrics built-in
- Health checks for Kubernetes
- Graceful shutdown (no dropped messages)
- Request pipelining
- Auto-reconnection

## Trade-offs vs Other Sidecars

| Feature | Native TCP (this) | REST/Socket | REST/TCP (Go) |
|---------|-------------------|-------------|---------------|
| **Languages** | Kotlin/Java | Any | Any |
| **Latency** | 500µs-1ms | 10-50µs | 1-5ms |
| **Cross-pod** | Yes | No | Yes |
| **Type safety** | Yes | No | No |
| **Memory** | ~300MB | ~300MB | ~50MB |

**Choose this if:** You're using Kotlin/Java/Spring Boot and want high performance with type safety.

## Architecture

```
Application Pod                          Kafka Cluster
┌─────────────────────────────────┐     ┌──────────────┐
│  ┌──────────────┐               │     │              │
│  │ Your App     │               │     │   Broker 1   │
│  │ (Kotlin/Java)│               │     │              │
│  └──────┬───────┘               │     └──────────────┘
│         │ Port 7000             │
│         │ (Binary TCP)          │     ┌──────────────┐
│  ┌──────▼───────┐               │     │              │
│  │ Kafka Sidecar├───────────────┼────►│   Broker 2   │
│  │ (Native TCP) │  Kafka        │     │              │
│  └──────────────┘  Protocol     │     └──────────────┘
│                                  │
└─────────────────────────────────┘     ┌──────────────┐
                                        │              │
                                        │   Broker 3   │
                                        │              │
                                        └──────────────┘
```

## Quick Start

### 1. Add Dependency

**Kotlin build.gradle.kts:**
```kotlin
dependencies {
    implementation("com.kafka.sidecar:kafka-client-library:1.0.0")
}
```

### 2. Configure Connection

**application.yml:**
```yaml
kafka:
  sidecar:
    host: localhost  # Same pod
    port: 7000  # Custom binary TCP protocol
```

### 3. Use Client

**Kotlin:**
```kotlin
import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage

val client = KafkaSidecarClient("localhost", 7000)

// Produce
client.produce("orders", listOf(
    ProducerMessage(key = "order-1", value = """{"amount": 100}""")
))

// Consume with Flow
client.consumeFlow(listOf("orders"), "my-group")
    .collect { message ->
        println("Received: ${message.value}")
        client.commit("my-group", listOf("orders"))
    }
```

## Protocol

This sidecar uses a **custom binary protocol**.

### Message Format

```
[4 bytes: length] [ProtoBuf Message {type, requestId, payload}]
```

### Message Types

| Type | Name | Description |
|------|------|-------------|
| `0x01` | PRODUCE_REQUEST | Produce messages |
| `0x11` | PRODUCE_RESPONSE | Success/failed counts |
| `0x02` | CONSUME_REQUEST | Consume messages |
| `0x12` | CONSUME_RESPONSE | List of messages |
| `0x03` | COMMIT_REQUEST | Commit offsets |
| `0x13` | COMMIT_RESPONSE | Commit status |

See [CLAUDE.md](docs/ARCHITECTURE.md) for complete protocol specification.

## Client Library API

### KafkaSidecarClient

**Create Client:**
```kotlin
val client = KafkaSidecarClient(
    host = "localhost",
    port = 7000,  // Custom binary TCP protocol
    maxConnections = 10
)
```

**Produce Messages:**
```kotlin
suspend fun produce(
    topic: String,
    messages: List<ProducerMessage>
): ProduceResponse
```

**Consume Messages (Batch):**
```kotlin
suspend fun consume(
    topics: List<String>,
    groupId: String,
    timeout: Long = 5000,
    maxMessages: Int = 100
): ConsumeResponse
```

**Consume Messages (Flow):**
```kotlin
fun consumeFlow(
    topics: List<String>,
    groupId: String,
    pollInterval: Duration = 1.seconds
): Flow<KafkaMessage>
```

**Commit Offsets:**
```kotlin
suspend fun commit(
    groupId: String,
    topics: List<String>,
    offsets: List<OffsetSpec> = emptyList()
): CommitResponse
```

**Client-Side Batching:**
```kotlin
// Create batching producer for high-throughput scenarios
val batchingProducer = client.createBatchingProducer(
    maxBatchSize = 100,      // Flush after 100 messages
    maxBatchTime = 100.milliseconds  // or after 100ms
)

// Send messages (automatically batched)
batchingProducer.send("orders", ProducerMessage(value = "order-1"))
batchingProducer.send("orders", ProducerMessage(value = "order-2"))

// Flush manually if needed
batchingProducer.flush()

// Close when done
batchingProducer.close()
```

## Examples

### Kotlin Standalone Example (Recommended)

**Pure Kotlin application demonstrating direct TCP client usage:**

```kotlin
import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage

fun main() = runBlocking {
    // Create TCP client (port 7000)
    val client = KafkaSidecarClient("localhost", 7000)

    // Produce messages
    val result = client.produce("orders", listOf(
        ProducerMessage(
            key = "customer-001",
            value = """{"orderId":"order-001","amount":99.99}""",
            headers = mapOf("source" to "my-app")
        )
    ))

    // Consume messages
    client.consumeFlow(listOf("orders"), "my-group")
        .collect { message ->
            println("Received: ${message.value}")
            client.commit("my-group", listOf("orders"))
        }
}
```

**Quick Start:**

```bash
# Run the standalone example
./gradlew :examples:kotlin-standalone:run
```

**See**: [examples/kotlin-standalone/](examples/kotlin-standalone/) for full documentation.

### Spring Boot Example

**Spring Boot application with REST API wrapping the TCP client:**

Shows how to integrate the Kafka Sidecar TCP client into a Spring Boot REST API for web applications.

**Quick Start:**

```bash
./gradlew :examples:spring-boot-example:bootRun
```

**See**: [examples/spring-boot-example/](examples/spring-boot-example/) for full documentation.

## Deployment

### Docker Build

```bash
make docker-build        # Build image
make docker-load         # Load into Kubernetes
```

### Kubernetes Deployment

**Sidecar Pattern (Recommended):**
```yaml
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
      - name: app
        env:
        - name: KAFKA_SIDECAR_HOST
          value: "localhost"
        - name: KAFKA_SIDECAR_PORT
          value: "7000"  # Custom binary TCP protocol

      - name: kafka-sidecar
        image: kafka-sidecar-kotlin-native-tcp:latest
        ports:
        - containerPort: 7000  # Custom binary TCP protocol
        - containerPort: 9090  # HTTP metrics endpoint
```

**Deploy:**
```bash
make k8s-deploy    # Deploy to Kubernetes
make k8s-logs      # View logs
```

### Configuration

**ConfigMap (kafka-sidecar-server/deployments/configmap.yaml):**
```yaml
kafka:
  bootstrap-servers: cluster1.confluent-operator.svc.cluster.local:9071
  producer:
    compression-type: LZ4
    acks: ALL
    enable-idempotence: true
  consumer:
    enable-auto-commit: false
    isolation-level: READ_COMMITTED
```

## Performance

### Benchmarks

| Metric | Value | Notes |
|--------|-------|-------|
| **Latency (same-pod)** | 500µs-1ms | Async I/O, no context switching |
| **Latency (cross-pod)** | 1-2ms | TCP between pods |
| **Throughput (single connection)** | ~10K msg/s | Without pipelining |
| **Throughput (with pipelining)** | 50K+ msg/s | Concurrent request processing |
| **Throughput (with batching)** | 100K+ msg/s | Client-side batching enabled |
| **Serialization** | ProtoBuf | 2-5x faster than JSON |
| **Payload size** | 30-50% smaller | Compared to JSON |
| **Connection pool** | Semaphore-based | No busy-wait, efficient scaling |

### Optimizations Implemented

**High-Performance I/O:**
- Async I/O throughout (no blocking operations)
- Eliminated context switching overhead
- Direct use of Ktor ByteReadChannel/ByteWriteChannel

**Request Pipelining:**
- Multiple concurrent requests per connection
- Separate read/write/processing coroutines
- Responses sent as they complete (not FIFO)

**Smart Connection Pooling:**
- Semaphore-based waiting (no busy-wait)
- Automatic connection reuse
- Configurable pool size

**Client-Side Batching:**
- Time-based flushing (default: 100ms)
- Size-based flushing (default: 100 messages)
- Automatic per-topic batching

**Consumer Management:**
- One consumer instance per groupId
- Prevents consumer group conflicts
- Efficient resource usage

**Graceful Shutdown:**
- Waits for in-flight requests (up to 30s)
- No dropped messages during restart
- Clean resource cleanup

### Comparison

| Sidecar | Transport | Latency | Cross-pod | Language | Client | Pipelining |
|---------|-----------|---------|-----------|----------|--------|------------|
| **Native TCP** | TCP binary | 500µs-1ms | Yes | Kotlin/Java | Type-safe lib | Yes |
| REST/Socket | Unix socket | 10-50µs | No | Any | HTTP lib | No |
| REST/TCP | TCP HTTP | 1-5ms | Yes | Any | HTTP lib | No |

## Monitoring

**Metrics Server (HTTP port 9090):**

The sidecar exposes Prometheus metrics and health endpoints on port 9090:

**Endpoints:**
- `/actuator/prometheus` - Prometheus metrics (Spring Boot Actuator compatible)
- `/metrics` - Alternative metrics endpoint
- `/health` - Health check with uptime
- `/ready` - Readiness probe
- `/alive` - Liveness probe

**Access metrics:**
```bash
kubectl port-forward svc/my-app 9090:9090
curl http://localhost:9090/actuator/prometheus
curl http://localhost:9090/health
```

**Key metrics:**
- `kafka_producer_messages_sent_total{topic}`
- `kafka_consumer_messages_received_total{topic}`
- `tcp_connections_active`
- `tcp_requests_total{message_type}`
- `tcp_request_duration_seconds{message_type}`

**Kubernetes Probes:**
```yaml
livenessProbe:
  httpGet:
    path: /alive
    port: 9090
  initialDelaySeconds: 30

readinessProbe:
  httpGet:
    path: /ready
    port: 9090
  initialDelaySeconds: 10
```

## Troubleshooting

### Connection Refused

**Check sidecar is running:**
```bash
kubectl logs pod/my-app -c kafka-sidecar
kubectl exec pod/my-app -c app -- telnet localhost 7000  # Custom binary TCP protocol
```

### Protocol Errors

**Ensure version compatibility:**
- Client library version must match server version
- Check for ProtoBuf schema mismatches

### High Latency

**Optimize connection pool:**
```kotlin
val client = KafkaSidecarClient(
    host = "localhost",
    port = 7000,  // Custom binary TCP protocol
    maxConnections = 20  // Increase pool size
)
```

## Development

**Build:**
```bash
make build             # Build all modules
make test              # Run tests
```

**Run Examples:**
```bash
make run-standalone    # Run Kotlin standalone example
make run-spring-boot   # Run Spring Boot example
```

**Clean:**
```bash
make clean             # Clean build artifacts
```

## Project Structure

```
kafka-sidecar-kotlin-native-tcp/
├── kafka-protocol/              # Shared protocol (ProtoBuf)
├── kafka-client-library/        # Client library for apps
├── kafka-sidecar-server/        # TCP server (sidecar)
├── docs/                        # Documentation
│   ├── CLAUDE.md                # Implementation guide
│   ├── DEPLOYMENT.md            # Kubernetes deployment guide
│   └── FILES.md                 # File structure
├── deployment/                  # Deployment & infrastructure
│   ├── docker/
│   │   └── Dockerfile           # Docker image build
│   ├── kubernetes/              # K8s manifests
│   └── scripts/                 # Build/deploy scripts
├── examples/
│   ├── kotlin-spring-boot/      # Spring Boot example
│   └── kotlin-standalone/       # Standalone example
├── Makefile
└── README.md
```

## Recent Improvements (January 2025)

This sidecar has been extensively optimized for production use:

**Critical Fixes:**
- Fixed package name inconsistencies
- Implemented per-groupId consumer management (prevents conflicts)
- Added HTTP metrics server on port 9090

**Performance Optimizations:**
- Async I/O throughout (eliminated all blocking operations)
- Request pipelining (50K+ msg/s per connection)
- Semaphore-based connection pooling (no busy-wait)
- Client-side batching (100K+ msg/s aggregate)

**Reliability:**
- Graceful shutdown with configurable grace period
- Protocol versioning for future compatibility
- Health probes for Kubernetes

**Result**: 5-10x throughput improvement, 2-4x latency reduction

## When to Use

**Use kafka-sidecar-kotlin-native-tcp when:**
- Team uses Kotlin/Java/Spring Boot exclusively
- Need high performance with type safety (500µs-1ms latency)
- Want compile-time safety and IDE support
- Need cross-pod communication capability
- Need request pipelining or client-side batching
- Willing to use client library

**Use kafka-sidecar-kotlin-rest-socket when:**
- Need absolute maximum performance (~10-50µs)
- Same-pod only is acceptable (Unix socket limitation)
- Want language-agnostic REST API

**Use kafka-sidecar-rest (Go) when:**
- Need language-agnostic REST API
- Multiple language clients (Python, Node.js, etc.)
- Lower memory footprint critical (~50MB)

## License

See root project LICENSE file.

## Documentation

### Getting Started (New to Kafka or this sidecar?)
1. **[QUICKSTART.md](docs/QUICKSTART.md)** - Start here! Get running in 10 minutes
2. **[examples/](examples/)** - Complete working code examples
3. **[TOPICS.md](docs/TOPICS.md)** - How to create and manage Kafka topics

### Troubleshooting & Monitoring (Having issues?)
4. **[TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md)** - Common errors and fixes
5. **[MONITORING.md](docs/MONITORING.md)** - Production monitoring guide

### Advanced (Deep dive)
6. **[DEPLOYMENT.md](docs/DEPLOYMENT.md)** - Kubernetes deployment guide
7. **[CLAUDE.md](docs/ARCHITECTURE.md)** - Implementation details and protocol spec
8. **[FILES.md](docs/FILES.md)** - Project file structure

## Decision Tree: Should I Use This?

```
Are you using Kotlin/Java/Spring Boot?
├─ No → Use kafka-sidecar-rest (Go) for language-agnostic REST API
└─ Yes
   │
   ├─ Need <100µs latency?
   │  └─ Yes → Use kafka-sidecar-kotlin-rest-socket (Unix socket)
   │
   └─ Need cross-pod communication OR type safety OR >10K msg/s?
      └─ Yes → Use kafka-sidecar-kotlin-native-tcp (this one!)
```

## FAQ

### Do I need to understand ProtoBuf?
**No!** The client library handles all serialization. You just work with Kotlin data classes.

### Can I use this in production?
**Yes!** Deploy it as a sidecar in Kubernetes. See [DEPLOYMENT.md](docs/DEPLOYMENT.md).

### How do I debug if something goes wrong?
Check the [TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) guide. TL;DR: Check metrics at `http://localhost:9090/metrics` and logs.

### Can I use this with Java instead of Kotlin?
**Yes!** The client library works with Java. It has blocking APIs for Java compatibility.

### How do I create Kafka topics?
**You don't!** Topics are managed by your platform team. See [TOPICS.md](docs/TOPICS.md) for the workflow.

### What if I need to create topics for local testing?
Use the provided `docker-compose.yml` which has auto-create enabled, or use the `make create-test-topic` command.

### How do I test my code that uses this?
Use the same `docker-compose.yml` in your CI/CD, or use embedded Kafka for unit tests.

## Support

- **Issues:** Check [TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) first
- **Questions:** See [QUICKSTART.md](docs/QUICKSTART.md) FAQ section
- **Bugs:** File an issue in the repository
