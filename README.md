# Kafka gRPC Sidecar

> A high-performance Kafka sidecar using gRPC for multi-language support with localhost-only deployment.

## What is This?

This is a **Kafka sidecar** - a helper service that runs alongside your application in the same Kubernetes pod and handles all Kafka complexity for you. Instead of managing Kafka clients, connection pools, and error handling yourself, you just send gRPC requests to the sidecar.

**Perfect for:**
- Multi-language applications (Kotlin, Java, Python, Go, JavaScript, etc.)
- Kubernetes deployments (sidecar pattern)
- Teams wanting simple Kafka access without managing clients
- Developers who want standard gRPC tooling and auto-generated clients

**Not for:**
- Creating/deleting topics (use infrastructure tools)
- Kafka cluster administration

## Why gRPC?

- **Multi-Language Support**: Auto-generated clients for 10+ languages
- **Standard Protocol**: HTTP/2, ProtoBuf, streaming built-in
- **Production Ready**: Health checks, reflection, load balancing
- **Simple**: No custom protocol to learn, just use gRPC
- **Fast**: ~0.2-0.8ms latency (localhost)

## Quick Start

### 1. Generate Client Stubs

**Kotlin/Java:**
```bash
./gradlew :modules:kafka-protocol:generateProto
# Generated stubs in modules/kafka-protocol/build/generated/
```

**Python:**
```bash
python -m grpc_tools.protoc \
  --python_out=. \
  --grpc_python_out=. \
  modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

**Go:**
```bash
protoc --go_out=. --go-grpc_out=. \
  modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

**JavaScript/Node.js:**
```bash
grpc_tools_node_protoc \
  --js_out=import_style=commonjs:. \
  --grpc_out=grpc_js:. \
  modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

### 2. Use the Client

**Kotlin:**
```kotlin
import com.kafka.sidecar.grpc.*
import io.grpc.ManagedChannelBuilder

// Create gRPC channel (localhost only in sidecar mode)
val channel = ManagedChannelBuilder
    .forAddress("127.0.0.1", 7000)
    .usePlaintext()
    .build()

val client = KafkaSidecarGrpcKt.KafkaSidecarCoroutineStub(channel)

// Produce (simple)
val response = client.produce(
    ProduceRequest.newBuilder()
        .setTopic("orders")
        .addMessages(ProducerMessage.newBuilder()
            .setValue("""{"orderId":"123","amount":99.99}""")
            .build())
        .build()
)
println("Sent: ${response.success} success, ${response.failed} failed")

// Consume (streaming)
client.consume(
    ConsumeRequest.newBuilder()
        .addTopics("orders")
        .setGroupId("my-group")
        .setTimeout(5000)
        .setMaxMessages(100)
        .build()
).collect { message ->
    println("Received: ${message.value}")
}

// Commit
client.commit(
    CommitRequest.newBuilder()
        .setGroupId("my-group")
        .addTopics("orders")
        .build()
)
```

**Python:**
```python
import grpc
from kafka_sidecar_pb2 import *
from kafka_sidecar_pb2_grpc import KafkaSidecarStub

# Create gRPC channel (localhost only in sidecar mode)
channel = grpc.insecure_channel('127.0.0.1:7000')
client = KafkaSidecarStub(channel)

# Produce (simple)
response = client.Produce(ProduceRequest(
    topic='orders',
    messages=[ProducerMessage(
        value='{"orderId":"123","amount":99.99}'
    )]
))
print(f'Sent: {response.success} success, {response.failed} failed')

# Consume (streaming)
for message in client.Consume(ConsumeRequest(
    topics=['orders'],
    group_id='my-group',
    timeout=5000,
    max_messages=100
)):
    print(f'Received: {message.value}')

# Commit
client.Commit(CommitRequest(
    group_id='my-group',
    topics=['orders']
))
```

**Go:**
```go
package main

import (
    "context"
    "log"
    "google.golang.org/grpc"
    pb "path/to/kafka_sidecar"
)

func main() {
    // Create gRPC connection (localhost only in sidecar mode)
    conn, _ := grpc.Dial("127.0.0.1:7000", grpc.WithInsecure())
    defer conn.Close()

    client := pb.NewKafkaSidecarClient(conn)
    ctx := context.Background()

    // Produce (simple)
    resp, _ := client.Produce(ctx, &pb.ProduceRequest{
        Topic: "orders",
        Messages: []*pb.ProducerMessage{
            {Value: `{"orderId":"123","amount":99.99}`},
        },
    })
    log.Printf("Sent: %d success, %d failed", resp.Success, resp.Failed)

    // Consume (streaming)
    stream, _ := client.Consume(ctx, &pb.ConsumeRequest{
        Topics:      []string{"orders"},
        GroupId:     "my-group",
        Timeout:     5000,
        MaxMessages: 100,
    })

    for {
        msg, err := stream.Recv()
        if err != nil {
            break
        }
        log.Printf("Received: %s", msg.Value)
    }

    // Commit
    client.Commit(ctx, &pb.CommitRequest{
        GroupId: "my-group",
        Topics:  []string{"orders"},
    })
}
```

**JavaScript/Node.js:**
```javascript
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');

// Load proto file
const packageDefinition = protoLoader.loadSync('kafka_sidecar.proto');
const proto = grpc.loadPackageDefinition(packageDefinition).kafka.sidecar;

// Create client (localhost only in sidecar mode)
const client = new proto.KafkaSidecar('127.0.0.1:7000',
    grpc.credentials.createInsecure());

// Produce (simple)
client.Produce({
    topic: 'orders',
    messages: [{
        value: '{"orderId":"123","amount":99.99}'
    }]
}, (err, response) => {
    console.log(`Sent: ${response.success} success, ${response.failed} failed`);
});

// Consume (streaming)
const stream = client.Consume({
    topics: ['orders'],
    group_id: 'my-group',
    timeout: 5000,
    max_messages: 100
});

stream.on('data', (message) => {
    console.log(`Received: ${message.value}`);
});

stream.on('end', () => {
    // Commit
    client.Commit({
        group_id: 'my-group',
        topics: ['orders']
    }, (err, response) => {
        console.log(`Commit status: ${response.status}`);
    });
});
```

## Architecture

```
┌─────────────────────────────────────────┐
│         Kubernetes Pod                  │
│                                         │
│  ┌──────────┐  gRPC/HTTP/2  ┌─────────┐│
│  │   App    │────────────────► Sidecar ││
│  │Container │  (localhost:   │Container││
│  │          │   127.0.0.1:   │         ││
│  │(Any Lang)│     7000)      │ (Kotlin)││
│  └──────────┘                └─────────┘│
│                                    │     │
└────────────────────────────────────┼─────┘
                                     │
                                     │ Kafka Protocol
                                     │ over TCP
                                     │ (kafka-clients lib)
                                     │
                              ┌──────▼──────┐
                              │    Kafka    │
                              │   Cluster   │
                              │ (port 9092) │
                              └─────────────┘
```

### Communication Flow

1. **App → Sidecar**: gRPC over HTTP/2 on `127.0.0.1:7000` (localhost only, no network exposure)
2. **Sidecar → Kafka**: Native Kafka protocol over TCP using official `kafka-clients` library

### Security Model

- Sidecar binds to `127.0.0.1:7000` (localhost only)
- No Kubernetes Service exposes port 7000
- Only accessible from containers in the same pod
- No TLS needed (localhost is inherently secure)

## gRPC API

The sidecar exposes 8 RPC methods:

| Method | Type | Description |
|--------|------|-------------|
| **Produce** | Unary | Send messages to a Kafka topic |
| **Consume** | Server Streaming | Consume messages from topics |
| **Commit** | Unary | Commit consumer offsets |
| **Health** | Unary | Health check with uptime |
| **ListTopics** | Unary | List all topics (read-only) |
| **DescribeTopic** | Unary | Get topic details (read-only) |
| **ListConsumerGroups** | Unary | List consumer groups (read-only) |
| **DescribeConsumerGroup** | Unary | Get group details (read-only) |

See [kafka_sidecar.proto](modules/kafka-protocol/src/main/proto/kafka_sidecar.proto) for full API definition.

### Optional Features

**Keys and Headers are Optional**

The simplest produce message only needs a value:

```kotlin
// Kotlin - minimal
ProducerMessage.newBuilder()
    .setValue("my message")
    .build()
```

```python
# Python - minimal
ProducerMessage(value='my message')
```

```go
// Go - minimal
&pb.ProducerMessage{Value: "my message"}
```

**Add a Key** (for partitioning):

```kotlin
ProducerMessage.newBuilder()
    .setKey("user-123")
    .setValue("my message")
    .build()
```

**Add Headers** (for metadata/tracing):

```kotlin
ProducerMessage.newBuilder()
    .setValue("my message")
    .putHeaders("trace-id", "abc123")
    .putHeaders("source", "payment-service")
    .build()
```

Headers are useful for:
- Tracing/correlation IDs
- Message metadata (source, version, etc.)
- Routing hints
- Custom application data

But if you don't need them, just omit them!

## Deployment

### Sidecar Pattern (Recommended)

Deploy the sidecar in the same pod as your application:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-app
spec:
  replicas: 3
  template:
    spec:
      containers:
      # Your application
      - name: app
        image: my-app:latest
        env:
        - name: KAFKA_SIDECAR_HOST
          value: "127.0.0.1"  # Localhost only
        - name: KAFKA_SIDECAR_PORT
          value: "7000"

      # Kafka sidecar
      - name: kafka-sidecar
        image: kafka-sidecar-grpc:latest
        env:
        - name: GRPC_HOST
          value: "127.0.0.1"  # CRITICAL: localhost only!
        - name: GRPC_PORT
          value: "7000"
        - name: KAFKA_BOOTSTRAP_SERVERS
          value: "kafka:9092"

        # gRPC health checks (Kubernetes 1.24+)
        livenessProbe:
          grpc:
            port: 7000
        readinessProbe:
          grpc:
            port: 7000

---
# Service only exposes the application (NOT the sidecar)
apiVersion: v1
kind: Service
metadata:
  name: my-app
spec:
  ports:
  - port: 80
    targetPort: 8080  # App's HTTP port
  # NO port 7000 - sidecar not exposed
```

See [deployment/kubernetes/sidecar-only/deployment.yaml](deployment/kubernetes/sidecar-only/deployment.yaml) for a complete example.

### Verify Localhost Binding

Run the verification script to ensure sidecar is localhost-only:

```bash
./scripts/verify-sidecar-localhost.sh "app=my-app"
```

Expected output:
```
✓ Sidecar is listening on localhost:7000 (CORRECT)
✓ App can reach sidecar on localhost
✓ Service does not expose sidecar port (CORRECT)
✓ External access to sidecar is blocked (CORRECT)
```

## Configuration

**Environment Variables:**

| Variable | Default | Description |
|----------|---------|-------------|
| `GRPC_HOST` | `127.0.0.1` | gRPC server bind address (MUST be localhost) |
| `GRPC_PORT` | `7000` | gRPC server port |
| `KAFKA_BOOTSTRAP_SERVERS` | - | Kafka broker addresses |
| `CONFIG_PATH` | - | Path to application.json |

**application.json:**
```json
{
  "server": {
    "grpcHost": "127.0.0.1",
    "grpcPort": 7000,
    "metricsPort": 9090
  },
  "kafka": {
    "bootstrapServers": "kafka:9092",
    "producer": {
      "compressionType": "LZ4",
      "acks": "ALL",
      "enableIdempotence": true,
      "lingerMs": 10,
      "batchSize": 16384
    },
    "consumer": {
      "enableAutoCommit": false,
      "isolationLevel": "READ_COMMITTED",
      "autoOffsetReset": "EARLIEST"
    }
  }
}
```

## Performance

| Metric | Value | Notes |
|--------|-------|-------|
| **Latency (localhost)** | 0.2-0.8ms | gRPC overhead minimal |
| **Throughput** | 50K+ msg/s | With concurrent requests |
| **Protocol** | HTTP/2 + ProtoBuf | Standard gRPC stack |
| **Serialization** | ProtoBuf | 2-5x faster than JSON |
| **Connection** | Multiplexed | HTTP/2 streams |

Comparison to custom TCP protocol:
- Custom TCP: 0.1-0.5ms
- gRPC: 0.2-0.8ms
- **Additional overhead: ~0.1-0.3ms (negligible)**

Context:
- Kafka produce latency: 5-20ms
- Network jitter: 1-5ms
- **gRPC overhead: <3% of total latency**

## Monitoring

The sidecar exposes metrics on HTTP port 9090:

**Endpoints:**
- `/actuator/prometheus` - Prometheus metrics
- `/metrics` - Alternative metrics endpoint
- `/health` - Health check
- `/ready` - Readiness probe
- `/alive` - Liveness probe

**Access metrics:**
```bash
kubectl port-forward pod/my-app 9090:9090 -c kafka-sidecar
curl http://localhost:9090/actuator/prometheus
```

**Key metrics:**
- `kafka_producer_messages_sent_total{topic}`
- `kafka_consumer_messages_received_total{topic}`
- `grpc_server_handled_total{method}`
- `grpc_server_handling_seconds{method}`

## Testing with grpcurl

Test the sidecar using grpcurl:

```bash
# Install grpcurl
brew install grpcurl  # macOS
go install github.com/fullstorydev/grpcurl/cmd/grpcurl@latest  # Other

# Port-forward to sidecar
kubectl port-forward pod/my-app 7000:7000 -c kafka-sidecar

# Health check
grpcurl -plaintext localhost:7000 grpc.health.v1.Health/Check

# List services
grpcurl -plaintext localhost:7000 list

# Describe service
grpcurl -plaintext localhost:7000 describe kafka.sidecar.KafkaSidecar

# Produce message
grpcurl -plaintext -d '{
  "topic": "test",
  "messages": [{"value": "hello world"}]
}' localhost:7000 kafka.sidecar.KafkaSidecar/Produce

# List topics
grpcurl -plaintext -d '{"include_internal": false}' \
  localhost:7000 kafka.sidecar.KafkaSidecar/ListTopics
```

## Development

**Build:**
```bash
./gradlew build                    # Build all modules
./gradlew :modules:kafka-protocol:generateProto  # Generate gRPC stubs
./gradlew test                     # Run tests
```

**Run locally:**
```bash
./gradlew :modules:kafka-sidecar-server:run
```

## Project Structure

```
kafka-sidecar-grpc/
├── modules/
│   ├── kafka-protocol/          # gRPC proto file + generated stubs
│   │   └── src/main/proto/
│   │       └── kafka_sidecar.proto
│   └── kafka-sidecar-server/    # gRPC server (Kotlin)
│       └── src/main/kotlin/com/kafka/sidecar/server/
│           ├── grpc/            # gRPC service implementation
│           ├── handlers/        # Business logic
│           ├── producer/        # Kafka producer
│           ├── consumer/        # Kafka consumer
│           └── metrics/         # Metrics server
├── deployment/kubernetes/sidecar-only/  # Kubernetes manifests
├── examples/clients/            # Client examples (5 languages)
├── scripts/                     # Helper scripts
└── docs/                        # Documentation
```

## Client Examples

Complete working examples for all languages:

- [Kotlin Client Example](examples/clients/kotlin/README.md)
- [Python Client Example](examples/clients/python/README.md)
- [Go Client Example](examples/clients/go/README.md)
- [JavaScript/Node.js Client Example](examples/clients/javascript/README.md)
- [Java Client Example](examples/clients/java/README.md)

## Troubleshooting

### Connection Refused

Check sidecar is running and listening:
```bash
kubectl logs pod/my-app -c kafka-sidecar
kubectl exec pod/my-app -c app -- nc -zv 127.0.0.1 7000
```

### gRPC Errors

Use grpcurl to debug:
```bash
# Check if server is responding
grpcurl -plaintext localhost:7000 list

# Test with reflection
grpcurl -plaintext localhost:7000 describe kafka.sidecar.KafkaSidecar
```

### Security Issue: Sidecar Not Localhost-Only

If the sidecar is accessible from outside the pod:
1. Check `GRPC_HOST` is set to `127.0.0.1`
2. Verify no Kubernetes Service exposes port 7000
3. Run verification script: `./scripts/verify-sidecar-localhost.sh`


## FAQ

### Why gRPC instead of REST?
gRPC is faster (HTTP/2, ProtoBuf), supports streaming, and has auto-generated clients for all languages.

### Do I need to understand ProtoBuf?
No! The gRPC code generator handles all serialization. You work with native types in your language.

### Can I use this in production?
Yes! Deploy as a sidecar with localhost-only binding. See [deployment examples](deployment/kubernetes/sidecar-only/).

### What languages are supported?
Any language with gRPC support: Kotlin, Java, Python, Go, JavaScript, Ruby, C#, PHP, C++, Rust, and more.

### How do I generate clients for my language?
See the [Quick Start](#quick-start) section for examples, or visit [grpc.io](https://grpc.io/docs/languages/) for your language.

### Is TLS required?
No. Since the sidecar binds to localhost only, communication is inherently secure within the pod.

### How do I create Kafka topics?
Topics are managed by your platform team or via infrastructure tools (Terraform, kubectl, etc.). The sidecar only produces/consumes messages.

## Documentation

- **[Sidecar Architecture](docs/SIDECAR_ONLY_ARCHITECTURE.md)** - Architecture deep-dive
- **[Deployment Example](deployment/kubernetes/sidecar-only/deployment.yaml)** - Kubernetes deployment
- **[Proto File](modules/kafka-protocol/src/main/proto/kafka_sidecar.proto)** - gRPC service definition
- **[Client Examples](examples/clients/README.md)** - Multi-language client examples

## License

See LICENSE file in root directory.
