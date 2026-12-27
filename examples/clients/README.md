> **Historical Kotlin prototype (5901687).** See the [Go sidecar plan](../../README.md) for current guidance.

# Client Examples

This directory contains complete working examples for using the Kafka gRPC Sidecar in multiple languages.

## Available Languages

### [Kotlin](kotlin/README.md)
- Full coroutines support
- Streaming consumer with Flow
- Type-safe client with generated stubs
- Complete error handling examples

**Quick Start:**
```kotlin
val channel = ManagedChannelBuilder.forAddress("127.0.0.1", 7000).usePlaintext().build()
val client = KafkaSidecarGrpcKt.KafkaSidecarCoroutineStub(channel)

client.produce(ProduceRequest.newBuilder()
    .setTopic("orders")
    .addMessages(ProducerMessage.newBuilder().setValue("test").build())
    .build())
```

### [Python](python/README.md)
- Synchronous and async/await support
- Simple dynamic proto loading
- Context manager pattern
- Batch producer implementation

**Quick Start:**
```python
import grpc
from kafka_sidecar_pb2 import *
from kafka_sidecar_pb2_grpc import KafkaSidecarStub

channel = grpc.insecure_channel('127.0.0.1:7000')
client = KafkaSidecarStub(channel)

response = client.Produce(ProduceRequest(
    topic='orders',
    messages=[ProducerMessage(value='test')]
))
```

### [Go](go/README.md)
- Idiomatic Go with context support
- Streaming with proper cancellation
- Connection management
- Graceful shutdown patterns

**Quick Start:**
```go
conn, _ := grpc.Dial("127.0.0.1:7000", grpc.WithInsecure())
client := pb.NewKafkaSidecarClient(conn)

resp, _ := client.Produce(ctx, &pb.ProduceRequest{
    Topic: "orders",
    Messages: []*pb.ProducerMessage{{Value: "test"}},
})
```

### [JavaScript/Node.js](javascript/README.md)
- Dynamic proto loading (no code generation required)
- Promise and callback patterns
- Streaming with backpressure
- Batch producer with auto-flush

**Quick Start:**
```javascript
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');

const packageDefinition = protoLoader.loadSync('kafka_sidecar.proto');
const proto = grpc.loadPackageDefinition(packageDefinition).kafka.sidecar;

const client = new proto.KafkaSidecar('127.0.0.1:7000',
    grpc.credentials.createInsecure());

client.Produce({
    topic: 'orders',
    messages: [{value: 'test'}]
}, (err, response) => {
    console.log(`Success: ${response.success}`);
});
```

### [Java](java/README.md)
- Blocking and async stubs
- Try-with-resources support
- Maven and Gradle support
- JUnit testing examples

**Quick Start:**
```java
ManagedChannel channel = ManagedChannelBuilder
    .forAddress("127.0.0.1", 7000)
    .usePlaintext()
    .build();

KafkaSidecarBlockingStub stub = KafkaSidecarGrpc.newBlockingStub(channel);

ProduceResponse response = stub.produce(ProduceRequest.newBuilder()
    .setTopic("orders")
    .addMessages(ProducerMessage.newBuilder().setValue("test").build())
    .build());
```

## Common Patterns

All examples demonstrate:

1. **Producer/Consumer Pattern**
   - Produce messages to topics
   - Consume messages with streaming
   - Commit offsets

2. **Health Checks**
   - Check sidecar health
   - Get uptime information

3. **Admin Operations**
   - List topics
   - Describe topics
   - List and describe consumer groups

4. **Error Handling**
   - gRPC status code handling
   - Retry logic
   - Graceful degradation

5. **Batch Processing**
   - Batch producer implementations
   - Auto-flush mechanisms
   - Memory-efficient buffering

6. **Best Practices**
   - Connection management
   - Resource cleanup
   - Configuration from environment
   - Testing patterns

## Generating Client Stubs

Each language has specific instructions for generating gRPC client stubs from the proto file:

### Kotlin/Java
```bash
./gradlew :modules:kafka-protocol:generateProto
```

### Python
```bash
python -m grpc_tools.protoc \
  --python_out=. \
  --grpc_python_out=. \
  modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

### Go
```bash
protoc --go_out=. --go-grpc_out=. \
  modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

### JavaScript/Node.js
```bash
# Option 1: Dynamic loading (no generation needed)
npm install @grpc/grpc-js @grpc/proto-loader

# Option 2: Static generation
grpc_tools_node_protoc \
  --js_out=. --grpc_out=. \
  modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

## Running Examples

### With Sidecar in Kubernetes

All examples work with the sidecar deployed in the same pod:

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
          value: "127.0.0.1"  # Localhost only
        - name: KAFKA_SIDECAR_PORT
          value: "7000"

      - name: kafka-sidecar
        image: kafka-sidecar-grpc:latest
        env:
        - name: GRPC_HOST
          value: "127.0.0.1"  # CRITICAL: localhost only
        - name: GRPC_PORT
          value: "7000"
        - name: KAFKA_BOOTSTRAP_SERVERS
          value: "kafka:9092"
```

### Local Development

For local testing without Kubernetes:

```bash
# Terminal 1: Start sidecar
cd kafka-sidecar-grpc
./gradlew :modules:kafka-sidecar-server:run

# Terminal 2: Run any client example
cd examples/clients/<language>
# Follow language-specific instructions
```

## Language Comparison

| Feature | Kotlin | Python | Go | JavaScript | Java |
|---------|--------|--------|-------|------------|------|
| **Coroutines** | ✅ Native | ✅ async/await | ✅ goroutines | ✅ async/await | ❌ |
| **Streaming** | Flow | Iterator | Channel | Stream | Iterator |
| **Generation** | Required | Required | Required | Optional | Required |
| **Complexity** | Medium | Low | Medium | Low | Medium |
| **Performance** | Very High | Medium | Very High | High | Very High |
| **Type Safety** | Strong | Dynamic | Strong | Dynamic | Strong |

## Testing

Each example includes testing patterns:

- **Unit Tests**: Testing with mocked clients
- **Integration Tests**: Testing with real sidecar
- **Error Scenarios**: Testing failure handling

## Configuration

All examples support configuration via environment variables:

```bash
export KAFKA_SIDECAR_HOST=127.0.0.1
export KAFKA_SIDECAR_PORT=7000
```

## Troubleshooting

### Connection Refused

If you can't connect to the sidecar:

```bash
# Check sidecar is running
kubectl logs pod/my-app -c kafka-sidecar

# Test connectivity
kubectl exec pod/my-app -c app -- nc -zv 127.0.0.1 7000
```

### gRPC Errors

All examples show how to handle common gRPC errors:

- `UNAVAILABLE`: Sidecar not running
- `DEADLINE_EXCEEDED`: Request timeout
- `INVALID_ARGUMENT`: Bad request format
- `UNKNOWN`: Unexpected server error

### Proto File Issues

Make sure you're using the correct proto file:
```bash
# Proto file location
modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

## Performance Tips

1. **Connection Pooling**: Reuse gRPC channels
2. **Batch Messages**: Use batch producer patterns
3. **Streaming**: Use streaming consume for high throughput
4. **Timeouts**: Set appropriate timeouts for your use case
5. **Keepalive**: Configure keepalive for long-lived connections

## Additional Resources

- [Main README](../../README.md) - Project overview
- [Proto File](../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto) - gRPC service definition
- [Deployment Guide](../../deployment/kubernetes/sidecar-only/deployment.yaml) - Kubernetes deployment
- [Troubleshooting](../../README.md#troubleshooting) - Common issues

## Contributing

When adding a new language example:

1. Create directory: `examples/clients/<language>/`
2. Add `README.md` with complete setup instructions
3. Include working code examples
4. Add best practices section
5. Include error handling examples
6. Add testing examples
7. Update this overview document

## Support

For issues or questions:
- Check the language-specific README
- Review [main documentation](../../README.md)
- Check [GitHub issues](https://github.com/your-repo/issues)
