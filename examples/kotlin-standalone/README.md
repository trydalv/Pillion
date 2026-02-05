# Kotlin Standalone Example - Direct TCP Client Usage

This is a **pure Kotlin application** that demonstrates direct usage of the `KafkaSidecarClient` library with the **custom binary TCP protocol** (port 7000).

**NO REST. NO HTTP. Pure Kafka TCP client library usage.**

## Architecture

```
┌─────────────────────┐
│  Kotlin Application │
│  (Standalone)       │
│                     │
│  - Direct TCP calls │
│  - Coroutines       │
│  - KafkaSidecarClient│
└──────────┬──────────┘
           │ TCP Binary Protocol (Port 7000)
           │ ProtoBuf Serialization
           ▼
┌─────────────────────┐
│  Kafka Sidecar      │
│  (TCP Server)       │
└──────────┬──────────┘
           │ Kafka Protocol
           ▼
┌─────────────────────┐
│   Kafka Cluster     │
└─────────────────────┘
```

## What This Example Demonstrates

- [INCLUDED] **Direct TCP client usage** - No REST, no HTTP, pure binary protocol
- [INCLUDED] **KafkaSidecarClient API** - Type-safe Kotlin client library
- [INCLUDED] **Health checks** - Verify sidecar connectivity
- [INCLUDED] **Producing messages** - Send messages to Kafka topics
- [INCLUDED] **Batch consumption** - Poll for messages in batches
- [INCLUDED] **Streaming consumption** - Use Kotlin Flow for continuous processing
- [INCLUDED] **Offset management** - Commit offsets after processing
- [INCLUDED] **Partition keys** - Control message routing with keys
- [INCLUDED] **Message headers** - Add metadata to messages
- [INCLUDED] **Error handling** - Proper exception handling

## Prerequisites

1. **Java 17+** installed
2. **Kafka Sidecar** running on port 7000
3. **Kafka Cluster** accessible and configured in sidecar
4. **Kafka Topic** created: `orders`

## Quick Start

### 1. Start the Kafka Sidecar

From the project root:

```bash
./gradlew :kafka-sidecar-server:run
```

The sidecar will start on:
- **Port 7000**: Custom binary TCP protocol
- **Port 9091**: HTTP metrics endpoint

### 2. Create Kafka Topic

```bash
kafka-topics --bootstrap-server localhost:9092 \
  --create --topic orders \
  --partitions 3 \
  --replication-factor 1
```

### 3. Run the Standalone Application

```bash
# From project root
./gradlew :examples:kotlin-standalone:run
```

Or build and run the JAR:

```bash
./gradlew :examples:kotlin-standalone:build
java -jar examples/kotlin-standalone/build/libs/kotlin-standalone.jar
```

## Configuration

The application uses environment variables:

```bash
# Sidecar host (default: localhost)
export KAFKA_SIDECAR_HOST=localhost

# Sidecar port (default: 7000)
export KAFKA_SIDECAR_PORT=7000
```

## Code Walkthrough

### Creating the Client

```kotlin
val client = KafkaSidecarClient(
    host = "localhost",
    port = 7000,  // Custom binary TCP protocol
    maxConnections = 10
)
```

### Health Check

```kotlin
val health = client.health()
println("Status: ${health.status}, Uptime: ${health.uptime}ms")
```

### Producing Messages

```kotlin
val messages = listOf(
    ProducerMessage(
        key = "customer-001",
        value = """{"orderId":"order-001","amount":99.99}""",
        headers = mapOf("source" to "standalone-app")
    )
)

val result = client.produce("orders", messages)
println("Success: ${result.success}, Failed: ${result.failed}")
```

### Batch Consumption

```kotlin
val response = client.consume(
    topics = listOf("orders"),
    groupId = "my-consumer-group",
    timeout = 5000,
    maxMessages = 100
)

response.messages.forEach { message ->
    println("Received: ${message.value}")
}

// Commit offsets
if (response.count > 0) {
    client.commit("my-consumer-group", listOf("orders"))
}
```

### Streaming Consumption (Flow)

```kotlin
client.consumeFlow(listOf("orders"), "streaming-group")
    .collect { message ->
        println("Stream: ${message.value}")
        client.commit("streaming-group", listOf("orders"))
    }
```

## Example Output

```
[main] INFO  - Starting Kafka Standalone Application
[main] INFO  - Using TCP Binary Protocol (Port 7000)
[main] INFO  - === Health Check ===
[main] INFO  - Sidecar Status: UP
[main] INFO  - Sidecar Uptime: 123456ms

[main] INFO  - === Producing Messages ===
[main] INFO  - Producing 3 messages to topic: orders
[main] INFO  - [SUCCESS] Success: 3 messages
[main] INFO  - [FAILED] Failed: 0 messages

[main] INFO  - === Consuming Messages ===
[main] INFO  - Consuming from topics: [orders]
[main] INFO  - Consumer group: standalone-consumer-group
[main] INFO  - Received 3 messages
[main] INFO  - Message [orders:0:42] key=customer-001, value={"orderId":"order-001","amount":99.99,...}
[main] INFO  - Message [orders:1:43] key=customer-002, value={"orderId":"order-002","amount":149.99,...}
[main] INFO  - Message [orders:0:44] key=customer-001, value={"orderId":"order-003","amount":199.99,...}
[main] INFO  - Commit status: SUCCESS

[main] INFO  - === Streaming Consumption ===
[main] INFO  - Starting streaming consumer for topics: [orders]
[main] INFO  - Stream [1] [orders:0:45] key=customer-001, value={"orderId":"order-001",...}
[main] INFO  - Stream [2] [orders:1:46] key=customer-002, value={"orderId":"order-002",...}
[main] INFO  - Demo complete, processed 5 messages

[main] INFO  - === Shutting Down ===
[main] INFO  - Application stopped
```

## Key Features

### 1. Direct TCP Communication

No HTTP layer - communicates directly with Kafka Sidecar using custom binary protocol:

```kotlin
// Creates TCP connection to port 7000
val client = KafkaSidecarClient("localhost", 7000)
```

### 2. Type-Safe API

Compile-time safety with Kotlin data classes:

```kotlin
data class ProducerMessage(
    val key: String? = null,
    val value: String,
    val headers: Map<String, String> = emptyMap()
)
```

### 3. Kotlin Coroutines

Async operations throughout:

```kotlin
suspend fun produce(topic: String, messages: List<ProducerMessage>): ProduceResponse
```

### 4. Connection Pooling

Efficient resource management:

```kotlin
KafkaSidecarClient(maxConnections = 10)  // Pool of 10 TCP connections
```

### 5. Kotlin Flow

Reactive streaming with backpressure:

```kotlin
fun consumeFlow(topics: List<String>, groupId: String): Flow<KafkaMessage>
```

## Testing

### Manual Testing

```bash
# Terminal 1: Start sidecar
./gradlew :kafka-sidecar-server:run

# Terminal 2: Run application
./gradlew :examples:kotlin-standalone:run
```

### Verify Messages in Kafka

```bash
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning \
  --property print.key=true \
  --property print.headers=true
```

## Troubleshooting

### Connection Refused

**Error**: `Connection refused to localhost:7000`

**Fix**: Ensure Kafka Sidecar is running:

```bash
# Check if port 7000 is listening
lsof -i:7000

# Start sidecar if not running
./gradlew :kafka-sidecar-server:run
```

### Topic Does Not Exist

**Error**: `UNKNOWN_TOPIC_OR_PARTITION`

**Fix**: Create the topic:

```bash
kafka-topics --bootstrap-server localhost:9092 \
  --create --topic orders \
  --partitions 3 \
  --replication-factor 1
```

### Sidecar Health Check Fails

**Error**: `Sidecar health check failed`

**Fix**: Verify sidecar configuration and Kafka cluster connectivity:

```bash
# Check sidecar logs
./gradlew :kafka-sidecar-server:run

# Check metrics endpoint
curl http://localhost:9091/health
```

## Best Practices

1. **Always close the client**: Use `try-finally` or `.use { }` to ensure cleanup
2. **Handle errors gracefully**: Catch exceptions and implement retry logic
3. **Commit offsets**: Always commit after successful message processing
4. **Use partition keys**: For ordering guarantees within partitions
5. **Add headers**: Include metadata for tracing and debugging
6. **Connection pooling**: Configure appropriate pool size for your load
7. **Batch operations**: Group multiple produces for better throughput

## Comparison with Spring Boot Example

| Aspect | Standalone Example | Spring Boot Example |
|--------|-------------------|---------------------|
| **Framework** | Pure Kotlin | Spring Boot |
| **Dependencies** | Minimal | Spring Boot + Web |
| **Interface** | Direct code | REST API |
| **Use Case** | Backend services | Web applications |
| **Complexity** | Simple | Moderate |
| **Startup Time** | Fast (~1s) | Slower (~3-5s) |

**Choose Standalone when:**
- Building backend services or microservices
- Want minimal dependencies
- Need fast startup times
- Don't need HTTP interface

**Choose Spring Boot when:**
- Building web applications or APIs
- Already using Spring ecosystem
- Need REST endpoints for frontend
- Want dependency injection and Spring features

## Next Steps

1. Explore the [Complete Spring Boot Example](../complete-spring-boot-example/README.md) for REST API integration
2. Read the [Main README](../../README.md) for architecture overview
3. Check [CLAUDE.md](../../CLAUDE.md) for protocol specification
4. Review the [client library source](../../kafka-client-library/) for advanced usage

## Learn More

- [Kafka Sidecar Documentation](../../README.md)
- [Protocol Specification](../../CLAUDE.md)
- [Client Library API](../../kafka-client-library/README.md)
- [Kotlin Coroutines Guide](https://kotlinlang.org/docs/coroutines-guide.html)
