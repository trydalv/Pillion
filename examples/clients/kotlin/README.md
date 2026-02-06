# Kotlin Client Example

Complete Kotlin example for using the Kafka gRPC Sidecar.

## Setup

### 1. Add Dependencies

**build.gradle.kts:**
```kotlin
plugins {
    kotlin("jvm") version "2.1.0"
    application
}

repositories {
    mavenCentral()
}

dependencies {
    // gRPC dependencies
    implementation("io.grpc:grpc-kotlin-stub:1.4.1")
    implementation("io.grpc:grpc-netty:1.60.1")
    implementation("io.grpc:grpc-protobuf:1.60.1")
    implementation("com.google.protobuf:protobuf-kotlin:3.25.1")

    // Coroutines
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")

    // Generated gRPC stubs (from kafka-protocol module)
    implementation(project(":modules:kafka-protocol"))
}
```

### 2. Generate gRPC Stubs

```bash
cd /path/to/kafka-sidecar-grpc
./gradlew :modules:kafka-protocol:generateProto
```

## Usage Examples

### Simple Producer/Consumer

```kotlin
import com.kafka.sidecar.grpc.*
import io.grpc.ManagedChannelBuilder
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    // Create gRPC channel (localhost only in sidecar mode)
    val channel = ManagedChannelBuilder
        .forAddress("127.0.0.1", 7000)
        .usePlaintext()
        .build()

    val client = KafkaSidecarGrpcKt.KafkaSidecarCoroutineStub(channel)

    try {
        // Produce messages (simple - no keys or headers needed)
        println("Producing messages...")
        val produceResponse = client.produce(
            ProduceRequest.newBuilder()
                .setTopic("orders")
                .addMessages(ProducerMessage.newBuilder()
                    .setValue("""{"orderId":"001","amount":99.99}""")
                    .build())
                .addMessages(ProducerMessage.newBuilder()
                    .setValue("""{"orderId":"002","amount":149.99}""")
                    .build())
                .build()
        )
        println("Produced: ${produceResponse.success} success, ${produceResponse.failed} failed")

        // Consume messages
        println("\nConsuming messages...")
        client.consume(
            ConsumeRequest.newBuilder()
                .addTopics("orders")
                .setGroupId("kotlin-consumer-group")
                .setTimeout(5000)
                .setMaxMessages(100)
                .build()
        ).collect { message ->
            println("Consumed: topic=${message.topic}, partition=${message.partition}, " +
                    "offset=${message.offset}, key=${message.key}, value=${message.value}")
        }

        // Commit offsets
        println("\nCommitting offsets...")
        val commitResponse = client.commit(
            CommitRequest.newBuilder()
                .setGroupId("kotlin-consumer-group")
                .addTopics("orders")
                .build()
        )
        println("Commit status: ${commitResponse.status}")

    } finally {
        channel.shutdown()
    }
}
```

### Health Check

```kotlin
suspend fun checkHealth(client: KafkaSidecarGrpcKt.KafkaSidecarCoroutineStub) {
    val healthResponse = client.health(
        HealthRequest.newBuilder()
            .setTimestamp(System.currentTimeMillis())
            .build()
    )
    println("Health: ${healthResponse.status}, uptime: ${healthResponse.uptime}ms")
}
```

### Admin Operations

```kotlin
suspend fun adminExamples(client: KafkaSidecarGrpcKt.KafkaSidecarCoroutineStub) {
    // List topics
    val topicsResponse = client.listTopics(
        ListTopicsRequest.newBuilder()
            .setIncludeInternal(false)
            .build()
    )
    println("Topics: ${topicsResponse.topicsList}")

    // Describe topic
    val describeResponse = client.describeTopic(
        DescribeTopicRequest.newBuilder()
            .setName("orders")
            .build()
    )
    println("Topic 'orders': ${describeResponse.partitions} partitions, " +
            "replication factor: ${describeResponse.replicationFactor}")

    // List consumer groups
    val groupsResponse = client.listConsumerGroups(
        ListConsumerGroupsRequest.newBuilder().build()
    )
    println("Consumer groups: ${groupsResponse.groupsList.size}")

    // Describe consumer group
    val groupResponse = client.describeConsumerGroup(
        DescribeConsumerGroupRequest.newBuilder()
            .setGroupId("kotlin-consumer-group")
            .build()
    )
    println("Group state: ${groupResponse.state}, members: ${groupResponse.membersCount}")
}
```

### Complete Application

See [KafkaSidecarClient.kt](KafkaSidecarClient.kt) for a complete, runnable example.

## Running the Example

### With Sidecar in Kubernetes

```bash
# Deploy your app with sidecar
kubectl apply -f deployment.yaml

# The app automatically connects to sidecar on localhost:7000
```

### Local Development

```bash
# Terminal 1: Start sidecar
cd kafka-sidecar-grpc
./gradlew :modules:kafka-sidecar-server:run

# Terminal 2: Run client
cd examples/clients/kotlin
./gradlew run
```

## Optional Features

### Keys and Headers

The simplest message only needs a value:

```kotlin
// Minimal - just a value
ProducerMessage.newBuilder()
    .setValue("my message")
    .build()
```

Add a key for partition routing:

```kotlin
// With key (for consistent partitioning)
ProducerMessage.newBuilder()
    .setKey("user-123")
    .setValue("""{"userId":"123","action":"purchase"}""")
    .build()
```

Add headers for metadata/tracing:

```kotlin
// With headers (for tracing, metadata, etc.)
ProducerMessage.newBuilder()
    .setValue("my message")
    .putHeaders("trace-id", "abc-123")
    .putHeaders("source", "payment-service")
    .putHeaders("version", "2.0")
    .build()
```

All together:

```kotlin
// Key + headers (full example)
ProducerMessage.newBuilder()
    .setKey("order-001")
    .setValue("""{"orderId":"001","amount":99.99}""")
    .putHeaders("trace-id", "xyz-789")
    .putHeaders("source", "kotlin-client")
    .build()
```

**When to use:**
- **No key**: For unordered events (logs, metrics)
- **With key**: For partition routing and ordering (user events, order updates)
- **Headers**: For tracing, metadata, routing hints (optional but useful for observability)

## Best Practices

### Connection Management

```kotlin
class KafkaClientManager(private val host: String, private val port: Int) : AutoCloseable {
    private val channel = ManagedChannelBuilder
        .forAddress(host, port)
        .usePlaintext()
        .build()

    val client = KafkaSidecarGrpcKt.KafkaSidecarCoroutineStub(channel)

    override fun close() {
        channel.shutdown()
        channel.awaitTermination(5, TimeUnit.SECONDS)
    }
}

// Usage
KafkaClientManager("127.0.0.1", 7000).use { manager ->
    runBlocking {
        manager.client.produce(...)
    }
}
```

### Error Handling

```kotlin
import io.grpc.StatusException

suspend fun safeProduce(client: KafkaSidecarGrpcKt.KafkaSidecarCoroutineStub,
                        topic: String,
                        value: String) {
    try {
        val response = client.produce(
            ProduceRequest.newBuilder()
                .setTopic(topic)
                .addMessages(ProducerMessage.newBuilder().setValue(value).build())
                .build()
        )

        if (response.failed > 0) {
            println("Some messages failed: ${response.errorsList}")
        }
    } catch (e: StatusException) {
        println("gRPC error: ${e.status}")
    } catch (e: Exception) {
        println("Unexpected error: ${e.message}")
    }
}
```

### Streaming Consumer

```kotlin
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.onCompletion

suspend fun consumeWithErrorHandling(client: KafkaSidecarGrpcKt.KafkaSidecarCoroutineStub) {
    client.consume(
        ConsumeRequest.newBuilder()
            .addTopics("orders")
            .setGroupId("my-group")
            .setTimeout(5000)
            .setMaxMessages(100)
            .build()
    )
    .catch { e ->
        println("Stream error: ${e.message}")
    }
    .onCompletion {
        println("Stream completed")
    }
    .collect { message ->
        processMessage(message)

        // Commit every 10 messages
        if (message.offset % 10L == 0L) {
            client.commit(
                CommitRequest.newBuilder()
                    .setGroupId("my-group")
                    .addTopics("orders")
                    .build()
            )
        }
    }
}
```

## Configuration

### Environment Variables

```kotlin
val sidecarHost = System.getenv("KAFKA_SIDECAR_HOST") ?: "127.0.0.1"
val sidecarPort = System.getenv("KAFKA_SIDECAR_PORT")?.toInt() ?: 7000

val channel = ManagedChannelBuilder
    .forAddress(sidecarHost, sidecarPort)
    .usePlaintext()
    .build()
```

### Timeouts

```kotlin
import java.util.concurrent.TimeUnit

val channel = ManagedChannelBuilder
    .forAddress("127.0.0.1", 7000)
    .usePlaintext()
    .keepAliveTime(30, TimeUnit.SECONDS)
    .keepAliveTimeout(10, TimeUnit.SECONDS)
    .build()
```

## Troubleshooting

### Connection Refused

```bash
# Check sidecar is running
kubectl logs pod/my-app -c kafka-sidecar

# Test connectivity
kubectl exec pod/my-app -c app -- nc -zv 127.0.0.1 7000
```

### gRPC Errors

```kotlin
import io.grpc.Status

try {
    client.produce(...)
} catch (e: StatusException) {
    when (e.status.code) {
        Status.Code.UNAVAILABLE -> println("Sidecar not available")
        Status.Code.DEADLINE_EXCEEDED -> println("Request timeout")
        Status.Code.INVALID_ARGUMENT -> println("Invalid request")
        else -> println("gRPC error: ${e.status}")
    }
}
```

## Next Steps

- See [deployment example](../../../deployment/kubernetes/sidecar-only/deployment.yaml)
- Read [gRPC service definition](../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto)
- Check [troubleshooting guide](../../../README.md#troubleshooting)
