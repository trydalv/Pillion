# Java Client Example

Complete Java example for using the Kafka gRPC Sidecar.

## Setup

### 1. Add Dependencies

**Maven (pom.xml):**
```xml
<dependencies>
    <!-- gRPC -->
    <dependency>
        <groupId>io.grpc</groupId>
        <artifactId>grpc-netty</artifactId>
        <version>1.60.1</version>
    </dependency>
    <dependency>
        <groupId>io.grpc</groupId>
        <artifactId>grpc-protobuf</artifactId>
        <version>1.60.1</version>
    </dependency>
    <dependency>
        <groupId>io.grpc</groupId>
        <artifactId>grpc-stub</artifactId>
        <version>1.60.1</version>
    </dependency>
    <dependency>
        <groupId>com.google.protobuf</groupId>
        <artifactId>protobuf-java</artifactId>
        <version>3.25.1</version>
    </dependency>

    <!-- For Java 9+ -->
    <dependency>
        <groupId>javax.annotation</groupId>
        <artifactId>javax.annotation-api</artifactId>
        <version>1.3.2</version>
    </dependency>
</dependencies>

<build>
    <plugins>
        <plugin>
            <groupId>org.xolstice.maven.plugins</groupId>
            <artifactId>protobuf-maven-plugin</artifactId>
            <version>0.6.1</version>
            <configuration>
                <protocArtifact>
                    com.google.protobuf:protoc:3.25.1:exe:${os.detected.classifier}
                </protocArtifact>
                <pluginId>grpc-java</pluginId>
                <pluginArtifact>
                    io.grpc:protoc-gen-grpc-java:1.60.1:exe:${os.detected.classifier}
                </pluginArtifact>
            </configuration>
            <executions>
                <execution>
                    <goals>
                        <goal>compile</goal>
                        <goal>compile-custom</goal>
                    </goals>
                </execution>
            </executions>
        </plugin>
    </plugins>
</build>
```

**Gradle (build.gradle):**
```groovy
plugins {
    id 'java'
    id 'com.google.protobuf' version '0.9.4'
}

dependencies {
    implementation 'io.grpc:grpc-netty:1.60.1'
    implementation 'io.grpc:grpc-protobuf:1.60.1'
    implementation 'io.grpc:grpc-stub:1.60.1'
    implementation 'com.google.protobuf:protobuf-java:3.25.1'
    compileOnly 'javax.annotation:javax.annotation-api:1.3.2'
}

protobuf {
    protoc {
        artifact = 'com.google.protobuf:protoc:3.25.1'
    }
    plugins {
        grpc {
            artifact = 'io.grpc:protoc-gen-grpc-java:1.60.1'
        }
    }
    generateProtoTasks {
        all()*.plugins {
            grpc {}
        }
    }
}
```

### 2. Generate gRPC Stubs

```bash
# Maven
mvn clean compile

# Gradle
./gradlew generateProto
```

## Usage Examples

### Simple Producer/Consumer

**KafkaSidecarClient.java:**
```java
import com.kafka.sidecar.grpc.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.util.Iterator;
import java.util.concurrent.TimeUnit;

public class KafkaSidecarClient {

    private final ManagedChannel channel;
    private final KafkaSidecarGrpc.KafkaSidecarBlockingStub blockingStub;

    public KafkaSidecarClient(String host, int port) {
        // Create gRPC channel (localhost only in sidecar mode)
        this.channel = ManagedChannelBuilder
                .forAddress(host, port)
                .usePlaintext()
                .build();

        this.blockingStub = KafkaSidecarGrpc.newBlockingStub(channel);
    }

    public void produce(String topic, String value) {
        produce(topic, value, null, null);
    }

    public void produce(String topic, String value, String key,
                       java.util.Map<String, String> headers) {
        ProducerMessage.Builder messageBuilder = ProducerMessage.newBuilder()
                .setValue(value);

        if (key != null) {
            messageBuilder.setKey(key);
        }

        if (headers != null) {
            messageBuilder.putAllHeaders(headers);
        }

        ProduceRequest request = ProduceRequest.newBuilder()
                .setTopic(topic)
                .addMessages(messageBuilder.build())
                .build();

        try {
            ProduceResponse response = blockingStub.produce(request);
            System.out.printf("Produced: %d success, %d failed%n",
                    response.getSuccess(), response.getFailed());
        } catch (StatusRuntimeException e) {
            System.err.println("Produce failed: " + e.getStatus());
        }
    }

    public void consume(String[] topics, String groupId) {
        ConsumeRequest request = ConsumeRequest.newBuilder()
                .addAllTopics(java.util.Arrays.asList(topics))
                .setGroupId(groupId)
                .setTimeout(5000)
                .setMaxMessages(100)
                .build();

        try {
            Iterator<KafkaMessage> messages = blockingStub.consume(request);
            while (messages.hasNext()) {
                KafkaMessage message = messages.next();
                System.out.printf("Consumed: topic=%s, partition=%d, offset=%d, " +
                        "key=%s, value=%s%n",
                        message.getTopic(), message.getPartition(), message.getOffset(),
                        message.getKey(), message.getValue());
            }
        } catch (StatusRuntimeException e) {
            System.err.println("Consume failed: " + e.getStatus());
        }
    }

    public void commit(String groupId, String[] topics) {
        CommitRequest request = CommitRequest.newBuilder()
                .setGroupId(groupId)
                .addAllTopics(java.util.Arrays.asList(topics))
                .build();

        try {
            CommitResponse response = blockingStub.commit(request);
            System.out.println("Commit status: " + response.getStatus());
        } catch (StatusRuntimeException e) {
            System.err.println("Commit failed: " + e.getStatus());
        }
    }

    public void shutdown() throws InterruptedException {
        channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }

    public static void main(String[] args) throws Exception {
        KafkaSidecarClient client = new KafkaSidecarClient("127.0.0.1", 7000);

        try {
            // Produce (simple - no keys or headers needed)
            System.out.println("Producing messages...");
            client.produce("orders", "{\"orderId\":\"001\",\"amount\":99.99}");

            // Consume
            System.out.println("\nConsuming messages...");
            client.consume(new String[]{"orders"}, "java-consumer-group");

            // Commit
            System.out.println("\nCommitting offsets...");
            client.commit("java-consumer-group", new String[]{"orders"});

        } finally {
            client.shutdown();
        }
    }
}
```

### Health Check

```java
public HealthResponse checkHealth() {
    HealthRequest request = HealthRequest.newBuilder()
            .setTimestamp(System.currentTimeMillis())
            .build();

    try {
        HealthResponse response = blockingStub.health(request);
        System.out.printf("Health: %s, uptime: %dms%n",
                response.getStatus(), response.getUptime());
        return response;
    } catch (StatusRuntimeException e) {
        System.err.println("Health check failed: " + e.getStatus());
        return null;
    }
}
```

### Admin Operations

```java
public void adminExamples() {
    // List topics
    ListTopicsRequest topicsRequest = ListTopicsRequest.newBuilder()
            .setIncludeInternal(false)
            .build();

    ListTopicsResponse topicsResponse = blockingStub.listTopics(topicsRequest);
    System.out.println("Topics: " + topicsResponse.getTopicsList());

    // Describe topic
    DescribeTopicRequest describeRequest = DescribeTopicRequest.newBuilder()
            .setName("orders")
            .build();

    DescribeTopicResponse describeResponse = blockingStub.describeTopic(describeRequest);
    System.out.printf("Topic 'orders': %d partitions, replication factor: %d%n",
            describeResponse.getPartitions(), describeResponse.getReplicationFactor());

    // List consumer groups
    ListConsumerGroupsRequest groupsRequest = ListConsumerGroupsRequest.newBuilder().build();
    ListConsumerGroupsResponse groupsResponse = blockingStub.listConsumerGroups(groupsRequest);
    System.out.println("Consumer groups: " + groupsResponse.getGroupsCount());

    // Describe consumer group
    DescribeConsumerGroupRequest groupRequest = DescribeConsumerGroupRequest.newBuilder()
            .setGroupId("java-consumer-group")
            .build();

    DescribeConsumerGroupResponse groupResponse = blockingStub.describeConsumerGroup(groupRequest);
    System.out.printf("Group state: %s, members: %d%n",
            groupResponse.getState(), groupResponse.getMembersCount());
}
```

### Async/Non-Blocking Client

```java
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class AsyncKafkaClient {
    private final KafkaSidecarGrpc.KafkaSidecarStub asyncStub;

    public AsyncKafkaClient(ManagedChannel channel) {
        this.asyncStub = KafkaSidecarGrpc.newStub(channel);
    }

    public void produceAsync(String topic, String value) throws InterruptedException {
        ProduceRequest request = ProduceRequest.newBuilder()
                .setTopic(topic)
                .addMessages(ProducerMessage.newBuilder().setValue(value).build())
                .build();

        final CountDownLatch latch = new CountDownLatch(1);

        asyncStub.produce(request, new StreamObserver<ProduceResponse>() {
            @Override
            public void onNext(ProduceResponse response) {
                System.out.printf("Async produced: %d success%n", response.getSuccess());
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Produce error: " + t.getMessage());
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                latch.countDown();
            }
        });

        latch.await(5, TimeUnit.SECONDS);
    }

    public void consumeAsync(String[] topics, String groupId) throws InterruptedException {
        ConsumeRequest request = ConsumeRequest.newBuilder()
                .addAllTopics(java.util.Arrays.asList(topics))
                .setGroupId(groupId)
                .setTimeout(5000)
                .setMaxMessages(100)
                .build();

        final CountDownLatch latch = new CountDownLatch(1);

        asyncStub.consume(request, new StreamObserver<KafkaMessage>() {
            @Override
            public void onNext(KafkaMessage message) {
                System.out.println("Async consumed: " + message.getValue());
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Consume error: " + t.getMessage());
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("Stream completed");
                latch.countDown();
            }
        });

        latch.await(10, TimeUnit.SECONDS);
    }
}
```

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

# Terminal 2: Run Java client
cd examples/clients/java
mvn exec:java -Dexec.mainClass="KafkaSidecarClient"
# or
./gradlew run
```

## Optional Features

### Keys and Headers

The simplest message only needs a value:

```java
// Minimal - just a value
ProducerMessage.newBuilder()
    .setValue("my message")
    .build()
```

Add a key for partition routing:

```java
// With key (for consistent partitioning)
ProducerMessage.newBuilder()
    .setKey("user-123")
    .setValue("{\"userId\":\"123\",\"action\":\"purchase\"}")
    .build()
```

Add headers for metadata/tracing:

```java
// With headers (for tracing, metadata, etc.)
Map<String, String> headers = new HashMap<>();
headers.put("trace-id", "abc-123");
headers.put("source", "payment-service");
headers.put("version", "2.0");

ProducerMessage.newBuilder()
    .setValue("my message")
    .putAllHeaders(headers)
    .build()
```

All together:

```java
// Key + headers (full example)
Map<String, String> headers = new HashMap<>();
headers.put("trace-id", "xyz-789");
headers.put("source", "java-client");

ProducerMessage.newBuilder()
    .setKey("order-001")
    .setValue("{\"orderId\":\"001\",\"amount\":99.99}")
    .putAllHeaders(headers)
    .build()
```

**When to use:**
- **No key**: For unordered events (logs, metrics)
- **With key**: For partition routing and ordering (user events, order updates)
- **Headers**: For tracing, metadata, routing hints (optional but useful for observability)

## Best Practices

### Try-With-Resources

```java
public class KafkaClientWrapper implements AutoCloseable {
    private final ManagedChannel channel;
    private final KafkaSidecarGrpc.KafkaSidecarBlockingStub stub;

    public KafkaClientWrapper(String host, int port) {
        this.channel = ManagedChannelBuilder
                .forAddress(host, port)
                .usePlaintext()
                .build();
        this.stub = KafkaSidecarGrpc.newBlockingStub(channel);
    }

    public ProduceResponse produce(ProduceRequest request) {
        return stub.produce(request);
    }

    @Override
    public void close() throws Exception {
        channel.shutdown();
        if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
            channel.shutdownNow();
        }
    }
}

// Usage with try-with-resources
try (KafkaClientWrapper client = new KafkaClientWrapper("127.0.0.1", 7000)) {
    ProduceRequest request = ProduceRequest.newBuilder()
            .setTopic("orders")
            .addMessages(ProducerMessage.newBuilder().setValue("test").build())
            .build();
    client.produce(request);
}
```

### Error Handling

```java
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

public ProduceResponse safeProduce(String topic, String value) {
    ProduceRequest request = ProduceRequest.newBuilder()
            .setTopic(topic)
            .addMessages(ProducerMessage.newBuilder().setValue(value).build())
            .build();

    try {
        ProduceResponse response = blockingStub.produce(request);

        if (response.getFailed() > 0) {
            System.err.println("Some messages failed: " + response.getErrorsList());
        }

        return response;

    } catch (StatusRuntimeException e) {
        Status.Code code = e.getStatus().getCode();

        if (code == Status.Code.UNAVAILABLE) {
            System.err.println("Sidecar not available");
        } else if (code == Status.Code.DEADLINE_EXCEEDED) {
            System.err.println("Request timeout");
        } else if (code == Status.Code.INVALID_ARGUMENT) {
            System.err.println("Invalid request");
        } else {
            System.err.println("gRPC error: " + e.getStatus());
        }

        throw e;
    }
}
```

### Batch Producer

```java
import java.util.ArrayList;
import java.util.List;

public class BatchProducer implements AutoCloseable {
    private final KafkaSidecarGrpc.KafkaSidecarBlockingStub stub;
    private final String topic;
    private final int batchSize;
    private final List<ProducerMessage> buffer;

    public BatchProducer(KafkaSidecarGrpc.KafkaSidecarBlockingStub stub,
                         String topic, int batchSize) {
        this.stub = stub;
        this.topic = topic;
        this.batchSize = batchSize;
        this.buffer = new ArrayList<>();
    }

    public synchronized void send(String value) {
        send(value, null, null);
    }

    public synchronized void send(String value, String key,
                                 java.util.Map<String, String> headers) {
        ProducerMessage.Builder builder = ProducerMessage.newBuilder()
                .setValue(value);

        if (key != null) {
            builder.setKey(key);
        }
        if (headers != null) {
            builder.putAllHeaders(headers);
        }

        buffer.add(builder.build());

        if (buffer.size() >= batchSize) {
            flush();
        }
    }

    public synchronized void flush() {
        if (buffer.isEmpty()) {
            return;
        }

        ProduceRequest request = ProduceRequest.newBuilder()
                .setTopic(topic)
                .addAllMessages(buffer)
                .build();

        try {
            ProduceResponse response = stub.produce(request);
            System.out.printf("Flushed %d messages%n", response.getSuccess());
        } catch (StatusRuntimeException e) {
            System.err.println("Flush failed: " + e.getStatus());
        }

        buffer.clear();
    }

    @Override
    public void close() {
        flush();
    }
}

// Usage
try (BatchProducer producer = new BatchProducer(stub, "orders", 50)) {
    for (int i = 0; i < 150; i++) {
        producer.send(String.format("{\"orderId\":\"%d\",\"amount\":99.99}", i));
    }
}
```

### Configuration from Environment

```java
public static KafkaSidecarClient createFromEnvironment() {
    String host = System.getenv().getOrDefault("KAFKA_SIDECAR_HOST", "127.0.0.1");
    int port = Integer.parseInt(System.getenv().getOrDefault("KAFKA_SIDECAR_PORT", "7000"));

    return new KafkaSidecarClient(host, port);
}
```

### Channel Options

```java
import io.grpc.netty.NettyChannelBuilder;
import java.util.concurrent.TimeUnit;

public KafkaSidecarClient(String host, int port) {
    this.channel = NettyChannelBuilder
            .forAddress(host, port)
            .usePlaintext()
            .keepAliveTime(30, TimeUnit.SECONDS)
            .keepAliveTimeout(10, TimeUnit.SECONDS)
            .keepAliveWithoutCalls(true)
            .build();

    this.blockingStub = KafkaSidecarGrpc.newBlockingStub(channel);
}
```

## Testing

### JUnit Test

```java
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

class KafkaSidecarClientTest {
    private KafkaSidecarClient client;

    @BeforeEach
    void setUp() {
        client = new KafkaSidecarClient("127.0.0.1", 7000);
    }

    @AfterEach
    void tearDown() throws Exception {
        client.shutdown();
    }

    @Test
    void testProduce() {
        assertDoesNotThrow(() -> {
            client.produce("test", "test-message");
        });
    }

    @Test
    void testHealthCheck() {
        HealthResponse response = client.checkHealth();
        assertNotNull(response);
        assertEquals("healthy", response.getStatus());
    }
}
```

## Project Structure

```
examples/clients/java/
├── pom.xml (or build.gradle)
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── KafkaSidecarClient.java
│   │   └── proto/
│   │       └── kafka_sidecar.proto (symlink or copy)
│   └── test/
│       └── java/
│           └── KafkaSidecarClientTest.java
└── README.md
```

## Troubleshooting

### Connection Issues

```java
import java.net.Socket;

public static boolean testConnection(String host, int port) {
    try (Socket socket = new Socket()) {
        socket.connect(new java.net.InetSocketAddress(host, port), 2000);
        return true;
    } catch (Exception e) {
        System.err.println("Cannot connect to " + host + ":" + port);
        return false;
    }
}

// Test before creating client
if (!testConnection("127.0.0.1", 7000)) {
    throw new RuntimeException("Sidecar not reachable");
}
```

### Debug Logging

Add to `logging.properties`:
```properties
io.grpc.level=FINE
io.grpc.netty.level=FINE
```

Or programmatically:
```java
import java.util.logging.Logger;
import java.util.logging.Level;

Logger.getLogger("io.grpc").setLevel(Level.FINE);
```

## Next Steps

- See [deployment example](../../../deployment/kubernetes/sidecar-only/deployment.yaml)
- Read [gRPC service definition](../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto)
- Check [troubleshooting guide](../../../README.md#troubleshooting)
