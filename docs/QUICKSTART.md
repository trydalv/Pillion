# Quick Start Guide - Get Started in 10 Minutes

This guide will get you from zero to sending your first Kafka message through the sidecar in about 10 minutes.

## Prerequisites

Before you start, make sure you have:
- Java 17+ installed (`java -version`)
- Docker Desktop running (`docker ps`)
- **Access to a Kafka broker** (see [Kafka Setup](#kafka-setup) below if you don't have one)
- Basic Kotlin/Spring Boot knowledge
- A code editor (IntelliJ IDEA recommended)

## What You'll Build

By the end of this guide, you'll have:
1. The Kafka sidecar running and connected to your Kafka broker
2. A simple Spring Boot app that uses the sidecar client
3. Successfully sent and received messages through the sidecar

## Kafka Setup

**Important:** This sidecar requires an existing Kafka broker. It does NOT create or manage Kafka infrastructure.

### Option 1: Use Your Organization's Kafka Cluster

If your organization already has a Kafka cluster:

```yaml
# You'll need:
KAFKA_BOOTSTRAP_SERVERS: kafka-broker.yourcompany.com:9092
```

Ask your platform team for the broker address.

### Option 2: Run Kafka Locally (For Testing Only)

If you need a local Kafka broker for testing:

```bash
# Quick Kafka setup using Confluent Docker image
docker run -d \
  --name kafka-broker \
  -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
  confluentinc/confluent-local:latest

# Verify Kafka is running
docker logs kafka-broker | grep "started"
```

Note: This is for local development only. In production, your platform team manages Kafka.

## Step 1: Configure Sidecar to Connect to Kafka

Create a `.env` file in the project root:

```bash
# Point to your Kafka broker
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Or for remote Kafka:
# KAFKA_BOOTSTRAP_SERVERS=kafka-broker.yourcompany.com:9092
```

## Step 2: Start the Kafka Sidecar

```bash
# Start the sidecar
docker-compose up -d

# Check sidecar is running
docker-compose ps

# Check sidecar logs
docker-compose logs -f kafka-sidecar
```

You should see:
```
Started KafkaSidecarApplication
TCP server listening on port 7000
Metrics server started on port 9090
```

## Step 3: Verify Sidecar Connectivity

```bash
# Check sidecar health
curl http://localhost:9090/health

# Should return:
# {"status":"UP","uptime":12345}

# Verify connection to Kafka works
# (Check sidecar logs - should show successful connection to broker)
docker-compose logs kafka-sidecar | grep -i "kafka"
```

## Step 4: Run the Example App

We have a ready-to-run example that demonstrates the client library:

```bash
# Run the Spring Boot example
./gradlew :examples:spring-boot-example:bootRun
```

Wait for the app to start (you'll see "Started Application in X seconds").

## Step 5: Send Your First Message

Open a new terminal and send a message:

```bash
# Send a message through the sidecar
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"order-001","amount":99.99,"customer":"Alice"}'
```

You should see:
```json
{
  "success": 1,
  "failed": 0,
  "message": "Message sent successfully"
}
```

## Step 6: Verify the Message

Check the application logs to see your message was consumed:

```bash
# In the terminal running the Spring Boot app, you should see:
# Received message: {"orderId":"order-001","amount":99.99,"customer":"Alice"}
```

**Congratulations!** You just sent and received your first Kafka message through the sidecar!

## What Just Happened?

Let's break down what happened:

1. **You sent HTTP POST** → Your Spring Boot app (port 8080)
2. **App used sidecar client** → Connected to sidecar via TCP on port 7000
3. **Sidecar sent to Kafka** → Binary protocol (ProtoBuf) to your Kafka broker
4. **Kafka stored message** → In the `orders` topic
5. **Sidecar consumed message** → Same sidecar polling Kafka
6. **App received message** → Via the consumeFlow() API

```
You (curl) → [Spring Boot App] → [Kafka Sidecar] → [Your Kafka Broker]
                   ↓ TCP 7000           ↓ Kafka Protocol
                HTTP REST              (ProtoBuf)
```

The key point: **The sidecar sits between your app and Kafka, handling all Kafka complexity.**

## Next Steps

### Explore the Code

Open `examples/spring-boot-example/src/main/kotlin/` and check out:

**1. KafkaConfig.kt** - How the client is configured:
```kotlin
@Bean
fun kafkaSidecarClient(): KafkaSidecarClient {
    return KafkaSidecarClient(
        host = "localhost",  // Sidecar running in Docker
        port = 7000
    )
}
```

**2. OrderService.kt** - How to produce messages:
```kotlin
suspend fun sendOrder(order: Order) {
    client.produce("orders", listOf(
        ProducerMessage(
            key = order.orderId,
            value = objectMapper.writeValueAsString(order)
        )
    ))
}
```

**3. OrderConsumer.kt** - How to consume messages:
```kotlin
@PostConstruct
fun startConsuming() {
    lifecycleScope.launch {
        client.consumeFlow(listOf("orders"), "order-consumer-group")
            .collect { message ->
                logger.info { "Received: ${message.value}" }
                client.commit("order-consumer-group", listOf("orders"))
            }
    }
}
```

### Try Different Operations

**Check sidecar metrics:**
```bash
# See how many messages were sent/received
curl http://localhost:9090/actuator/prometheus | grep kafka_producer
curl http://localhost:9090/actuator/prometheus | grep kafka_consumer
```

**Modify the Example:**

**1. Change the topic name:**
```kotlin
// In OrderService.kt, change "orders" to "my-orders"
client.produce("my-orders", ...)

// Don't forget to update the consumer too!
```

**2. Add message headers:**
```kotlin
ProducerMessage(
    key = order.orderId,
    value = json,
    headers = mapOf(
        "source" to "my-app",
        "version" to "1.0",
        "timestamp" to System.currentTimeMillis().toString()
    )
)
```

## Understanding Consumer Groups

**What's a consumer group?**
- A unique identifier for your application's consumers
- Each consumer group gets its own copy of messages
- Messages are divided among consumers in the same group

**Example:**
```kotlin
// Consumer group 1 - Order processing
client.consumeFlow(listOf("orders"), "order-processor")

// Consumer group 2 - Analytics (independent!)
client.consumeFlow(listOf("orders"), "analytics-service")

// Both receive ALL messages from the orders topic
```

**Best practice:**
- Use one consumer group per application/microservice
- Use descriptive names: `{service-name}-consumer` (e.g., `order-service-consumer`)

## Cleanup

When you're done experimenting:

```bash
# Stop the Spring Boot app (Ctrl+C in its terminal)

# Stop sidecar
docker-compose down

# If you started a local Kafka broker for testing:
docker stop kafka-broker
docker rm kafka-broker
```

## Common Issues

### Sidecar Can't Connect to Kafka

**Error:** `Connection to node -1 could not be established`

**Fix:** Verify KAFKA_BOOTSTRAP_SERVERS is correct:
```bash
# Check your .env file
cat .env

# Test connectivity to Kafka directly
docker run --rm confluentinc/cp-kafka:7.5.0 \
  kafka-broker-api-versions --bootstrap-server YOUR_BROKER:9092
```

### Connection Refused to Sidecar

**Error:** `Connection refused: localhost/127.0.0.1:7000`

**Fix:**
```bash
# Check sidecar is running
docker-compose ps kafka-sidecar

# Check sidecar logs
docker-compose logs kafka-sidecar

# Restart sidecar if needed
docker-compose restart kafka-sidecar
```

### Topic Doesn't Exist

**Error:** `Unknown topic or partition`

**Fix:**
- Topics must exist before you can produce/consume
- Ask your platform team to create the topic
- See [TOPICS.md](TOPICS.md) for topic request workflow
- For local testing only, you can create manually (see below)

**Create topic for local testing:**
```bash
docker exec kafka-broker kafka-topics \
  --create \
  --topic orders \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

Note: Topic creation is handled by platform teams in production.

## Configuration Reference

### Sidecar Configuration

Edit `docker-compose.yml` or set environment variables:

```yaml
environ
ment:
  # Required: Your Kafka broker address
  KAFKA_BOOTSTRAP_SERVERS: localhost:9092

  # Sidecar ports (usually don't change)
  TCP_PORT: 7000
  METRICS_PORT: 9090

  # Producer settings
  KAFKA_PRODUCER_COMPRESSION_TYPE: LZ4
  KAFKA_PRODUCER_ACKS: all
  KAFKA_PRODUCER_ENABLE_IDEMPOTENCE: 'true'

  # Consumer settings
  KAFKA_CONSUMER_ENABLE_AUTO_COMMIT: 'false'
  KAFKA_CONSUMER_ISOLATION_LEVEL: READ_COMMITTED
  KAFKA_CONSUMER_AUTO_OFFSET_RESET: earliest
```

### Client Configuration

In your application (`application.yml`):

```yaml
kafka:
  sidecar:
    host: localhost  # Where sidecar is running
    port: 7000       # Sidecar TCP port
```

## Next: Deep Dive

Ready for more? Check out:

- **[TOPICS.md](TOPICS.md)** - How to work with Kafka topics
- **[TROUBLESHOOTING.md](TROUBLESHOOTING.md)** - Common errors and fixes
- **[MONITORING.md](MONITORING.md)** - Production monitoring guide
- **[Complete Spring Boot Example](../examples/spring-boot-example/)** - Full application code
- **[DEPLOYMENT.md](DEPLOYMENT.md)** - Deploy to Kubernetes

## Questions?

**Q: Do I need to understand ProtoBuf?**
A: No! The client library handles all serialization. You just work with Kotlin data classes.

**Q: Can I use this in production?**
A: Yes! Deploy it as a sidecar in Kubernetes. See [DEPLOYMENT.md](DEPLOYMENT.md).

**Q: How do I create Kafka topics?**
A: You don't! Topics are managed by your platform team. See [TOPICS.md](TOPICS.md) for the workflow.

**Q: What if I don't have a Kafka broker?**
A: For local testing, use the Kafka setup in Option 2 above. For production, your organization should provide a Kafka cluster.

**Q: Can the sidecar manage Kafka infrastructure?**
A: No. The sidecar only handles message production/consumption. Kafka cluster management is done by platform teams using dedicated tools (Terraform, Ansible, Kafka CLI, etc.).
