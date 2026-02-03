# Examples

This directory contains example applications demonstrating how to use the Kafka Sidecar with **custom binary TCP protocol** (port 7000).

## Available Examples

### 1. Kotlin Standalone Example (Recommended)

**Location**: `kotlin-standalone/`

A **pure Kotlin application** demonstrating direct usage of the `KafkaSidecarClient` TCP library:

- Direct TCP client usage (NO REST, NO HTTP)
- Type-safe Kotlin API with coroutines
- Health checks
- Producing messages
- Batch consumption
- Streaming consumption with Flow
- Offset management
- Minimal dependencies

**Quick Start:**

```bash
# Build and run
./gradlew :examples:kotlin-standalone:run
```

**See**: [Kotlin Standalone Example README](kotlin-standalone/README.md)

### 2. Complete Spring Boot Example

**Location**: `complete-spring-boot-example/`

A production-ready Spring Boot application that demonstrates:

- REST API endpoints for producing and consuming messages
- Proper error handling and logging
- Configuration management with Spring Boot
- Health checks and monitoring
- Message serialization with Jackson
- Partition keys for ordering guarantees
- Custom headers for metadata tracking
- Offset management best practices

**Quick Start:**

```bash
# Build and run
./gradlew :examples:spring-boot-example:bootRun

# Test the API
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"id":"order-001","customerId":"customer-123","amount":99.99,"items":[]}'

curl http://localhost:8080/api/orders?limit=10
```

**See**: [Complete Spring Boot Example README](complete-spring-boot-example/README.md)

## Prerequisites

All examples require:

1. **Java 17+** installed (`java -version`)
2. **kubectl** configured to access your Kubernetes cluster
3. **Kafka broker** running in Kubernetes (ask your platform team for the address)

## Quick Start

**Deploy Sidecar to Kubernetes:**

```bash
# From project root
make k8s-deploy

# Check deployment status
kubectl get pods -n confluent-operator -l app=kafka-sidecar
```

**Port-forward to access sidecar locally:**

```bash
# Forward sidecar ports to localhost
kubectl port-forward svc/kafka-sidecar-test 7000:7000 9090:9090 -n confluent-operator
```

This gives you:
- Kafka Sidecar on `localhost:7000` (TCP binary protocol)
- Metrics endpoint on `localhost:9090` (HTTP)

**Now run any example** - they'll connect to the sidecar via port-forward on `localhost:7000`.

## Creating Test Topics

Topics must be created in your Kafka cluster before use. Ask your platform team to create topics, or if you have admin access:

```bash
# Find a Kafka pod
KAFKA_POD=$(kubectl get pods -n confluent-operator -l app=kafka -o jsonpath='{.items[0].metadata.name}')

# Create a topic
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-topics \
  --create --topic orders \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 3
```

See [TOPICS.md](TOPICS.md) for the complete topic management workflow.

## Common Patterns

All examples demonstrate these common patterns:

1. **Client Configuration**
   ```kotlin
   KafkaSidecarClient(
       host = "localhost",
       port = 7000,
       maxConnections = 10
   )
   ```

2. **Producing Messages**
   ```kotlin
   val message = ProducerMessage(
       key = "partition-key",
       value = """{"data":"value"}""",
       headers = mapOf("source" to "app-name")
   )
   val result = client.produce("topic", listOf(message))
   ```

3. **Consuming Messages**
   ```kotlin
   val response = client.consume(
       topics = listOf("topic"),
       groupId = "consumer-group",
       timeout = 5000,
       maxMessages = 100
   )
   ```

4. **Committing Offsets**
   ```kotlin
   if (response.count > 0) {
       client.commit(groupId, listOf("topic"))
   }
   ```

5. **Health Checks**
   ```kotlin
   val health = client.health()
   println("Status: ${health.status}, Uptime: ${health.uptime}ms")
   ```

## Next Steps

1. Review the [Complete Spring Boot Example](complete-spring-boot-example/README.md)
2. Read the [Main README](../README.md) for architecture overview
3. Check [CLAUDE.md](../CLAUDE.md) for protocol specification
4. Explore the [client library source](../kafka-client-library/) for advanced usage

## Need Help?

- Check the example READMEs for detailed documentation
- Review the main project README.md
- Look at the CLAUDE.md for implementation details
