# Complete Spring Boot Example - Kafka Sidecar

This is a comprehensive example demonstrating how to build a production-ready Spring Boot application using the Kafka Sidecar with custom binary TCP protocol.

## What This Example Demonstrates

- ✅ Spring Boot integration with Kafka Sidecar
- ✅ REST API endpoints for producing and consuming messages
- ✅ Proper error handling and logging
- ✅ Configuration management
- ✅ Health checks
- ✅ Message serialization/deserialization with Jackson
- ✅ Partition keys for ordering guarantees
- ✅ Custom headers for metadata
- ✅ Offset management

## Architecture

```
┌─────────────────────┐
│   HTTP Clients      │
│  (curl, browser,    │
│   Postman, etc.)    │
└──────────┬──────────┘
           │ HTTP REST
           ▼
┌─────────────────────┐
│  Spring Boot App    │
│  (Port 8080)        │
│  - REST Controllers │
│  - Service Layer    │
│  - Kafka Client     │
└──────────┬──────────┘
           │ TCP Binary Protocol
           │ (Port 7000)
           ▼
┌─────────────────────┐
│  Kafka Sidecar      │
│  (Native TCP)       │
└──────────┬──────────┘
           │ Kafka Protocol
           ▼
┌─────────────────────┐
│   Kafka Cluster     │
│  (Brokers)          │
└─────────────────────┘
```

## Prerequisites

1. **Java 21** installed
2. **Kafka Sidecar** running on port 7000
3. **Kafka Cluster** accessible (configured in sidecar)
4. **Kafka Topic** created: `orders`

## Quick Start

### 1. Build the Application

```bash
cd /path/to/kafka-sidecar-kotlin-native-tcp
./gradlew :examples:complete-spring-boot-example:build
```

### 2. Run the Application

```bash
./gradlew :examples:complete-spring-boot-example:bootRun
```

Or run the JAR:

```bash
java -jar examples/complete-spring-boot-example/build/libs/kafka-demo-app.jar
```

### 3. Test the API

**Create an Order (Produce to Kafka):**

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "id": "order-001",
    "customerId": "customer-123",
    "amount": 99.99,
    "items": [
      {
        "productId": "prod-001",
        "quantity": 2,
        "price": 49.99
      }
    ]
  }'
```

**Get Recent Orders (Consume from Kafka):**

```bash
curl http://localhost:8080/api/orders?limit=10
```

**Get Orders by Customer:**

```bash
curl http://localhost:8080/api/orders/customer/customer-123
```

**Health Check:**

```bash
curl http://localhost:8080/api/orders/health
```

## Configuration

Edit `application.yml` or use environment variables:

```yaml
kafka:
  sidecar:
    host: localhost          # Sidecar host
    port: 7000               # Sidecar TCP port
    max-connections: 10      # Connection pool size
```

Environment variables:

```bash
export KAFKA_SIDECAR_HOST=localhost
export KAFKA_SIDECAR_PORT=7000
export KAFKA_SIDECAR_MAX_CONNECTIONS=20
```

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/orders` | Create a new order (produces to Kafka) |
| GET | `/api/orders` | Get recent orders (consumes from Kafka) |
| GET | `/api/orders/customer/{id}` | Get orders for specific customer |
| GET | `/api/orders/health` | Check sidecar health |

## Code Structure

```
src/main/kotlin/com/example/kafkademo/
├── KafkaDemoApplication.kt     # Main application & configuration
├── controller/
│   └── OrderController.kt      # REST API endpoints
├── service/
│   └── OrderService.kt         # Business logic & Kafka operations
└── model/
    └── Models.kt               # Data classes (Order, OrderItem, etc.)
```

## Key Features

### 1. Connection Pooling

The client uses a connection pool for efficient resource management:

```kotlin
KafkaSidecarClient(
    host = "localhost",
    port = 7000,
    maxConnections = 10  // Pool size
)
```

### 2. Partition Keys

Uses customer ID as partition key for ordering guarantees:

```kotlin
ProducerMessage(
    key = order.customerId,  // Messages for same customer go to same partition
    value = orderJson
)
```

### 3. Headers

Adds metadata as headers:

```kotlin
headers = mapOf(
    "order-id" to order.id,
    "customer-id" to order.customerId,
    "source" to "order-service"
)
```

### 4. Error Handling

Proper error handling at all layers:

```kotlin
try {
    val result = kafkaClient.produce(topic, messages)
    if (result.success > 0) {
        // Success
    } else {
        // Handle failure
    }
} catch (e: Exception) {
    logger.error(e) { "Error" }
    // Return error response
}
```

### 5. Offset Management

Commits offsets after successful processing:

```kotlin
if (response.count > 0) {
    kafkaClient.commit(groupId, topics)
}
```

## Deployment

### Docker

Create `Dockerfile`:

```dockerfile
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY build/libs/kafka-demo-app.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
```

Build and run:

```bash
docker build -t kafka-demo-app .
docker run -p 8080:8080 \
  -e KAFKA_SIDECAR_HOST=sidecar \
  -e KAFKA_SIDECAR_PORT=7000 \
  kafka-demo-app
```

### Kubernetes

Deploy alongside Kafka Sidecar:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-demo-app
spec:
  replicas: 3
  template:
    spec:
      containers:
      # Your application
      - name: app
        image: kafka-demo-app:latest
        ports:
        - containerPort: 8080
        env:
        - name: KAFKA_SIDECAR_HOST
          value: "localhost"
        - name: KAFKA_SIDECAR_PORT
          value: "7000"

      # Kafka Sidecar
      - name: kafka-sidecar
        image: kafka-sidecar-kotlin-native-tcp:latest
        ports:
        - containerPort: 7000
        - containerPort: 9091
```

## Testing

### Load Testing with curl

```bash
# Produce 100 orders
for i in {1..100}; do
  curl -X POST http://localhost:8080/api/orders \
    -H "Content-Type: application/json" \
    -d "{\"id\":\"order-$i\",\"customerId\":\"customer-$((i % 10))\",\"amount\":$((RANDOM % 1000)).99,\"items\":[]}" \
    &
done
wait
```

### Verify Messages

```bash
# Consume and check
curl http://localhost:8080/api/orders?limit=100 | jq '.[] | {id, customerId, amount}'
```

## Troubleshooting

### Connection Refused

Check if sidecar is running:

```bash
curl http://localhost:8080/api/orders/health
```

If DOWN, ensure sidecar is running on port 7000:

```bash
lsof -i:7000
```

### No Messages Consumed

1. Check if topic exists
2. Verify messages were produced successfully
3. Check consumer group offset

### High Latency

Increase connection pool size:

```yaml
kafka:
  sidecar:
    max-connections: 20  # Increase from 10
```

## Best Practices

1. **Use Connection Pooling**: Configure appropriate pool size for your load
2. **Handle Errors Gracefully**: Don't let Kafka errors crash your app
3. **Commit Offsets**: Always commit after successful processing
4. **Use Partition Keys**: For ordering guarantees within partition
5. **Add Headers**: Include metadata for tracing and debugging
6. **Health Checks**: Monitor sidecar connectivity
7. **Logging**: Log all Kafka operations for debugging

## Next Steps

- Add retry logic with exponential backoff
- Implement dead letter queue for failed messages
- Add metrics and monitoring (Prometheus)
- Implement streaming consumer for real-time processing
- Add authentication/authorization
- Implement batching for high throughput scenarios

## Learn More

- [Kafka Sidecar Documentation](../../README.md)
- [Protocol Specification](../../CLAUDE.md)
- [Client Library API](../../kafka-client-library/README.md)
