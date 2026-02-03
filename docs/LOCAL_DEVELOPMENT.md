# Local Development Guide

This guide shows you how to develop and test applications using the Kafka Sidecar on your local machine.

## Setup (One-Time)

### 1. Install Prerequisites

```bash
# Check Java version (need 17+)
java -version

# Check Docker
docker --version
docker-compose --version
```

If missing, see [QUICKSTART.md](../docs/QUICKSTART.md#prerequisites-setup).

### 2. Clone and Build

```bash
# Clone the repo (if you haven't already)
cd kafka-sidecar-kotlin-native-tcp

# Build all modules
./gradlew build
```

## Daily Development Workflow

### Start Kafka + Sidecar

```bash
# Start everything in background
make docker-up

# Or use docker-compose directly
docker-compose up -d

# Verify services are running
docker-compose ps
```

You should see:
- `kafka-sidecar-zookeeper` - Zookeeper (required by Kafka)
- `kafka-sidecar-kafka` - Kafka broker
- `kafka-sidecar-server` - The sidecar

### Run Your Application

```bash
# Option 1: Run Spring Boot example
./gradlew :examples:spring-boot-example:bootRun

# Option 2: Run Kotlin standalone example
./gradlew :examples:kotlin-standalone:run

# Option 3: Run your own application
cd my-app
./gradlew bootRun
```

### Test Your Application

**Send a message:**
```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"test-001","amount":99.99}'
```

**Check if message was produced:**
```bash
# View sidecar metrics
curl http://localhost:9090/actuator/prometheus | grep kafka_producer_messages_sent

# Or check Kafka directly
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning \
  --max-messages 10
```

### Stop Everything

```bash
# Stop containers but keep data
docker-compose down

# Or stop and delete all data
docker-compose down -v

# Using Makefile
make docker-down      # Keep data
make docker-clean     # Delete data
```

## Development Tips

### 1. Hot Reload (Spring Boot)

Spring Boot apps support hot reload with DevTools:

```kotlin
// Add to build.gradle.kts
dependencies {
    developmentOnly("org.springframework.boot:spring-boot-devtools")
}
```

Now code changes auto-reload (no restart needed).

### 2. View Logs

```bash
# All services
docker-compose logs -f

# Just sidecar
docker-compose logs -f kafka-sidecar

# Just Kafka
docker-compose logs -f kafka

# Your application
# (Logs appear in the terminal where you ran ./gradlew bootRun)
```

### 3. Restart Services

```bash
# Restart sidecar only
docker-compose restart kafka-sidecar

# Restart all services
docker-compose restart

# Using Makefile
make restart-sidecar
```

### 4. Check Health

```bash
# Sidecar health
curl http://localhost:9090/health

# Kafka health
docker-compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

### 5. Create Test Topics

```bash
# Create a topic
docker-compose exec kafka kafka-topics \
  --create \
  --topic my-test-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

# List topics
docker-compose exec kafka kafka-topics \
  --list \
  --bootstrap-server localhost:9092

# Or use Makefile
make create-test-topic
make list-topics
```

### 6. View Messages in Kafka

```bash
# Consume messages from beginning
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning

# Consume with keys
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning \
  --property print.key=true \
  --property key.separator=":"
```

### 7. Debug Sidecar

```bash
# Enable debug logging (in docker-compose.yml)
environment:
  LOG_LEVEL: DEBUG

# Restart to apply
docker-compose restart kafka-sidecar

# View debug logs
docker-compose logs -f kafka-sidecar
```

### 8. Port Conflicts

If ports are already in use:

```bash
# Find what's using a port
lsof -i :7000    # Sidecar TCP
lsof -i :9090    # Sidecar metrics
lsof -i :9092    # Kafka

# Kill the process or change ports in docker-compose.yml
```

## Developing the Sidecar Itself

If you're working on the sidecar code (not just using it):

### 1. Build Sidecar Docker Image

```bash
# Build new image
docker-compose build kafka-sidecar

# Or rebuild and restart
docker-compose up -d --build kafka-sidecar
```

### 2. Run Sidecar from Source (for debugging)

```bash
# Stop docker sidecar
docker-compose stop kafka-sidecar

# Run from source with IntelliJ or:
./gradlew :kafka-sidecar-server:run

# Your app can still connect to localhost:7000
```

### 3. Run Sidecar Tests

```bash
# Unit tests
./gradlew :kafka-sidecar-server:test

# Integration tests
./gradlew :kafka-sidecar-server:integrationTest
```

## Creating a New Application

### 1. Add Dependency

**build.gradle.kts:**
```kotlin
dependencies {
    implementation(project(":kafka-client-library"))
}
```

### 2. Configure Client

**application.yml:**
```yaml
kafka:
  sidecar:
    host: localhost  # Local development
    port: 7000
```

### 3. Create Client Bean (Spring Boot)

**KafkaConfig.kt:**
```kotlin
@Configuration
class KafkaConfig {
    @Bean
    fun kafkaSidecarClient(
        @Value("\${kafka.sidecar.host}") host: String,
        @Value("\${kafka.sidecar.port}") port: Int
    ): KafkaSidecarClient {
        return KafkaSidecarClient(host, port)
    }
}
```

### 4. Use Client

**OrderService.kt:**
```kotlin
@Service
class OrderService(
    private val kafkaClient: KafkaSidecarClient
) {
    suspend fun createOrder(order: Order) {
        kafkaClient.produce("orders", listOf(
            ProducerMessage(
                key = order.id,
                value = objectMapper.writeValueAsString(order)
            )
        ))
    }
}
```

## Testing Strategies

### 1. Integration Tests with Docker Compose

Run tests against the docker-compose stack:

```kotlin
@SpringBootTest
@Testcontainers
class OrderServiceIntegrationTest {
    @Test
    fun `should produce and consume order`() = runBlocking {
        // Uses localhost:7000 (docker-compose sidecar)
        val client = KafkaSidecarClient("localhost", 7000)

        // Produce
        val result = client.produce("orders", listOf(
            ProducerMessage(value = """{"id":"test"}""")
        ))
        assertEquals(1, result.success)

        // Consume
        val messages = client.consume(listOf("orders"), "test-group")
        assertTrue(messages.count > 0)
    }
}
```

### 2. Unit Tests with Mock Client

Mock the client for fast unit tests:

```kotlin
@Test
fun `should handle order creation`() = runBlocking {
    val mockClient = mockk<KafkaSidecarClient>()
    coEvery {
        mockClient.produce(any(), any())
    } returns ProduceResponse(success = 1, failed = 0)

    val service = OrderService(mockClient)
    service.createOrder(Order("123"))

    coVerify { mockClient.produce("orders", any()) }
}
```

### 3. End-to-End Tests

Test the full flow in CI/CD:

```bash
# Start services
docker-compose up -d

# Wait for health
while ! curl -s http://localhost:9090/health | grep -q "UP"; do
  echo "Waiting for sidecar..."
  sleep 2
done

# Run tests
./gradlew test

# Cleanup
docker-compose down -v
```

## Common Issues

### Sidecar Won't Start

```bash
# Check logs
docker-compose logs kafka-sidecar

# Common causes:
# 1. Kafka not ready yet - wait 30 seconds
# 2. Port 7000 in use - check with: lsof -i :7000
# 3. Out of memory - check: docker stats
```

### Can't Connect to Sidecar

```bash
# Verify sidecar is listening
docker-compose exec kafka-sidecar netstat -tln | grep 7000

# Test connection
telnet localhost 7000

# Check firewall (macOS)
sudo pfctl -s rules | grep 7000
```

### Messages Not Appearing

```bash
# Check producer metrics
curl http://localhost:9090/metrics | grep kafka_producer_messages_sent

# Check Kafka directly
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning
```

## Next Steps

- **[QUICKSTART.md](../docs/QUICKSTART.md)** - Complete getting started guide
- **[TROUBLESHOOTING.md](../docs/TROUBLESHOOTING.md)** - Detailed troubleshooting
- **[Complete Spring Boot Example](complete-spring-boot-example/)** - Full example app
- **[Kotlin Standalone Example](kotlin-standalone/)** - Minimal example

## Useful Commands Reference

```bash
# Start everything
make docker-up

# Stop everything
make docker-down

# View logs
make docker-logs

# Restart sidecar
make restart-sidecar

# Check metrics
make metrics

# Check health
make health

# Create test topic
make create-test-topic

# List topics
make list-topics

# Send test message
make send-test-message

# Run Spring Boot example
make run-example

# Full help
make help
```
