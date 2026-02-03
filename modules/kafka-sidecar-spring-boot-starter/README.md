# Kafka Sidecar Spring Boot Starter

Spring Boot auto-configuration for the Kafka Sidecar client library.

## What Does This Do?

This starter automatically configures a `KafkaSidecarClient` bean in your Spring Boot application. No manual configuration needed!

**Before (Manual Configuration):**
```kotlin
@Configuration
class KafkaConfig {
    @Bean
    fun kafkaSidecarClient(): KafkaSidecarClient {
        return KafkaSidecarClient(
            host = "localhost",
            port = 7000,
            maxConnections = 10
        )
    }
}
```

**After (With Starter):**
```kotlin
// No configuration needed! Just inject and use:

@Service
class OrderService(
    private val kafkaClient: KafkaSidecarClient  // Auto-injected!
) {
    suspend fun createOrder(order: Order) {
        kafkaClient.produce("orders", listOf(
            ProducerMessage(value = json)
        ))
    }
}
```

## Quick Start

### 1. Add Dependency

**build.gradle.kts:**
```kotlin
dependencies {
    implementation("com.kafka.sidecar:kafka-sidecar-spring-boot-starter:1.0.0")
}
```

**Maven (pom.xml):**
```xml
<dependency>
    <groupId>com.kafka.sidecar</groupId>
    <artifactId>kafka-sidecar-spring-boot-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

### 2. Configure (Optional)

**application.yml:**
```yaml
kafka:
  sidecar:
    host: localhost  # Default: localhost
    port: 7000       # Default: 7000
    max-connections: 10  # Default: 10
    connect-timeout-seconds: 5  # Default: 5
    enabled: true    # Default: true
```

**All settings are optional!** Defaults work for local development.

### 3. Use the Client

```kotlin
@Service
class OrderService(
    private val kafkaClient: KafkaSidecarClient
) {
    suspend fun sendOrder(order: Order): ProduceResponse {
        return kafkaClient.produce("orders", listOf(
            ProducerMessage(
                key = order.id,
                value = objectMapper.writeValueAsString(order),
                headers = mapOf("version" to "1.0")
            )
        ))
    }

    suspend fun consumeOrders(): List<KafkaMessage> {
        return kafkaClient.consume(
            topics = listOf("orders"),
            groupId = "order-processor",
            timeout = 5000,
            maxMessages = 100
        ).messages
    }
}
```

## Configuration Properties

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `kafka.sidecar.host` | String | `localhost` | Sidecar host address |
| `kafka.sidecar.port` | Int | `7000` | Sidecar TCP port |
| `kafka.sidecar.max-connections` | Int | `10` | Connection pool size |
| `kafka.sidecar.connect-timeout-seconds` | Long | `5` | Connection timeout |
| `kafka.sidecar.enabled` | Boolean | `true` | Enable auto-configuration |

### Environment-Specific Configuration

**Local Development:**
```yaml
kafka:
  sidecar:
    host: localhost
    port: 7000
```

**Kubernetes (Same Pod):**
```yaml
kafka:
  sidecar:
    host: localhost  # Sidecar in same pod
    port: 7000
```

**Kubernetes (Cross-Pod via Service):**
```yaml
kafka:
  sidecar:
    host: kafka-sidecar.default.svc.cluster.local
    port: 7000
```

**Using Environment Variables:**
```yaml
kafka:
  sidecar:
    host: ${KAFKA_SIDECAR_HOST:localhost}
    port: ${KAFKA_SIDECAR_PORT:7000}
```

Then set in Kubernetes deployment:
```yaml
env:
- name: KAFKA_SIDECAR_HOST
  value: "localhost"
- name: KAFKA_SIDECAR_PORT
  value: "7000"
```

## Features

### Auto-Configuration

The starter automatically configures:
- `KafkaSidecarClient` bean
- Connection pooling
- Proper timeouts
- Logging integration

### Conditional Configuration

Auto-configuration happens when:
1. `KafkaSidecarClient` class is on the classpath
2. No `KafkaSidecarClient` bean is already defined
3. `kafka.sidecar.enabled=true` (default)

### Disabling Auto-Configuration

**Option 1: Disable via property**
```yaml
kafka:
  sidecar:
    enabled: false
```

**Option 2: Exclude auto-configuration**
```kotlin
@SpringBootApplication(exclude = [KafkaSidecarAutoConfiguration::class])
class MyApplication
```

**Option 3: Provide your own bean**
```kotlin
@Configuration
class CustomKafkaConfig {
    @Bean
    fun kafkaSidecarClient(): KafkaSidecarClient {
        // Your custom configuration
        return KafkaSidecarClient(...)
    }
}
```

## Optional: Explicit Enablement

You can use `@EnableKafkaSidecar` to explicitly document that your app uses the sidecar:

```kotlin
@SpringBootApplication
@EnableKafkaSidecar  // Optional - just for documentation
class MyApplication

fun main(args: Array<String>) {
    runApplication<MyApplication>(*args)
}
```

**Note:** This annotation is purely documentation. Auto-configuration works without it!

## Examples

### Producing Messages

```kotlin
@RestController
@RequestMapping("/api/orders")
class OrderController(
    private val kafkaClient: KafkaSidecarClient,
    private val objectMapper: ObjectMapper
) {
    @PostMapping
    suspend fun createOrder(@RequestBody order: Order): ResponseEntity<String> {
        val result = kafkaClient.produce("orders", listOf(
            ProducerMessage(
                key = order.id,
                value = objectMapper.writeValueAsString(order)
            )
        ))

        return if (result.failed == 0) {
            ResponseEntity.ok("Order created")
        } else {
            ResponseEntity.status(500).body("Failed to produce")
        }
    }
}
```

### Consuming Messages

```kotlin
@Service
class OrderConsumer(
    private val kafkaClient: KafkaSidecarClient
) {
    private val logger = KotlinLogging.logger {}

    @PostConstruct
    fun startConsuming() {
        CoroutineScope(Dispatchers.Default).launch {
            kafkaClient.consumeFlow(
                topics = listOf("orders"),
                groupId = "order-processor"
            ).collect { message ->
                logger.info { "Received order: ${message.value}" }
                processOrder(message)
                kafkaClient.commit("order-processor", listOf("orders"))
            }
        }
    }

    private fun processOrder(message: KafkaMessage) {
        // Process order...
    }
}
```

### Batch Processing

```kotlin
@Service
class BatchOrderProcessor(
    private val kafkaClient: KafkaSidecarClient
) {
    @Scheduled(fixedDelay = 5000)
    suspend fun processBatch() {
        val response = kafkaClient.consume(
            topics = listOf("orders"),
            groupId = "batch-processor",
            timeout = 5000,
            maxMessages = 100
        )

        if (response.count > 0) {
            response.messages.forEach { processOrder(it) }
            kafkaClient.commit("batch-processor", listOf("orders"))
        }
    }
}
```

### High-Throughput with Batching Producer

```kotlin
@Service
class HighThroughputProducer(
    private val kafkaClient: KafkaSidecarClient
) {
    private val batchingProducer = kafkaClient.createBatchingProducer(
        maxBatchSize = 100,
        maxBatchTime = 100.milliseconds
    )

    suspend fun sendManyOrders(orders: List<Order>) {
        orders.forEach { order ->
            batchingProducer.send("orders", ProducerMessage(
                key = order.id,
                value = serializeOrder(order)
            ))
        }
        // Batches are flushed automatically
    }

    @PreDestroy
    fun cleanup() {
        runBlocking {
            batchingProducer.flush()
            batchingProducer.close()
        }
    }
}
```

## Testing

### Integration Tests

```kotlin
@SpringBootTest
class OrderServiceTest {
    @Autowired
    lateinit var kafkaClient: KafkaSidecarClient

    @Autowired
    lateinit var orderService: OrderService

    @Test
    fun `should produce and consume order`() = runBlocking {
        // Given
        val order = Order("test-123", 99.99)

        // When
        orderService.sendOrder(order)

        // Then
        val messages = kafkaClient.consume(
            topics = listOf("orders"),
            groupId = "test-group",
            timeout = 5000
        )

        assertTrue(messages.count > 0)
    }
}
```

### Mocking for Unit Tests

```kotlin
@Test
fun `should handle order creation`() = runBlocking {
    val mockClient = mockk<KafkaSidecarClient>()
    coEvery {
        mockClient.produce(any(), any())
    } returns ProduceResponse(success = 1, failed = 0)

    val service = OrderService(mockClient)
    val result = service.sendOrder(Order("123"))

    assertEquals(1, result.success)
    coVerify { mockClient.produce("orders", any()) }
}
```

## Troubleshooting

### Bean Not Autowired

**Error:**
```
No qualifying bean of type 'KafkaSidecarClient' available
```

**Cause:** Auto-configuration didn't run.

**Solutions:**
1. Check dependency is added: `kafka-sidecar-spring-boot-starter`
2. Verify `kafka.sidecar.enabled=true` (or omit, defaults to true)
3. Check you don't have `@EnableAutoConfiguration(exclude = ...)` excluding it

### Connection Refused

**Error:**
```
Connection refused: localhost/127.0.0.1:7000
```

**Cause:** Sidecar not running or wrong host/port.

**Solutions:**
1. Check sidecar is running: `curl http://localhost:9090/health`
2. Verify configuration: Check `kafka.sidecar.host` and `port`
3. In Kubernetes, use correct host (localhost for same-pod)

### Cannot Access Properties

**Error:**
```
Could not resolve placeholder 'kafka.sidecar.host'
```

**Cause:** Property defined but not set.

**Solution:** Either set the property or use defaults:
```yaml
# Option 1: Set the property
kafka:
  sidecar:
    host: localhost

# Option 2: Use default (omit the property entirely)
```

## Module Contents

```
kafka-sidecar-spring-boot-starter/
├── src/main/kotlin/
│   └── com/kafka/sidecar/spring/autoconfigure/
│       ├── KafkaSidecarProperties.kt          # Configuration properties
│       ├── KafkaSidecarAutoConfiguration.kt   # Auto-configuration
│       └── EnableKafkaSidecar.kt              # Optional annotation
├── src/main/resources/META-INF/spring/
│   └── org.springframework.boot.autoconfigure.AutoConfiguration.imports
├── build.gradle.kts
└── README.md (this file)
```

## Related Documentation

- **[QUICKSTART.md](../docs/QUICKSTART.md)** - Getting started guide
- **[Complete Spring Boot Example](../examples/complete-spring-boot-example/)** - Full example application
- **[Client Library](../kafka-client-library/)** - Underlying client library
- **[TROUBLESHOOTING.md](../docs/TROUBLESHOOTING.md)** - Common issues

## Version Compatibility

| Starter Version | Spring Boot | Kotlin | Java |
|----------------|-------------|--------|------|
| 1.0.0 | 3.4.x | 2.1.x | 17+ |

## License

See root project LICENSE file.
