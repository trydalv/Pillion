package com.example

import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.springframework.boot.CommandLineRunner
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.web.bind.annotation.*

@SpringBootApplication
@EnableConfigurationProperties(KafkaClientProperties::class)
class Application {

    @Bean
    fun kafkaSidecarClient(properties: KafkaClientProperties): KafkaSidecarClient {
        return KafkaSidecarClient(
            host = properties.host,
            port = properties.port
        )
    }

    @Bean
    fun demo(client: KafkaSidecarClient) = CommandLineRunner {
        println("Kafka Sidecar Kotlin Native TCP - Spring Boot Example")
        println("=" .repeat(60))

        // Health check
        val health = runBlocking { client.health() }
        println("Sidecar health: ${health.status}, uptime: ${health.uptime}ms")
    }
}

@Configuration
@ConfigurationProperties(prefix = "kafka.sidecar")
data class KafkaClientProperties(
    var host: String = "localhost",
    var port: Int = 8080
)

@RestController
@RequestMapping("/api/orders")
class OrderController(
    private val kafkaClient: KafkaSidecarClient
) {

    @PostMapping
    suspend fun createOrder(@RequestBody order: Order): OrderResponse {
        val result = kafkaClient.produce(
            topic = "orders",
            messages = listOf(
                ProducerMessage(
                    key = order.id,
                    value = """{"id":"${order.id}","amount":${order.amount}}"""
                )
            )
        )

        return OrderResponse(
            orderId = order.id,
            success = result.success > 0,
            message = if (result.success > 0) "Order created" else "Failed: ${result.errors.firstOrNull()}"
        )
    }

    @GetMapping("/consume")
    suspend fun consumeOrders(@RequestParam(defaultValue = "10") limit: Int): List<String> {
        val response = kafkaClient.consume(
            topics = listOf("orders"),
            groupId = "order-consumer",
            timeout = 5000,
            maxMessages = limit
        )

        // Commit offsets
        if (response.count > 0) {
            kafkaClient.commit("order-consumer", listOf("orders"))
        }

        return response.messages.map { it.value }
    }
}

data class Order(
    val id: String,
    val amount: Double
)

data class OrderResponse(
    val orderId: String,
    val success: Boolean,
    val message: String
)

fun main(args: Array<String>) {
    runApplication<Application>(*args)
}
