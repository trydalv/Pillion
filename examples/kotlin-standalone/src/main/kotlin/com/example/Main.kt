package com.example

import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.runBlocking

/**
 * Standalone Kotlin example for Kafka Sidecar Native TCP
 *
 * Demonstrates:
 * - Connecting to sidecar
 * - Producing messages
 * - Consuming messages with Flow
 * - Committing offsets
 */
suspend fun main() {
    println("Kafka Sidecar Kotlin Native TCP - Standalone Example")
    println("=".repeat(60))

    // Configuration from environment or defaults
    val host = System.getenv("KAFKA_SIDECAR_HOST") ?: "localhost"
    val port = System.getenv("KAFKA_SIDECAR_PORT")?.toInt() ?: 8080

    println("Connecting to sidecar at $host:$port")

    // Create client
    KafkaSidecarClient(host, port).use { client ->

        // Health check
        println("\n1. Health Check")
        val health = client.health()
        println("   Status: ${health.status}")
        println("   Uptime: ${health.uptime}ms")

        // Produce messages
        println("\n2. Producing Messages")
        val topic = "orders"
        val messages = listOf(
            ProducerMessage(
                key = "order-1",
                value = """{"orderId": "order-1", "amount": 50.00}""",
                headers = mapOf("source" to "kotlin-standalone")
            ),
            ProducerMessage(
                key = "order-2",
                value = """{"orderId": "order-2", "amount": 75.50}""",
                headers = mapOf("source" to "kotlin-standalone")
            ),
            ProducerMessage(
                key = "order-3",
                value = """{"orderId": "order-3", "amount": 120.00}""",
                headers = mapOf("source" to "kotlin-standalone")
            )
        )

        val produceResult = client.produce(topic, messages)
        println("   Success: ${produceResult.success}, Failed: ${produceResult.failed}")

        if (produceResult.errors.isNotEmpty()) {
            println("   Errors: ${produceResult.errors}")
        }

        // Consume messages with Flow
        println("\n3. Consuming Messages (Flow)")
        val groupId = "standalone-consumer"
        var consumed = 0

        client.consumeFlow(listOf(topic), groupId)
            .take(10)  // Take up to 10 messages
            .collect { message ->
                consumed++
                println("   Message #$consumed:")
                println("     Topic: ${message.topic}, Partition: ${message.partition}, Offset: ${message.offset}")
                println("     Key: ${message.key ?: "(null)"}")
                println("     Value: ${message.value}")
                if (message.headers.isNotEmpty()) {
                    println("     Headers: ${message.headers}")
                }
                println()

                // Commit after each message
                client.commit(groupId, listOf(topic))
            }

        println("   Consumed $consumed messages")

        // Connection pool stats
        println("\n4. Connection Pool Stats")
        val stats = client.getPoolStats()
        println("   Available: ${stats.available}, Active: ${stats.active}, Max: ${stats.max}")

        println("\nExample completed successfully!")
    }
}
