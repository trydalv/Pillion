package com.example.standalone

import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.runBlocking

private val logger = KotlinLogging.logger {}

/**
 * Standalone Kotlin application demonstrating direct usage of KafkaSidecarClient
 *
 * This application communicates directly with the Kafka Sidecar using the custom
 * binary TCP protocol on port 7000 (NOT REST, NOT HTTP).
 *
 * Architecture:
 *   Kotlin App → KafkaSidecarClient (TCP) → Kafka Sidecar Server → Kafka Cluster
 */
fun main() = runBlocking {
    logger.info { "Starting Kafka Standalone Application" }
    logger.info { "Using TCP Binary Protocol (Port 7000)" }

    // Create the Kafka Sidecar TCP client
    val client = KafkaSidecarClient(
        host = System.getenv("KAFKA_SIDECAR_HOST") ?: "localhost",
        port = System.getenv("KAFKA_SIDECAR_PORT")?.toInt() ?: 7000,
        maxConnections = 10
    )

    try {
        // Check sidecar health
        logger.info { "=== Health Check ===" }
        val health = client.health()
        logger.info { "Sidecar Status: ${health.status}" }
        logger.info { "Sidecar Uptime: ${health.uptime}ms" }

        // Produce messages to Kafka
        logger.info { "\n=== Producing Messages ===" }
        produceMessages(client)

        // Wait a bit for messages to be committed
        delay(1000)

        // Consume messages from Kafka
        logger.info { "\n=== Consuming Messages ===" }
        consumeMessages(client)

        // Demonstrate streaming consumption
        logger.info { "\n=== Streaming Consumption ===" }
        streamMessages(client)

    } catch (e: Exception) {
        logger.error(e) { "Error in application" }
    } finally {
        logger.info { "\n=== Shutting Down ===" }
        client.close()
        logger.info { "Application stopped" }
    }
}

/**
 * Produce messages directly to Kafka via TCP sidecar
 */
suspend fun produceMessages(client: KafkaSidecarClient) {
    val topic = System.getenv("KAFKA_TOPIC") ?: "orders"

    val messages = listOf(
        ProducerMessage(
            key = "customer-001",
            value = """{"orderId":"order-001","amount":99.99,"timestamp":${System.currentTimeMillis()}}""",
            headers = mapOf(
                "source" to "standalone-app",
                "version" to "1.0"
            )
        ),
        ProducerMessage(
            key = "customer-002",
            value = """{"orderId":"order-002","amount":149.99,"timestamp":${System.currentTimeMillis()}}""",
            headers = mapOf(
                "source" to "standalone-app",
                "version" to "1.0"
            )
        ),
        ProducerMessage(
            key = "customer-001",
            value = """{"orderId":"order-003","amount":199.99,"timestamp":${System.currentTimeMillis()}}""",
            headers = mapOf(
                "source" to "standalone-app",
                "version" to "1.0"
            )
        )
    )

    logger.info { "Producing ${messages.size} messages to topic: $topic" }

    val result = client.produce(topic, messages)

    logger.info { "✓ Success: ${result.success} messages" }
    logger.info { "✗ Failed: ${result.failed} messages" }

    if (result.errors.isNotEmpty()) {
        logger.error { "Errors: ${result.errors}" }
    }
}

/**
 * Consume messages in batch mode directly from Kafka via TCP sidecar
 */
suspend fun consumeMessages(client: KafkaSidecarClient) {
    val topic = System.getenv("KAFKA_TOPIC") ?: "orders"
    val topics = listOf(topic)
    val groupId = System.getenv("CONSUMER_GROUP") ?: "standalone-consumer-group"

    logger.info { "Consuming from topics: $topics" }
    logger.info { "Consumer group: $groupId" }

    val response = client.consume(
        topics = topics,
        groupId = groupId,
        timeout = 5000,
        maxMessages = 100
    )

    logger.info { "Received ${response.count} messages" }

    response.messages.forEach { message ->
        logger.info {
            "Message [${message.topic}:${message.partition}:${message.offset}] " +
            "key=${message.key}, value=${message.value}, headers=${message.headers}"
        }
    }

    // Commit offsets after processing
    if (response.count > 0) {
        val commitResult = client.commit(groupId, topics)
        logger.info { "Commit status: ${commitResult.status}" }
    }
}

/**
 * Stream messages continuously using Kotlin Flow
 */
suspend fun streamMessages(client: KafkaSidecarClient) {
    val topic = System.getenv("KAFKA_TOPIC") ?: "orders"
    val topics = listOf(topic)
    val groupId = System.getenv("STREAMING_CONSUMER_GROUP") ?: "standalone-streaming-consumer"

    logger.info { "Starting streaming consumer for topics: $topics" }
    logger.info { "Consumer group: $groupId" }
    logger.info { "Press Ctrl+C to stop..." }

    var messageCount = 0
    val maxMessages = 3  // Match the number of messages produced

    client.consumeFlow(topics, groupId)
        .take(maxMessages)  // Limit flow to maxMessages
        .onEach { message ->
            messageCount++
            logger.info {
                "Stream [$messageCount] [${message.topic}:${message.partition}:${message.offset}] " +
                "key=${message.key}, value=${message.value}"
            }

            // Commit after each message (or batch in production)
            client.commit(groupId, topics)
        }
        .collect { }  // Collect to trigger the flow (work is done in onEach)

    logger.info { "Demo complete, processed $messageCount messages" }
}
