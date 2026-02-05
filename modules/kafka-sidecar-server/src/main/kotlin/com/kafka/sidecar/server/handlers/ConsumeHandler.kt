package com.kafka.sidecar.server.handlers

import com.kafka.sidecar.protocol.ConsumeRequest
import com.kafka.sidecar.protocol.ConsumeResponse
import com.kafka.sidecar.protocol.KafkaMessage
import com.kafka.sidecar.server.consumer.ConsumerManager
import java.time.Duration
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.handlers.ConsumeHandler")

/**
 * Handler for consume requests
 *
 * Uses ConsumerManager to maintain one consumer per groupId
 */
class ConsumeHandler(
    private val consumerManager: ConsumerManager<String, String>
) {

    suspend fun handle(request: ConsumeRequest): ConsumeResponse {
        logger.fine("Handling consume request: topics=${request.topics}, groupId=${request.groupId}, timeout=${request.timeout}ms, maxMessages=${request.maxMessages}")

        return try {
            // Get or create consumer for this group
            val consumer = consumerManager.getConsumer(request.groupId)

            // Consume batch
            val messages = consumer.consumeBatch(
                topics = request.topics,
                pollTimeout = Duration.ofMillis(request.timeout),
                maxRecords = request.maxMessages
            )

            // Convert to protocol messages
            val protocolMessages = messages.map { record ->
                KafkaMessage(
                    topic = record.topic,
                    partition = record.partition,
                    offset = record.offset,
                    timestamp = record.timestamp,
                    key = record.key,
                    value = record.value,
                    headers = record.headers
                )
            }

            ConsumeResponse(
                messages = protocolMessages,
                count = protocolMessages.size
            )
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error consuming messages from topics ${request.topics} for group ${request.groupId}", e)
            ConsumeResponse(
                messages = emptyList(),
                count = 0
            )
        }
    }
}
