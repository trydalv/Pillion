package com.kafka.sidecar.server.handlers

import com.kafka.sidecar.protocol.ProduceRequest
import com.kafka.sidecar.protocol.ProduceResponse
import com.kafka.sidecar.server.producer.KafkaProducer
import com.kafka.sidecar.server.producer.ProducerMessage
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.handlers.ProduceHandler")

/**
 * Handler for produce requests
 */
class ProduceHandler(
    private val kafkaProducer: KafkaProducer<String, String>
) {

    suspend fun handle(request: ProduceRequest): ProduceResponse {
        logger.fine("Handling produce request: topic=${request.topic}, messages=${request.messages.size}")

        return try {
            executeProduceRequest(request)
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error producing messages to topic ${request.topic}", e)
            ProduceResponse(
                success = 0,
                failed = request.messages.size,
                errors = listOf(e.message ?: "Unknown error")
            )
        }
    }

    private suspend fun executeProduceRequest(request: ProduceRequest): ProduceResponse {
        // Convert protocol messages to producer messages
        val producerMessages = request.messages.map { msg ->
            ProducerMessage(
                key = msg.key,
                value = msg.value,
                headers = msg.headers
            )
        }

        // Send batch
        val result = kafkaProducer.sendBatch(request.topic, producerMessages)

        return ProduceResponse(
            success = result.success,
            failed = result.failed,
            errors = result.failures.map { it.exception.message ?: "Unknown error" }
        )
    }
}
