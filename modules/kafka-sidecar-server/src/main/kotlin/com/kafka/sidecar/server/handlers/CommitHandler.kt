package com.kafka.sidecar.server.handlers

import com.kafka.sidecar.protocol.CommitRequest
import com.kafka.sidecar.protocol.CommitResponse
import com.kafka.sidecar.server.consumer.ConsumerManager
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.handlers.CommitHandler")

/**
 * Handler for commit requests
 *
 * Uses ConsumerManager to get consumer for specific groupId
 */
class CommitHandler(
    private val consumerManager: ConsumerManager<String, String>
) {

    suspend fun handle(request: CommitRequest): CommitResponse {
        logger.fine("Handling commit request: groupId=${request.groupId}, topics=${request.topics}, offsets=${request.offsets.size}")

        return try {
            // Get consumer for this group
            val consumer = consumerManager.getConsumer(request.groupId)

            if (request.offsets.isEmpty()) {
                // Commit all consumed offsets
                consumer.commit()
                CommitResponse(status = "success")
            } else {
                // Commit specific offsets
                val offsetMap = request.offsets.associate { spec ->
                    TopicPartition(spec.topic, spec.partition) to OffsetAndMetadata(spec.offset)
                }
                consumer.commit(offsetMap)
                CommitResponse(status = "success")
            }
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error committing offsets for group ${request.groupId}", e)
            CommitResponse(
                status = "error",
                error = e.message ?: "Unknown error"
            )
        }
    }
}
