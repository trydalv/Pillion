package com.kafka.sidecar.server.tcp

import com.kafka.sidecar.protocol.*
import com.kafka.sidecar.server.handlers.CommitHandler
import com.kafka.sidecar.server.handlers.ConsumeHandler
import com.kafka.sidecar.server.handlers.ConsumerGroupAdminHandler
import com.kafka.sidecar.server.handlers.ProduceHandler
import com.kafka.sidecar.server.handlers.TopicAdminHandler
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.tcp.RequestRouter")

/**
 * Routes messages to appropriate handlers based on message type
 */
class RequestRouter(
    private val produceHandler: ProduceHandler,
    private val consumeHandler: ConsumeHandler,
    private val commitHandler: CommitHandler,
    private val topicAdminHandler: TopicAdminHandler,
    private val consumerGroupAdminHandler: ConsumerGroupAdminHandler
) {

    /**
     * Route message to appropriate handler
     *
     * @param message Incoming message with type and payload
     * @return Response message
     */
    suspend fun route(message: Message): Message {
        return try {
            val messageType = MessageType.fromByteOrThrow(message.type)

            when (messageType) {
                // Data operations
                MessageType.PRODUCE_REQUEST -> handleProduce(message)
                MessageType.CONSUME_REQUEST -> handleConsume(message)
                MessageType.COMMIT_REQUEST -> handleCommit(message)
                MessageType.HEALTH_REQUEST -> handleHealth(message)

                // Topic admin operations (read-only)
                MessageType.LIST_TOPICS_REQUEST -> handleListTopics(message)
                MessageType.DESCRIBE_TOPIC_REQUEST -> handleDescribeTopic(message)

                // Consumer group admin operations (read-only)
                MessageType.LIST_CONSUMER_GROUPS_REQUEST -> handleListConsumerGroups(message)
                MessageType.DESCRIBE_CONSUMER_GROUP_REQUEST -> handleDescribeConsumerGroup(message)

                else -> createErrorResponse(
                    message.requestId,
                    "UNSUPPORTED_MESSAGE_TYPE",
                    "Unsupported message type: $messageType"
                )
            }
        } catch (e: IllegalArgumentException) {
            logger.log(Level.SEVERE, "Unknown message type: ${message.type}", e)
            createErrorResponse(
                message.requestId,
                "UNKNOWN_MESSAGE_TYPE",
                "Unknown message type byte: 0x${message.type.toString(16)}"
            )
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error routing message", e)
            createErrorResponse(
                message.requestId,
                "INTERNAL_ERROR",
                e.message ?: "Internal server error"
            )
        }
    }

    private suspend fun handleProduce(message: Message): Message {
        val request = Serialization.deserialize<ProduceRequest>(message.payload)
        val response = produceHandler.handle(request)
        return Message(
            type = MessageType.PRODUCE_RESPONSE.value,
            requestId = message.requestId,
            payload = Serialization.serialize(response)
        )
    }

    private suspend fun handleConsume(message: Message): Message {
        val request = Serialization.deserialize<ConsumeRequest>(message.payload)
        val response = consumeHandler.handle(request)
        return Message(
            type = MessageType.CONSUME_RESPONSE.value,
            requestId = message.requestId,
            payload = Serialization.serialize(response)
        )
    }

    private suspend fun handleCommit(message: Message): Message {
        val request = Serialization.deserialize<CommitRequest>(message.payload)
        val response = commitHandler.handle(request)
        return Message(
            type = MessageType.COMMIT_RESPONSE.value,
            requestId = message.requestId,
            payload = Serialization.serialize(response)
        )
    }

    private fun handleHealth(message: Message): Message {
        val request = Serialization.deserialize<HealthRequest>(message.payload)
        val response = HealthResponse(
            status = "UP",
            uptime = System.currentTimeMillis() - startTime
        )
        return Message(
            type = MessageType.HEALTH_RESPONSE.value,
            requestId = message.requestId,
            payload = Serialization.serialize(response)
        )
    }

    // Topic admin operations (read-only)

    private suspend fun handleListTopics(message: Message): Message {
        val request = Serialization.deserialize<ListTopicsRequest>(message.payload)
        val response = topicAdminHandler.handle(request)
        return Message(
            type = MessageType.LIST_TOPICS_RESPONSE.value,
            requestId = message.requestId,
            payload = Serialization.serialize(response)
        )
    }

    private suspend fun handleDescribeTopic(message: Message): Message {
        val request = Serialization.deserialize<DescribeTopicRequest>(message.payload)
        val response = topicAdminHandler.handle(request)
        return Message(
            type = MessageType.DESCRIBE_TOPIC_RESPONSE.value,
            requestId = message.requestId,
            payload = Serialization.serialize(response)
        )
    }

    // Consumer group admin operations (read-only)

    private suspend fun handleListConsumerGroups(message: Message): Message {
        val request = Serialization.deserialize<ListConsumerGroupsRequest>(message.payload)
        val response = consumerGroupAdminHandler.handle(request)
        return Message(
            type = MessageType.LIST_CONSUMER_GROUPS_RESPONSE.value,
            requestId = message.requestId,
            payload = Serialization.serialize(response)
        )
    }

    private suspend fun handleDescribeConsumerGroup(message: Message): Message {
        val request = Serialization.deserialize<DescribeConsumerGroupRequest>(message.payload)
        val response = consumerGroupAdminHandler.handle(request)
        return Message(
            type = MessageType.DESCRIBE_CONSUMER_GROUP_RESPONSE.value,
            requestId = message.requestId,
            payload = Serialization.serialize(response)
        )
    }

    // Error handling

    fun createErrorResponse(requestId: Int, code: String, errorMessage: String): Message {
        val error = ErrorResponse(code, errorMessage)
        return Message(
            type = MessageType.ERROR_RESPONSE.value,
            requestId = requestId,
            payload = Serialization.serialize(error)
        )
    }

    companion object {
        private val startTime = System.currentTimeMillis()
    }
}
