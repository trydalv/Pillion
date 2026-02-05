package com.kafka.sidecar.protocol

import kotlinx.serialization.Serializable

/**
 * Protocol messages for Kafka sidecar
 *
 * These messages are used internally by handlers.
 * External API uses gRPC-generated messages (see kafka_sidecar.proto)
 */

// Produce Request/Response

@Serializable
data class ProduceRequest(
    val topic: String,
    val messages: List<ProducerMessage>
) {
    init {
        require(messages.isNotEmpty()) { "Messages list cannot be empty" }
        require(messages.size <= MAX_BATCH_SIZE) {
            "Batch too large: ${messages.size} messages (max: $MAX_BATCH_SIZE)"
        }
    }

    companion object {
        const val MAX_BATCH_SIZE = 10_000
    }
}

@Serializable
data class ProducerMessage(
    val key: String? = null,
    val value: String,
    val headers: Map<String, String> = emptyMap()
) {
    init {
        require(value.length <= MAX_MESSAGE_SIZE) {
            "Message value too large: ${value.length} bytes (max: $MAX_MESSAGE_SIZE)"
        }
        key?.let {
            require(it.length <= MAX_KEY_SIZE) {
                "Message key too large: ${it.length} bytes (max: $MAX_KEY_SIZE)"
            }
        }
    }

    companion object {
        const val MAX_MESSAGE_SIZE = 1_048_576 // 1MB
        const val MAX_KEY_SIZE = 65_536 // 64KB
    }
}

@Serializable
data class ProduceResponse(
    val success: Int,
    val failed: Int,
    val errors: List<String> = emptyList()
)

// Consume Request/Response

@Serializable
data class ConsumeRequest(
    val topics: List<String>,
    val groupId: String,
    val timeout: Long,
    val maxMessages: Int
) {
    init {
        require(topics.isNotEmpty()) { "Topics list cannot be empty" }
        require(topics.size <= MAX_TOPICS) {
            "Too many topics: ${topics.size} (max: $MAX_TOPICS)"
        }
        require(maxMessages > 0) { "maxMessages must be positive" }
        require(maxMessages <= MAX_MESSAGES_PER_POLL) {
            "maxMessages too large: $maxMessages (max: $MAX_MESSAGES_PER_POLL)"
        }
        require(timeout > 0) { "timeout must be positive" }
        require(timeout <= MAX_TIMEOUT_MS) {
            "timeout too large: $timeout ms (max: $MAX_TIMEOUT_MS ms)"
        }
    }

    companion object {
        const val MAX_TOPICS = 100
        const val MAX_MESSAGES_PER_POLL = 10_000
        const val MAX_TIMEOUT_MS = 60_000L // 60 seconds
    }
}

@Serializable
data class ConsumeResponse(
    val messages: List<KafkaMessage>,
    val count: Int
)

@Serializable
data class KafkaMessage(
    val topic: String,
    val partition: Int,
    val offset: Long,
    val timestamp: Long,
    val key: String?,
    val value: String,
    val headers: Map<String, String> = emptyMap()
)

// Commit Request/Response

@Serializable
data class CommitRequest(
    val groupId: String,
    val topics: List<String>,
    val offsets: List<OffsetSpec> = emptyList()
)

@Serializable
data class OffsetSpec(
    val topic: String,
    val partition: Int,
    val offset: Long
)

@Serializable
data class CommitResponse(
    val status: String,
    val error: String? = null
)

// Health Request/Response

@Serializable
data class HealthRequest(
    val timestamp: Long = System.currentTimeMillis()
)

@Serializable
data class HealthResponse(
    val status: String,
    val uptime: Long,
    val timestamp: Long = System.currentTimeMillis()
)

// Error Response

@Serializable
data class ErrorResponse(
    val code: String,
    val message: String
)

// Admin Operations - Topics (read-only)

@Serializable
data class ListTopicsRequest(
    val includeInternal: Boolean = false
)

@Serializable
data class ListTopicsResponse(
    val topics: List<String>
)

@Serializable
data class DescribeTopicRequest(
    val name: String
)

@Serializable
data class DescribeTopicResponse(
    val name: String,
    val partitions: Int,
    val replicationFactor: Short,
    val configs: Map<String, String> = emptyMap(),
    val partitionInfo: List<PartitionInfo> = emptyList()
)

@Serializable
data class PartitionInfo(
    val partition: Int,
    val leader: Int,
    val replicas: List<Int>,
    val isr: List<Int>
)

// Admin Operations - Consumer Groups (read-only)

@Serializable
data class ListConsumerGroupsRequest(
    val dummy: Boolean = true // Needed for serialization
)

@Serializable
data class ListConsumerGroupsResponse(
    val groups: List<ConsumerGroupListing>
)

@Serializable
data class ConsumerGroupListing(
    val groupId: String,
    val isSimpleConsumerGroup: Boolean = false
)

@Serializable
data class DescribeConsumerGroupRequest(
    val groupId: String
)

@Serializable
data class DescribeConsumerGroupResponse(
    val groupId: String,
    val state: String,
    val members: List<ConsumerGroupMember>,
    val coordinator: String
)

@Serializable
data class ConsumerGroupMember(
    val memberId: String,
    val clientId: String,
    val host: String,
    val assignment: List<TopicPartitionAssignment>
)

@Serializable
data class TopicPartitionAssignment(
    val topic: String,
    val partitions: List<Int>
)
