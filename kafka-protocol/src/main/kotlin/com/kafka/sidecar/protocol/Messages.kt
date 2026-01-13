package com.kafka.sidecar.protocol

import kotlinx.serialization.Serializable

/**
 * Compression types for message payloads
 */
@Serializable
enum class CompressionType(val value: Byte) {
    NONE(0x00),
    GZIP(0x01),
    SNAPPY(0x02),
    LZ4(0x03);

    companion object {
        private val byValue = values().associateBy { it.value }
        fun fromByte(value: Byte): CompressionType = byValue[value] ?: NONE
    }
}

/**
 * Base message wrapper for all protocol messages
 *
 * @param version Protocol version (default: 1)
 * @param type Message type byte
 * @param requestId Unique request ID for correlation
 * @param compression Compression type for payload (default: NONE)
 * @param payload Serialized request/response payload (potentially compressed)
 */
@Serializable
data class Message(
    val version: Byte = PROTOCOL_VERSION,
    val type: Byte,
    val requestId: Int,
    val compression: Byte = CompressionType.NONE.value,
    val payload: ByteArray
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false
        other as Message
        if (version != other.version) return false
        if (type != other.type) return false
        if (requestId != other.requestId) return false
        if (compression != other.compression) return false
        if (!payload.contentEquals(other.payload)) return false
        return true
    }

    override fun hashCode(): Int {
        var result = version.toInt()
        result = 31 * result + type.toInt()
        result = 31 * result + requestId
        result = 31 * result + compression.toInt()
        result = 31 * result + payload.contentHashCode()
        return result
    }

    companion object {
        const val PROTOCOL_VERSION: Byte = 0x01
    }
}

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

// Admin Operations - Topics

@Serializable
data class CreateTopicRequest(
    val name: String,
    val partitions: Int = 1,
    val replicationFactor: Short = 1,
    val configs: Map<String, String> = emptyMap()
) {
    init {
        require(name.isNotBlank()) { "Topic name cannot be blank" }
        require(partitions > 0) { "Partitions must be positive" }
        require(replicationFactor > 0) { "Replication factor must be positive" }
    }
}

@Serializable
data class CreateTopicResponse(
    val success: Boolean,
    val message: String
)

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

@Serializable
data class DeleteTopicRequest(
    val name: String
)

@Serializable
data class DeleteTopicResponse(
    val success: Boolean,
    val message: String
)

// Admin Operations - Consumer Groups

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
