package com.kafka.sidecar.protocol

import kotlinx.serialization.Serializable

/**
 * Base message wrapper for all protocol messages
 *
 * @param version Protocol version (default: 1)
 * @param type Message type byte
 * @param requestId Unique request ID for correlation
 * @param payload Serialized request/response payload
 */
@Serializable
data class Message(
    val version: Byte = PROTOCOL_VERSION,
    val type: Byte,
    val requestId: Int,
    val payload: ByteArray
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (javaClass != other?.javaClass) return false
        other as Message
        if (version != other.version) return false
        if (type != other.type) return false
        if (requestId != other.requestId) return false
        if (!payload.contentEquals(other.payload)) return false
        return true
    }

    override fun hashCode(): Int {
        var result = version.toInt()
        result = 31 * result + type.toInt()
        result = 31 * result + requestId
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
)

@Serializable
data class ProducerMessage(
    val key: String? = null,
    val value: String,
    val headers: Map<String, String> = emptyMap()
)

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
)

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
