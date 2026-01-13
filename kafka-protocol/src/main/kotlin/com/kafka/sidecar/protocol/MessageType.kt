package com.kafka.sidecar.protocol

/**
 * Message types for Kafka sidecar protocol
 *
 * Request types use 0x0X pattern, responses use 0x1X pattern
 */
enum class MessageType(val value: Byte) {
    // Request types
    PRODUCE_REQUEST(0x01),
    CONSUME_REQUEST(0x02),
    COMMIT_REQUEST(0x03),
    HEALTH_REQUEST(0x04),

    // Response types
    PRODUCE_RESPONSE(0x11),
    CONSUME_RESPONSE(0x12),
    COMMIT_RESPONSE(0x13),
    HEALTH_RESPONSE(0x14),

    // Error response
    ERROR_RESPONSE(0xFF.toByte());

    companion object {
        private val byValue = values().associateBy { it.value }

        fun fromByte(value: Byte): MessageType? = byValue[value]

        fun fromByteOrThrow(value: Byte): MessageType =
            fromByte(value) ?: throw IllegalArgumentException("Unknown message type: 0x${value.toString(16)}")
    }
}
