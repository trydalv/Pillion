package com.kafka.sidecar.protocol

/**
 * Message types for Kafka sidecar protocol
 *
 * Request types use 0x0X pattern, responses use 0x1X pattern
 * Admin operations use 0x2X (request) and 0x3X (response) patterns
 */
enum class MessageType(val value: Byte) {
    // Data operation requests
    PRODUCE_REQUEST(0x01),
    CONSUME_REQUEST(0x02),
    COMMIT_REQUEST(0x03),
    HEALTH_REQUEST(0x04),

    // Data operation responses
    PRODUCE_RESPONSE(0x11),
    CONSUME_RESPONSE(0x12),
    COMMIT_RESPONSE(0x13),
    HEALTH_RESPONSE(0x14),

    // Admin operation requests
    CREATE_TOPIC_REQUEST(0x20),
    LIST_TOPICS_REQUEST(0x21),
    DESCRIBE_TOPIC_REQUEST(0x22),
    DELETE_TOPIC_REQUEST(0x23),
    LIST_CONSUMER_GROUPS_REQUEST(0x24),
    DESCRIBE_CONSUMER_GROUP_REQUEST(0x25),

    // Admin operation responses
    CREATE_TOPIC_RESPONSE(0x30),
    LIST_TOPICS_RESPONSE(0x31),
    DESCRIBE_TOPIC_RESPONSE(0x32),
    DELETE_TOPIC_RESPONSE(0x33),
    LIST_CONSUMER_GROUPS_RESPONSE(0x34),
    DESCRIBE_CONSUMER_GROUP_RESPONSE(0x35),

    // Error response
    ERROR_RESPONSE(0xFF.toByte());

    companion object {
        private val byValue = values().associateBy { it.value }

        fun fromByte(value: Byte): MessageType? = byValue[value]

        fun fromByteOrThrow(value: Byte): MessageType =
            fromByte(value) ?: throw IllegalArgumentException("Unknown message type: 0x${value.toString(16)}")
    }
}
