package com.kafka.sidecar.protocol

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertFailsWith

class MessageTypeTest {

    @Test
    fun `fromByte should return correct MessageType for all valid values`() {
        assertEquals(MessageType.PRODUCE_REQUEST, MessageType.fromByte(0x01))
        assertEquals(MessageType.CONSUME_REQUEST, MessageType.fromByte(0x02))
        assertEquals(MessageType.COMMIT_REQUEST, MessageType.fromByte(0x03))
        assertEquals(MessageType.HEALTH_REQUEST, MessageType.fromByte(0x04))

        assertEquals(MessageType.PRODUCE_RESPONSE, MessageType.fromByte(0x11))
        assertEquals(MessageType.CONSUME_RESPONSE, MessageType.fromByte(0x12))
        assertEquals(MessageType.COMMIT_RESPONSE, MessageType.fromByte(0x13))
        assertEquals(MessageType.HEALTH_RESPONSE, MessageType.fromByte(0x14))

        assertEquals(MessageType.LIST_TOPICS_REQUEST, MessageType.fromByte(0x21))
        assertEquals(MessageType.DESCRIBE_TOPIC_REQUEST, MessageType.fromByte(0x22))
        assertEquals(MessageType.LIST_CONSUMER_GROUPS_REQUEST, MessageType.fromByte(0x24))
        assertEquals(MessageType.DESCRIBE_CONSUMER_GROUP_REQUEST, MessageType.fromByte(0x25))

        assertEquals(MessageType.LIST_TOPICS_RESPONSE, MessageType.fromByte(0x31))
        assertEquals(MessageType.DESCRIBE_TOPIC_RESPONSE, MessageType.fromByte(0x32))
        assertEquals(MessageType.LIST_CONSUMER_GROUPS_RESPONSE, MessageType.fromByte(0x34))
        assertEquals(MessageType.DESCRIBE_CONSUMER_GROUP_RESPONSE, MessageType.fromByte(0x35))

        assertEquals(MessageType.ERROR_RESPONSE, MessageType.fromByte(0xFF.toByte()))
    }

    @Test
    fun `fromByte should return null for invalid values`() {
        assertNull(MessageType.fromByte(0x00))
        assertNull(MessageType.fromByte(0x05))
        assertNull(MessageType.fromByte(0x10))
        assertNull(MessageType.fromByte(0x15))
        assertNull(MessageType.fromByte(0x20))
        assertNull(MessageType.fromByte(0x23))
        assertNull(MessageType.fromByte(0x30))
        assertNull(MessageType.fromByte(0x33))
        assertNull(MessageType.fromByte(0x50))
        assertNull(MessageType.fromByte(0xFE.toByte()))
    }

    @Test
    fun `fromByteOrThrow should return MessageType for valid values`() {
        assertEquals(MessageType.PRODUCE_REQUEST, MessageType.fromByteOrThrow(0x01))
        assertEquals(MessageType.ERROR_RESPONSE, MessageType.fromByteOrThrow(0xFF.toByte()))
    }

    @Test
    fun `fromByteOrThrow should throw for invalid values`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            MessageType.fromByteOrThrow(0x00)
        }
        assertEquals("Unknown message type: 0x0", exception.message)
    }

    @Test
    fun `value property should match enum byte value`() {
        assertEquals(0x01, MessageType.PRODUCE_REQUEST.value)
        assertEquals(0x11, MessageType.PRODUCE_RESPONSE.value)
        assertEquals(0xFF.toByte(), MessageType.ERROR_RESPONSE.value)
    }

    @Test
    fun `all enum values should have unique byte values`() {
        val values = MessageType.values().map { it.value }
        assertEquals(values.size, values.toSet().size, "All message type values should be unique")
    }

    @Test
    fun `enum values follow documented patterns`() {
        // Data operation requests use 0x0X pattern
        assertEquals(0x01, MessageType.PRODUCE_REQUEST.value)
        assertEquals(0x02, MessageType.CONSUME_REQUEST.value)
        assertEquals(0x03, MessageType.COMMIT_REQUEST.value)
        assertEquals(0x04, MessageType.HEALTH_REQUEST.value)

        // Data operation responses use 0x1X pattern
        assertEquals(0x11, MessageType.PRODUCE_RESPONSE.value)
        assertEquals(0x12, MessageType.CONSUME_RESPONSE.value)
        assertEquals(0x13, MessageType.COMMIT_RESPONSE.value)
        assertEquals(0x14, MessageType.HEALTH_RESPONSE.value)

        // Admin requests use 0x2X pattern
        assertEquals(0x21, MessageType.LIST_TOPICS_REQUEST.value)
        assertEquals(0x22, MessageType.DESCRIBE_TOPIC_REQUEST.value)
        assertEquals(0x24, MessageType.LIST_CONSUMER_GROUPS_REQUEST.value)
        assertEquals(0x25, MessageType.DESCRIBE_CONSUMER_GROUP_REQUEST.value)

        // Admin responses use 0x3X pattern
        assertEquals(0x31, MessageType.LIST_TOPICS_RESPONSE.value)
        assertEquals(0x32, MessageType.DESCRIBE_TOPIC_RESPONSE.value)
        assertEquals(0x34, MessageType.LIST_CONSUMER_GROUPS_RESPONSE.value)
        assertEquals(0x35, MessageType.DESCRIBE_CONSUMER_GROUP_RESPONSE.value)
    }

    @Test
    fun `round trip byte conversion works for all enum values`() {
        MessageType.values().forEach { messageType ->
            val byte = messageType.value
            val fromByte = MessageType.fromByteOrThrow(byte)
            assertEquals(messageType, fromByte, "Round trip failed for $messageType")
        }
    }
}
