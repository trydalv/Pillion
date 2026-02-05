package com.kafka.sidecar.protocol

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class MessagesValidationTest {

    // CompressionType tests

    @Test
    fun `CompressionType fromByte should return correct type`() {
        assertEquals(CompressionType.NONE, CompressionType.fromByte(0x00))
        assertEquals(CompressionType.GZIP, CompressionType.fromByte(0x01))
        assertEquals(CompressionType.SNAPPY, CompressionType.fromByte(0x02))
        assertEquals(CompressionType.LZ4, CompressionType.fromByte(0x03))
    }

    @Test
    fun `CompressionType fromByte should default to NONE for invalid values`() {
        assertEquals(CompressionType.NONE, CompressionType.fromByte(0x99.toByte()))
        assertEquals(CompressionType.NONE, CompressionType.fromByte(0xFF.toByte()))
    }

    // Message tests

    @Test
    fun `Message should use default protocol version`() {
        val message = Message(
            type = MessageType.HEALTH_REQUEST.value,
            requestId = 1,
            payload = byteArrayOf()
        )
        assertEquals(0x01, message.version)
    }

    @Test
    fun `Message equals should compare payload content`() {
        val message1 = Message(
            type = MessageType.HEALTH_REQUEST.value,
            requestId = 1,
            payload = byteArrayOf(1, 2, 3)
        )
        val message2 = Message(
            type = MessageType.HEALTH_REQUEST.value,
            requestId = 1,
            payload = byteArrayOf(1, 2, 3)
        )
        assertEquals(message1, message2)
    }

    @Test
    fun `Message hashCode should be consistent with equals`() {
        val message1 = Message(
            type = MessageType.HEALTH_REQUEST.value,
            requestId = 1,
            payload = byteArrayOf(1, 2, 3)
        )
        val message2 = Message(
            type = MessageType.HEALTH_REQUEST.value,
            requestId = 1,
            payload = byteArrayOf(1, 2, 3)
        )
        assertEquals(message1.hashCode(), message2.hashCode())
    }

    // ProducerMessage tests

    @Test
    fun `ProducerMessage should accept valid message`() {
        val message = ProducerMessage(
            key = "test-key",
            value = "test-value",
            headers = mapOf("header1" to "value1")
        )
        assertEquals("test-key", message.key)
        assertEquals("test-value", message.value)
        assertEquals("value1", message.headers["header1"])
    }

    @Test
    fun `ProducerMessage should accept message at max value size`() {
        val maxSizeValue = "x".repeat(ProducerMessage.MAX_MESSAGE_SIZE)
        val message = ProducerMessage(value = maxSizeValue)
        assertEquals(ProducerMessage.MAX_MESSAGE_SIZE, message.value.length)
    }

    @Test
    fun `ProducerMessage should reject message exceeding max value size`() {
        val tooLargeValue = "x".repeat(ProducerMessage.MAX_MESSAGE_SIZE + 1)
        val exception = assertFailsWith<IllegalArgumentException> {
            ProducerMessage(value = tooLargeValue)
        }
        assertTrue(exception.message!!.contains("Message value too large"))
        assertTrue(exception.message!!.contains("max: ${ProducerMessage.MAX_MESSAGE_SIZE}"))
    }

    @Test
    fun `ProducerMessage should accept key at max size`() {
        val maxSizeKey = "x".repeat(ProducerMessage.MAX_KEY_SIZE)
        val message = ProducerMessage(key = maxSizeKey, value = "test")
        assertEquals(ProducerMessage.MAX_KEY_SIZE, message.key!!.length)
    }

    @Test
    fun `ProducerMessage should reject key exceeding max size`() {
        val tooLargeKey = "x".repeat(ProducerMessage.MAX_KEY_SIZE + 1)
        val exception = assertFailsWith<IllegalArgumentException> {
            ProducerMessage(key = tooLargeKey, value = "test")
        }
        assertTrue(exception.message!!.contains("Message key too large"))
        assertTrue(exception.message!!.contains("max: ${ProducerMessage.MAX_KEY_SIZE}"))
    }

    @Test
    fun `ProducerMessage should accept null key`() {
        val message = ProducerMessage(key = null, value = "test")
        assertEquals(null, message.key)
    }

    @Test
    fun `ProducerMessage should accept empty headers`() {
        val message = ProducerMessage(value = "test")
        assertTrue(message.headers.isEmpty())
    }

    // ProduceRequest tests

    @Test
    fun `ProduceRequest should accept valid batch`() {
        val messages = listOf(
            ProducerMessage(value = "msg1"),
            ProducerMessage(value = "msg2")
        )
        val request = ProduceRequest(topic = "test-topic", messages = messages)
        assertEquals("test-topic", request.topic)
        assertEquals(2, request.messages.size)
    }

    @Test
    fun `ProduceRequest should accept batch at max size`() {
        val messages = (1..ProduceRequest.MAX_BATCH_SIZE).map {
            ProducerMessage(value = "msg$it")
        }
        val request = ProduceRequest(topic = "test-topic", messages = messages)
        assertEquals(ProduceRequest.MAX_BATCH_SIZE, request.messages.size)
    }

    @Test
    fun `ProduceRequest should reject empty batch`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            ProduceRequest(topic = "test-topic", messages = emptyList())
        }
        assertEquals("Messages list cannot be empty", exception.message)
    }

    @Test
    fun `ProduceRequest should reject batch exceeding max size`() {
        val messages = (1..ProduceRequest.MAX_BATCH_SIZE + 1).map {
            ProducerMessage(value = "msg$it")
        }
        val exception = assertFailsWith<IllegalArgumentException> {
            ProduceRequest(topic = "test-topic", messages = messages)
        }
        assertTrue(exception.message!!.contains("Batch too large"))
        assertTrue(exception.message!!.contains("max: ${ProduceRequest.MAX_BATCH_SIZE}"))
    }

    // ProduceResponse tests

    @Test
    fun `ProduceResponse should accept valid response`() {
        val response = ProduceResponse(success = 10, failed = 2, errors = listOf("error1"))
        assertEquals(10, response.success)
        assertEquals(2, response.failed)
        assertEquals(1, response.errors.size)
    }

    @Test
    fun `ProduceResponse should accept empty errors list`() {
        val response = ProduceResponse(success = 10, failed = 0)
        assertTrue(response.errors.isEmpty())
    }

    // ConsumeRequest tests

    @Test
    fun `ConsumeRequest should accept valid request`() {
        val request = ConsumeRequest(
            topics = listOf("topic1", "topic2"),
            groupId = "test-group",
            timeout = 1000L,
            maxMessages = 100
        )
        assertEquals(2, request.topics.size)
        assertEquals("test-group", request.groupId)
        assertEquals(1000L, request.timeout)
        assertEquals(100, request.maxMessages)
    }

    @Test
    fun `ConsumeRequest should reject empty topics list`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            ConsumeRequest(
                topics = emptyList(),
                groupId = "test-group",
                timeout = 1000L,
                maxMessages = 100
            )
        }
        assertEquals("Topics list cannot be empty", exception.message)
    }

    @Test
    fun `ConsumeRequest should accept topics at max count`() {
        val topics = (1..ConsumeRequest.MAX_TOPICS).map { "topic$it" }
        val request = ConsumeRequest(
            topics = topics,
            groupId = "test-group",
            timeout = 1000L,
            maxMessages = 100
        )
        assertEquals(ConsumeRequest.MAX_TOPICS, request.topics.size)
    }

    @Test
    fun `ConsumeRequest should reject topics exceeding max count`() {
        val topics = (1..ConsumeRequest.MAX_TOPICS + 1).map { "topic$it" }
        val exception = assertFailsWith<IllegalArgumentException> {
            ConsumeRequest(
                topics = topics,
                groupId = "test-group",
                timeout = 1000L,
                maxMessages = 100
            )
        }
        assertTrue(exception.message!!.contains("Too many topics"))
        assertTrue(exception.message!!.contains("max: ${ConsumeRequest.MAX_TOPICS}"))
    }

    @Test
    fun `ConsumeRequest should reject zero maxMessages`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            ConsumeRequest(
                topics = listOf("topic1"),
                groupId = "test-group",
                timeout = 1000L,
                maxMessages = 0
            )
        }
        assertEquals("maxMessages must be positive", exception.message)
    }

    @Test
    fun `ConsumeRequest should reject negative maxMessages`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            ConsumeRequest(
                topics = listOf("topic1"),
                groupId = "test-group",
                timeout = 1000L,
                maxMessages = -1
            )
        }
        assertEquals("maxMessages must be positive", exception.message)
    }

    @Test
    fun `ConsumeRequest should accept maxMessages at limit`() {
        val request = ConsumeRequest(
            topics = listOf("topic1"),
            groupId = "test-group",
            timeout = 1000L,
            maxMessages = ConsumeRequest.MAX_MESSAGES_PER_POLL
        )
        assertEquals(ConsumeRequest.MAX_MESSAGES_PER_POLL, request.maxMessages)
    }

    @Test
    fun `ConsumeRequest should reject maxMessages exceeding limit`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            ConsumeRequest(
                topics = listOf("topic1"),
                groupId = "test-group",
                timeout = 1000L,
                maxMessages = ConsumeRequest.MAX_MESSAGES_PER_POLL + 1
            )
        }
        assertTrue(exception.message!!.contains("maxMessages too large"))
        assertTrue(exception.message!!.contains("max: ${ConsumeRequest.MAX_MESSAGES_PER_POLL}"))
    }

    @Test
    fun `ConsumeRequest should reject zero timeout`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            ConsumeRequest(
                topics = listOf("topic1"),
                groupId = "test-group",
                timeout = 0L,
                maxMessages = 100
            )
        }
        assertEquals("timeout must be positive", exception.message)
    }

    @Test
    fun `ConsumeRequest should reject negative timeout`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            ConsumeRequest(
                topics = listOf("topic1"),
                groupId = "test-group",
                timeout = -1L,
                maxMessages = 100
            )
        }
        assertEquals("timeout must be positive", exception.message)
    }

    @Test
    fun `ConsumeRequest should accept timeout at limit`() {
        val request = ConsumeRequest(
            topics = listOf("topic1"),
            groupId = "test-group",
            timeout = ConsumeRequest.MAX_TIMEOUT_MS,
            maxMessages = 100
        )
        assertEquals(ConsumeRequest.MAX_TIMEOUT_MS, request.timeout)
    }

    @Test
    fun `ConsumeRequest should reject timeout exceeding limit`() {
        val exception = assertFailsWith<IllegalArgumentException> {
            ConsumeRequest(
                topics = listOf("topic1"),
                groupId = "test-group",
                timeout = ConsumeRequest.MAX_TIMEOUT_MS + 1,
                maxMessages = 100
            )
        }
        assertTrue(exception.message!!.contains("timeout too large"))
        assertTrue(exception.message!!.contains("max: ${ConsumeRequest.MAX_TIMEOUT_MS} ms"))
    }

    // ConsumeResponse tests

    @Test
    fun `ConsumeResponse should accept valid response`() {
        val messages = listOf(
            KafkaMessage(
                topic = "test-topic",
                partition = 0,
                offset = 100L,
                timestamp = System.currentTimeMillis(),
                key = "key1",
                value = "value1"
            )
        )
        val response = ConsumeResponse(messages = messages, count = 1)
        assertEquals(1, response.count)
        assertEquals(1, response.messages.size)
    }

    @Test
    fun `ConsumeResponse should accept empty messages list`() {
        val response = ConsumeResponse(messages = emptyList(), count = 0)
        assertEquals(0, response.count)
        assertTrue(response.messages.isEmpty())
    }

    // KafkaMessage tests

    @Test
    fun `KafkaMessage should accept valid message`() {
        val message = KafkaMessage(
            topic = "test-topic",
            partition = 5,
            offset = 1234L,
            timestamp = System.currentTimeMillis(),
            key = "test-key",
            value = "test-value",
            headers = mapOf("h1" to "v1")
        )
        assertEquals("test-topic", message.topic)
        assertEquals(5, message.partition)
        assertEquals(1234L, message.offset)
        assertEquals("test-key", message.key)
        assertEquals("test-value", message.value)
        assertEquals("v1", message.headers["h1"])
    }

    @Test
    fun `KafkaMessage should accept null key`() {
        val message = KafkaMessage(
            topic = "test-topic",
            partition = 0,
            offset = 0L,
            timestamp = System.currentTimeMillis(),
            key = null,
            value = "test-value"
        )
        assertEquals(null, message.key)
    }

    // CommitRequest tests

    @Test
    fun `CommitRequest should accept valid request with offsets`() {
        val offsets = listOf(
            OffsetSpec(topic = "topic1", partition = 0, offset = 100L),
            OffsetSpec(topic = "topic1", partition = 1, offset = 200L)
        )
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("topic1"),
            offsets = offsets
        )
        assertEquals("test-group", request.groupId)
        assertEquals(1, request.topics.size)
        assertEquals(2, request.offsets.size)
    }

    @Test
    fun `CommitRequest should accept empty offsets for commit-all`() {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("topic1")
        )
        assertTrue(request.offsets.isEmpty())
    }

    // CommitResponse tests

    @Test
    fun `CommitResponse should accept success response`() {
        val response = CommitResponse(status = "success")
        assertEquals("success", response.status)
        assertEquals(null, response.error)
    }

    @Test
    fun `CommitResponse should accept error response`() {
        val response = CommitResponse(status = "failed", error = "Timeout error")
        assertEquals("failed", response.status)
        assertEquals("Timeout error", response.error)
    }

    // HealthRequest tests

    @Test
    fun `HealthRequest should use default timestamp`() {
        val request = HealthRequest()
        assertTrue(request.timestamp > 0)
    }

    @Test
    fun `HealthRequest should accept custom timestamp`() {
        val customTime = 123456789L
        val request = HealthRequest(timestamp = customTime)
        assertEquals(customTime, request.timestamp)
    }

    // HealthResponse tests

    @Test
    fun `HealthResponse should use default timestamp`() {
        val response = HealthResponse(status = "healthy", uptime = 60000L)
        assertTrue(response.timestamp > 0)
    }

    @Test
    fun `HealthResponse should accept custom timestamp`() {
        val customTime = 123456789L
        val response = HealthResponse(status = "healthy", uptime = 60000L, timestamp = customTime)
        assertEquals(customTime, response.timestamp)
    }

    // ErrorResponse tests

    @Test
    fun `ErrorResponse should accept valid error`() {
        val error = ErrorResponse(code = "INVALID_REQUEST", message = "Bad parameters")
        assertEquals("INVALID_REQUEST", error.code)
        assertEquals("Bad parameters", error.message)
    }

    // Admin operations tests

    @Test
    fun `ListTopicsRequest should use default includeInternal`() {
        val request = ListTopicsRequest()
        assertEquals(false, request.includeInternal)
    }

    @Test
    fun `ListTopicsRequest should accept custom includeInternal`() {
        val request = ListTopicsRequest(includeInternal = true)
        assertEquals(true, request.includeInternal)
    }

    @Test
    fun `DescribeTopicResponse should accept valid response`() {
        val partitionInfo = listOf(
            PartitionInfo(partition = 0, leader = 1, replicas = listOf(1, 2), isr = listOf(1, 2))
        )
        val response = DescribeTopicResponse(
            name = "test-topic",
            partitions = 3,
            replicationFactor = 2,
            configs = mapOf("cleanup.policy" to "delete"),
            partitionInfo = partitionInfo
        )
        assertEquals("test-topic", response.name)
        assertEquals(3, response.partitions)
        assertEquals(2, response.replicationFactor.toInt())
        assertEquals(1, response.partitionInfo.size)
    }

    @Test
    fun `ConsumerGroupListing should use default isSimpleConsumerGroup`() {
        val listing = ConsumerGroupListing(groupId = "test-group")
        assertEquals(false, listing.isSimpleConsumerGroup)
    }

    @Test
    fun `DescribeConsumerGroupResponse should accept valid response`() {
        val members = listOf(
            ConsumerGroupMember(
                memberId = "member-1",
                clientId = "client-1",
                host = "/192.168.1.1",
                assignment = listOf(
                    TopicPartitionAssignment(topic = "topic1", partitions = listOf(0, 1))
                )
            )
        )
        val response = DescribeConsumerGroupResponse(
            groupId = "test-group",
            state = "Stable",
            members = members,
            coordinator = "broker-1:9092"
        )
        assertEquals("test-group", response.groupId)
        assertEquals("Stable", response.state)
        assertEquals(1, response.members.size)
        assertEquals("broker-1:9092", response.coordinator)
    }
}
