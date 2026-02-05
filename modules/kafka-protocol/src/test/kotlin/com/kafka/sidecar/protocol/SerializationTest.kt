package com.kafka.sidecar.protocol

import kotlinx.serialization.InternalSerializationApi
import kotlinx.serialization.serializer
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertContentEquals
import kotlin.test.assertTrue

class SerializationTest {

    // Message serialization tests

    @Test
    fun `serialize and deserialize Message`() {
        val message = Message(
            version = 0x01,
            type = MessageType.PRODUCE_REQUEST.value,
            requestId = 12345,
            compression = CompressionType.NONE.value,
            payload = byteArrayOf(1, 2, 3, 4, 5)
        )

        val bytes = Serialization.serialize(message)
        val deserialized = Serialization.deserialize<Message>(bytes)

        assertEquals(message, deserialized)
    }

    // ProduceRequest/Response serialization tests

    @Test
    fun `serialize and deserialize ProduceRequest`() {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProducerMessage(key = "key1", value = "value1", headers = mapOf("h1" to "v1")),
                ProducerMessage(key = null, value = "value2", headers = emptyMap())
            )
        )

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<ProduceRequest>(bytes)

        assertEquals(request, deserialized)
        assertEquals(2, deserialized.messages.size)
        assertEquals("key1", deserialized.messages[0].key)
        assertEquals(null, deserialized.messages[1].key)
    }

    @Test
    fun `serialize and deserialize ProduceResponse`() {
        val response = ProduceResponse(
            success = 10,
            failed = 2,
            errors = listOf("error1", "error2")
        )

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<ProduceResponse>(bytes)

        assertEquals(response, deserialized)
    }

    @Test
    fun `serialize ProduceRequest with large batch`() {
        val messages = (1..1000).map {
            ProducerMessage(key = "key$it", value = "value$it")
        }
        val request = ProduceRequest(topic = "large-topic", messages = messages)

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<ProduceRequest>(bytes)

        assertEquals(1000, deserialized.messages.size)
        assertEquals("key1", deserialized.messages[0].key)
        assertEquals("value1000", deserialized.messages[999].value)
    }

    // ConsumeRequest/Response serialization tests

    @Test
    fun `serialize and deserialize ConsumeRequest`() {
        val request = ConsumeRequest(
            topics = listOf("topic1", "topic2", "topic3"),
            groupId = "test-group",
            timeout = 5000L,
            maxMessages = 100
        )

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<ConsumeRequest>(bytes)

        assertEquals(request, deserialized)
        assertEquals(3, deserialized.topics.size)
    }

    @Test
    fun `serialize and deserialize ConsumeResponse`() {
        val response = ConsumeResponse(
            messages = listOf(
                KafkaMessage(
                    topic = "topic1",
                    partition = 0,
                    offset = 100L,
                    timestamp = 123456789L,
                    key = "key1",
                    value = "value1",
                    headers = mapOf("h1" to "v1")
                ),
                KafkaMessage(
                    topic = "topic2",
                    partition = 5,
                    offset = 200L,
                    timestamp = 987654321L,
                    key = null,
                    value = "value2",
                    headers = emptyMap()
                )
            ),
            count = 2
        )

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<ConsumeResponse>(bytes)

        assertEquals(response, deserialized)
        assertEquals(2, deserialized.messages.size)
        assertEquals("key1", deserialized.messages[0].key)
        assertEquals(null, deserialized.messages[1].key)
    }

    @Test
    fun `serialize ConsumeResponse with empty messages`() {
        val response = ConsumeResponse(messages = emptyList(), count = 0)

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<ConsumeResponse>(bytes)

        assertEquals(response, deserialized)
        assertTrue(deserialized.messages.isEmpty())
    }

    // CommitRequest/Response serialization tests

    @Test
    fun `serialize and deserialize CommitRequest with offsets`() {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("topic1", "topic2"),
            offsets = listOf(
                OffsetSpec(topic = "topic1", partition = 0, offset = 100L),
                OffsetSpec(topic = "topic1", partition = 1, offset = 200L)
            )
        )

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<CommitRequest>(bytes)

        assertEquals(request, deserialized)
        assertEquals(2, deserialized.offsets.size)
    }

    @Test
    fun `serialize and deserialize CommitRequest without offsets`() {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("topic1")
        )

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<CommitRequest>(bytes)

        assertEquals(request, deserialized)
        assertTrue(deserialized.offsets.isEmpty())
    }

    @Test
    fun `serialize and deserialize CommitResponse`() {
        val response = CommitResponse(status = "success", error = null)

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<CommitResponse>(bytes)

        assertEquals(response, deserialized)
    }

    // HealthRequest/Response serialization tests

    @Test
    fun `serialize and deserialize HealthRequest`() {
        val request = HealthRequest(timestamp = 123456789L)

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<HealthRequest>(bytes)

        assertEquals(request, deserialized)
    }

    @Test
    fun `serialize and deserialize HealthResponse`() {
        val response = HealthResponse(
            status = "healthy",
            uptime = 60000L,
            timestamp = 123456789L
        )

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<HealthResponse>(bytes)

        assertEquals(response, deserialized)
    }

    // ErrorResponse serialization tests

    @Test
    fun `serialize and deserialize ErrorResponse`() {
        val error = ErrorResponse(
            code = "INVALID_REQUEST",
            message = "The request was malformed"
        )

        val bytes = Serialization.serialize(error)
        val deserialized = Serialization.deserialize<ErrorResponse>(bytes)

        assertEquals(error, deserialized)
    }

    // Admin operations serialization tests

    @Test
    fun `serialize and deserialize ListTopicsRequest`() {
        val request = ListTopicsRequest(includeInternal = true)

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<ListTopicsRequest>(bytes)

        assertEquals(request, deserialized)
    }

    @Test
    fun `serialize and deserialize ListTopicsResponse`() {
        val response = ListTopicsResponse(
            topics = listOf("topic1", "topic2", "topic3")
        )

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<ListTopicsResponse>(bytes)

        assertEquals(response, deserialized)
        assertEquals(3, deserialized.topics.size)
    }

    @Test
    fun `serialize and deserialize DescribeTopicRequest`() {
        val request = DescribeTopicRequest(name = "test-topic")

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<DescribeTopicRequest>(bytes)

        assertEquals(request, deserialized)
    }

    @Test
    fun `serialize and deserialize DescribeTopicResponse`() {
        val response = DescribeTopicResponse(
            name = "test-topic",
            partitions = 3,
            replicationFactor = 2,
            configs = mapOf("cleanup.policy" to "delete", "retention.ms" to "86400000"),
            partitionInfo = listOf(
                PartitionInfo(partition = 0, leader = 1, replicas = listOf(1, 2), isr = listOf(1, 2)),
                PartitionInfo(partition = 1, leader = 2, replicas = listOf(2, 3), isr = listOf(2, 3))
            )
        )

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<DescribeTopicResponse>(bytes)

        assertEquals(response, deserialized)
        assertEquals(2, deserialized.partitionInfo.size)
        assertEquals(2, deserialized.configs.size)
    }

    @Test
    fun `serialize and deserialize ListConsumerGroupsRequest`() {
        val request = ListConsumerGroupsRequest()

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<ListConsumerGroupsRequest>(bytes)

        assertEquals(request, deserialized)
    }

    @Test
    fun `serialize and deserialize ListConsumerGroupsResponse`() {
        val response = ListConsumerGroupsResponse(
            groups = listOf(
                ConsumerGroupListing(groupId = "group1", isSimpleConsumerGroup = false),
                ConsumerGroupListing(groupId = "group2", isSimpleConsumerGroup = true)
            )
        )

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<ListConsumerGroupsResponse>(bytes)

        assertEquals(response, deserialized)
        assertEquals(2, deserialized.groups.size)
    }

    @Test
    fun `serialize and deserialize DescribeConsumerGroupRequest`() {
        val request = DescribeConsumerGroupRequest(groupId = "test-group")

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<DescribeConsumerGroupRequest>(bytes)

        assertEquals(request, deserialized)
    }

    @Test
    fun `serialize and deserialize DescribeConsumerGroupResponse`() {
        val response = DescribeConsumerGroupResponse(
            groupId = "test-group",
            state = "Stable",
            members = listOf(
                ConsumerGroupMember(
                    memberId = "member-1",
                    clientId = "client-1",
                    host = "/192.168.1.1",
                    assignment = listOf(
                        TopicPartitionAssignment(topic = "topic1", partitions = listOf(0, 1, 2)),
                        TopicPartitionAssignment(topic = "topic2", partitions = listOf(0))
                    )
                )
            ),
            coordinator = "broker-1:9092"
        )

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<DescribeConsumerGroupResponse>(bytes)

        assertEquals(response, deserialized)
        assertEquals(1, deserialized.members.size)
        assertEquals(2, deserialized.members[0].assignment.size)
    }

    // Explicit serializer tests

    @OptIn(InternalSerializationApi::class)
    @Test
    fun `serialize with explicit serializer`() {
        val request = HealthRequest(timestamp = 123456789L)
        val serializer = HealthRequest::class.serializer()

        val bytes = Serialization.serialize(serializer, request)
        val deserialized = Serialization.deserialize(serializer, bytes)

        assertEquals(request, deserialized)
    }

    @OptIn(InternalSerializationApi::class)
    @Test
    fun `serializerForClass should return correct serializer`() {
        val serializer = Serialization.serializerForClass(HealthRequest::class)
        val request = HealthRequest(timestamp = 123456789L)

        val bytes = Serialization.serialize(serializer, request)
        val deserialized = Serialization.deserialize(serializer, bytes)

        assertEquals(request, deserialized)
    }

    // ProtoBuf binary format tests

    @Test
    fun `ProtoBuf should produce compact binary encoding`() {
        val request = HealthRequest(timestamp = 123456789L)

        val bytes = Serialization.serialize(request)

        // ProtoBuf should be compact (much smaller than JSON)
        // A JSON representation would be ~30 bytes: {"timestamp":123456789}
        // ProtoBuf should be ~10 bytes or less
        assertTrue(bytes.size < 20, "ProtoBuf encoding should be compact, got ${bytes.size} bytes")
    }

    @Test
    fun `ProtoBuf encoding should be deterministic`() {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProducerMessage(key = "key1", value = "value1")
            )
        )

        val bytes1 = Serialization.serialize(request)
        val bytes2 = Serialization.serialize(request)

        assertContentEquals(bytes1, bytes2, "Same object should produce identical bytes")
    }

    @Test
    fun `ProtoBuf should handle UTF-8 strings correctly`() {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProducerMessage(
                    key = "键",
                    value = "Hello 世界 🌍",
                    headers = mapOf("日本語" to "こんにちは")
                )
            )
        )

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<ProduceRequest>(bytes)

        assertEquals("键", deserialized.messages[0].key)
        assertEquals("Hello 世界 🌍", deserialized.messages[0].value)
        assertEquals("こんにちは", deserialized.messages[0].headers["日本語"])
    }

    @Test
    fun `ProtoBuf should handle empty collections`() {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProducerMessage(value = "test", headers = emptyMap())
            )
        )

        val bytes = Serialization.serialize(request)
        val deserialized = Serialization.deserialize<ProduceRequest>(bytes)

        assertTrue(deserialized.messages[0].headers.isEmpty())
    }

    @Test
    fun `ProtoBuf should handle nested structures`() {
        val response = DescribeConsumerGroupResponse(
            groupId = "test-group",
            state = "Stable",
            members = listOf(
                ConsumerGroupMember(
                    memberId = "member-1",
                    clientId = "client-1",
                    host = "/192.168.1.1",
                    assignment = listOf(
                        TopicPartitionAssignment(topic = "topic1", partitions = listOf(0, 1, 2)),
                        TopicPartitionAssignment(topic = "topic2", partitions = listOf(0, 1))
                    )
                ),
                ConsumerGroupMember(
                    memberId = "member-2",
                    clientId = "client-2",
                    host = "/192.168.1.2",
                    assignment = listOf(
                        TopicPartitionAssignment(topic = "topic1", partitions = listOf(3, 4))
                    )
                )
            ),
            coordinator = "broker-1:9092"
        )

        val bytes = Serialization.serialize(response)
        val deserialized = Serialization.deserialize<DescribeConsumerGroupResponse>(bytes)

        assertEquals(response, deserialized)
        assertEquals(2, deserialized.members.size)
        assertEquals(2, deserialized.members[0].assignment.size)
        assertEquals(1, deserialized.members[1].assignment.size)
    }
}
