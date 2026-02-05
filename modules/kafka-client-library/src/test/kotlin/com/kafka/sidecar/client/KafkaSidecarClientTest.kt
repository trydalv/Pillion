package com.kafka.sidecar.client

import com.kafka.sidecar.protocol.*
import io.mockk.*
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlin.test.*
import kotlin.time.Duration.Companion.milliseconds

class KafkaSidecarClientTest {

    private lateinit var mockPool: ConnectionPool
    private lateinit var mockConnection: TcpConnection
    private lateinit var client: KafkaSidecarClient

    @BeforeTest
    fun setup() {
        mockPool = mockk(relaxed = true)
        mockConnection = mockk(relaxed = true)

        // Create client using reflection to inject mock pool
        client = KafkaSidecarClient()
        val poolField = KafkaSidecarClient::class.java.getDeclaredField("connectionPool")
        poolField.isAccessible = true
        poolField.set(client, mockPool)

        // Default mock behavior
        coEvery { mockPool.acquire() } returns mockConnection
        every { mockPool.release(any()) } just Runs
        every { mockConnection.close() } just Runs
    }

    @AfterTest
    fun cleanup() {
        clearAllMocks()
    }

    // Produce tests

    @Test
    fun `produce should send ProduceRequest and return response`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(ProducerMessage(key = "key1", value = "value1"))
        )

        val expectedResponse = ProduceResponse(success = 1, failed = 0)

        mockSendReceive(MessageType.PRODUCE_REQUEST, request, MessageType.PRODUCE_RESPONSE, expectedResponse)

        val response = client.produce("test-topic", request.messages)

        assertEquals(1, response.success)
        assertEquals(0, response.failed)

        coVerify { mockPool.acquire() }
        coVerify { mockConnection.send(any()) }
        coVerify { mockConnection.receive() }
        verify { mockPool.release(mockConnection) }
    }

    @Test
    fun `produce single message should wrap in list`() = runTest {
        val expectedResponse = ProduceResponse(success = 1, failed = 0)

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.PRODUCE_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.produce("test-topic", "key1", "value1")

        assertEquals(1, response.success)
    }

    @Test
    fun `produce should throw on error response`() = runTest {
        val errorResponse = ErrorResponse(code = "INVALID_TOPIC", message = "Topic does not exist")

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns Message(
            type = MessageType.ERROR_RESPONSE.value,
            requestId = 1,
            payload = Serialization.serialize(errorResponse)
        )

        val exception = assertFailsWith<KafkaSidecarException> {
            client.produce("test-topic", listOf(ProducerMessage(value = "test")))
        }

        assertTrue(exception.message!!.contains("INVALID_TOPIC"))
        assertTrue(exception.message!!.contains("Topic does not exist"))
    }

    @Test
    fun `produce should close connection on send error`() = runTest {
        coEvery { mockConnection.send(any()) } throws RuntimeException("Network error")

        assertFailsWith<RuntimeException> {
            client.produce("test-topic", listOf(ProducerMessage(value = "test")))
        }

        verify { mockConnection.close() }
        verify { mockPool.release(mockConnection) }
    }

    // Consume tests

    @Test
    fun `consume should send ConsumeRequest and return response`() = runTest {
        val expectedResponse = ConsumeResponse(
            messages = listOf(
                KafkaMessage(
                    topic = "test-topic",
                    partition = 0,
                    offset = 100,
                    timestamp = 123456789,
                    key = "key1",
                    value = "value1"
                )
            ),
            count = 1
        )

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.CONSUME_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.consume(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 5000,
            maxMessages = 100
        )

        assertEquals(1, response.count)
        assertEquals(1, response.messages.size)
        assertEquals("key1", response.messages[0].key)
    }

    @Test
    fun `consume should handle empty response`() = runTest {
        val expectedResponse = ConsumeResponse(messages = emptyList(), count = 0)

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.CONSUME_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.consume(
            topics = listOf("test-topic"),
            groupId = "test-group"
        )

        assertEquals(0, response.count)
        assertTrue(response.messages.isEmpty())
    }

    @Test
    fun `consumeFlow should emit messages from multiple polls`() = runTest {
        var pollCount = 0

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } answers {
            pollCount++
            when (pollCount) {
                1 -> createMessage(
                    MessageType.CONSUME_RESPONSE,
                    1,
                    ConsumeResponse(
                        messages = listOf(
                            KafkaMessage("topic1", 0, 0, 0, null, "msg1")
                        ),
                        count = 1
                    )
                )
                2 -> createMessage(
                    MessageType.CONSUME_RESPONSE,
                    2,
                    ConsumeResponse(
                        messages = listOf(
                            KafkaMessage("topic1", 0, 1, 0, null, "msg2")
                        ),
                        count = 1
                    )
                )
                else -> createMessage(
                    MessageType.CONSUME_RESPONSE,
                    3,
                    ConsumeResponse(messages = emptyList(), count = 0)
                )
            }
        }

        val messages = client.consumeFlow(
            topics = listOf("topic1"),
            groupId = "test-group",
            pollInterval = 10.milliseconds
        ).take(2).toList()

        assertEquals(2, messages.size)
        assertEquals("msg1", messages[0].value)
        assertEquals("msg2", messages[1].value)
    }

    // Commit tests

    @Test
    fun `commit should send CommitRequest and return response`() = runTest {
        val expectedResponse = CommitResponse(status = "success")

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.COMMIT_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.commit(
            groupId = "test-group",
            topics = listOf("test-topic")
        )

        assertEquals("success", response.status)
    }

    @Test
    fun `commit should support specific offsets`() = runTest {
        val expectedResponse = CommitResponse(status = "success")

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.COMMIT_RESPONSE,
            1,
            expectedResponse
        )

        val offsets = listOf(
            OffsetSpec(topic = "test-topic", partition = 0, offset = 100)
        )

        val response = client.commit(
            groupId = "test-group",
            topics = listOf("test-topic"),
            offsets = offsets
        )

        assertEquals("success", response.status)
    }

    // Health tests

    @Test
    fun `health should send HealthRequest and return response`() = runTest {
        val expectedResponse = HealthResponse(status = "healthy", uptime = 60000)

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.HEALTH_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.health()

        assertEquals("healthy", response.status)
        assertEquals(60000, response.uptime)
    }

    // Admin operations tests

    @Test
    fun `listTopics should return topic list`() = runTest {
        val expectedResponse = ListTopicsResponse(topics = listOf("topic1", "topic2", "topic3"))

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.LIST_TOPICS_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.listTopics()

        assertEquals(3, response.topics.size)
        assertTrue(response.topics.contains("topic1"))
    }

    @Test
    fun `describeTopic should return topic details`() = runTest {
        val expectedResponse = DescribeTopicResponse(
            name = "test-topic",
            partitions = 3,
            replicationFactor = 2,
            configs = mapOf("cleanup.policy" to "delete")
        )

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.DESCRIBE_TOPIC_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.describeTopic("test-topic")

        assertEquals("test-topic", response.name)
        assertEquals(3, response.partitions)
        assertEquals(2, response.replicationFactor.toInt())
    }

    @Test
    fun `listConsumerGroups should return group list`() = runTest {
        val expectedResponse = ListConsumerGroupsResponse(
            groups = listOf(
                ConsumerGroupListing(groupId = "group1"),
                ConsumerGroupListing(groupId = "group2")
            )
        )

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.LIST_CONSUMER_GROUPS_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.listConsumerGroups()

        assertEquals(2, response.groups.size)
        assertEquals("group1", response.groups[0].groupId)
    }

    @Test
    fun `describeConsumerGroup should return group details`() = runTest {
        val expectedResponse = DescribeConsumerGroupResponse(
            groupId = "test-group",
            state = "Stable",
            members = listOf(
                ConsumerGroupMember(
                    memberId = "member-1",
                    clientId = "client-1",
                    host = "/192.168.1.1",
                    assignment = emptyList()
                )
            ),
            coordinator = "broker-1:9092"
        )

        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.DESCRIBE_CONSUMER_GROUP_RESPONSE,
            1,
            expectedResponse
        )

        val response = client.describeConsumerGroup("test-group")

        assertEquals("test-group", response.groupId)
        assertEquals("Stable", response.state)
        assertEquals(1, response.members.size)
    }

    // Pool statistics test

    @Test
    fun `getPoolStats should return pool statistics`() = runTest {
        val expectedStats = PoolStats(available = 5, active = 2, max = 10, created = 7)

        every { mockPool.getStats() } returns expectedStats

        val stats = client.getPoolStats()

        assertEquals(5, stats.available)
        assertEquals(2, stats.active)
        assertEquals(10, stats.max)
        assertEquals(7, stats.created)
    }

    // BatchingProducer creation test

    @Test
    fun `createBatchingProducer should return BatchingProducer instance`() = runTest {
        val producer = client.createBatchingProducer(maxBatchSize = 50, maxBatchTime = 50.milliseconds)

        assertNotNull(producer)
        producer.close()
    }

    // Close test

    @Test
    fun `close should close connection pool`() = runTest {
        every { mockPool.close() } just Runs

        client.close()

        verify { mockPool.close() }
    }

    // Request ID generation test

    @Test
    fun `should generate unique request IDs`() = runTest {
        val requestIds = mutableSetOf<Int>()

        coEvery { mockConnection.send(any()) } answers {
            val message = firstArg<Message>()
            requestIds.add(message.requestId)
        }
        coEvery { mockConnection.receive() } returns createMessage(
            MessageType.HEALTH_RESPONSE,
            1,
            HealthResponse("healthy", 0)
        )

        repeat(10) {
            client.health()
        }

        assertEquals(10, requestIds.size) // All unique
    }

    // Helper functions

    private inline fun <reified Req : Any, reified Res : Any> mockSendReceive(
        requestType: MessageType,
        request: Req,
        responseType: MessageType,
        response: Res
    ) {
        coEvery { mockConnection.send(any()) } just Runs
        coEvery { mockConnection.receive() } returns createMessage(responseType, 1, response)
    }

    private inline fun <reified T : Any> createMessage(
        type: MessageType,
        requestId: Int,
        payload: T
    ): Message {
        return Message(
            type = type.value,
            requestId = requestId,
            payload = Serialization.serialize(payload)
        )
    }
}
