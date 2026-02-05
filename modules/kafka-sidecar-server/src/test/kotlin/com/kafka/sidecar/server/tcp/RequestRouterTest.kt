package com.kafka.sidecar.server.tcp

import com.kafka.sidecar.protocol.*
import com.kafka.sidecar.server.handlers.*
import io.mockk.*
import kotlinx.coroutines.test.runTest
import kotlin.test.*

class RequestRouterTest {

    private lateinit var mockProduceHandler: ProduceHandler
    private lateinit var mockConsumeHandler: ConsumeHandler
    private lateinit var mockCommitHandler: CommitHandler
    private lateinit var mockTopicAdminHandler: TopicAdminHandler
    private lateinit var mockConsumerGroupAdminHandler: ConsumerGroupAdminHandler
    private lateinit var router: RequestRouter

    @BeforeTest
    fun setup() {
        mockProduceHandler = mockk()
        mockConsumeHandler = mockk()
        mockCommitHandler = mockk()
        mockTopicAdminHandler = mockk()
        mockConsumerGroupAdminHandler = mockk()

        router = RequestRouter(
            produceHandler = mockProduceHandler,
            consumeHandler = mockConsumeHandler,
            commitHandler = mockCommitHandler,
            topicAdminHandler = mockTopicAdminHandler,
            consumerGroupAdminHandler = mockConsumerGroupAdminHandler
        )
    }

    @AfterTest
    fun cleanup() {
        clearAllMocks()
    }

    // Produce routing tests

    @Test
    fun `route should handle PRODUCE_REQUEST`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(ProducerMessage(value = "test"))
        )
        val expectedResponse = ProduceResponse(success = 1, failed = 0)

        coEvery { mockProduceHandler.handle(any()) } returns expectedResponse

        val message = createMessage(MessageType.PRODUCE_REQUEST, 1, request)
        val response = router.route(message)

        assertEquals(MessageType.PRODUCE_RESPONSE.value, response.type)
        assertEquals(1, response.requestId)

        val deserializedResponse = Serialization.deserialize<ProduceResponse>(response.payload)
        assertEquals(1, deserializedResponse.success)

        coVerify { mockProduceHandler.handle(any()) }
    }

    // Consume routing tests

    @Test
    fun `route should handle CONSUME_REQUEST`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 5000,
            maxMessages = 100
        )
        val expectedResponse = ConsumeResponse(messages = emptyList(), count = 0)

        coEvery { mockConsumeHandler.handle(any()) } returns expectedResponse

        val message = createMessage(MessageType.CONSUME_REQUEST, 2, request)
        val response = router.route(message)

        assertEquals(MessageType.CONSUME_RESPONSE.value, response.type)
        assertEquals(2, response.requestId)

        coVerify { mockConsumeHandler.handle(any()) }
    }

    // Commit routing tests

    @Test
    fun `route should handle COMMIT_REQUEST`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("test-topic")
        )
        val expectedResponse = CommitResponse(status = "success")

        coEvery { mockCommitHandler.handle(any()) } returns expectedResponse

        val message = createMessage(MessageType.COMMIT_REQUEST, 3, request)
        val response = router.route(message)

        assertEquals(MessageType.COMMIT_RESPONSE.value, response.type)
        assertEquals(3, response.requestId)

        val deserializedResponse = Serialization.deserialize<CommitResponse>(response.payload)
        assertEquals("success", deserializedResponse.status)

        coVerify { mockCommitHandler.handle(any()) }
    }

    // Health routing tests

    @Test
    fun `route should handle HEALTH_REQUEST`() = runTest {
        val request = HealthRequest()

        val message = createMessage(MessageType.HEALTH_REQUEST, 4, request)
        val response = router.route(message)

        assertEquals(MessageType.HEALTH_RESPONSE.value, response.type)
        assertEquals(4, response.requestId)

        val deserializedResponse = Serialization.deserialize<HealthResponse>(response.payload)
        assertEquals("UP", deserializedResponse.status)
        assertTrue(deserializedResponse.uptime >= 0)
    }

    // Topic admin routing tests

    @Test
    fun `route should handle LIST_TOPICS_REQUEST`() = runTest {
        val request = ListTopicsRequest(includeInternal = false)
        val expectedResponse = ListTopicsResponse(topics = listOf("topic1", "topic2"))

        coEvery { mockTopicAdminHandler.handle(request) } returns expectedResponse

        val message = createMessage(MessageType.LIST_TOPICS_REQUEST, 5, request)
        val response = router.route(message)

        assertEquals(MessageType.LIST_TOPICS_RESPONSE.value, response.type)
        assertEquals(5, response.requestId)

        val deserializedResponse = Serialization.deserialize<ListTopicsResponse>(response.payload)
        assertEquals(2, deserializedResponse.topics.size)

        coVerify { mockTopicAdminHandler.handle(request) }
    }

    @Test
    fun `route should handle DESCRIBE_TOPIC_REQUEST`() = runTest {
        val request = DescribeTopicRequest(name = "test-topic")
        val expectedResponse = DescribeTopicResponse(
            name = "test-topic",
            partitions = 3,
            replicationFactor = 2
        )

        coEvery { mockTopicAdminHandler.handle(request) } returns expectedResponse

        val message = createMessage(MessageType.DESCRIBE_TOPIC_REQUEST, 6, request)
        val response = router.route(message)

        assertEquals(MessageType.DESCRIBE_TOPIC_RESPONSE.value, response.type)
        assertEquals(6, response.requestId)

        coVerify { mockTopicAdminHandler.handle(request) }
    }

    // Consumer group admin routing tests

    @Test
    fun `route should handle LIST_CONSUMER_GROUPS_REQUEST`() = runTest {
        val request = ListConsumerGroupsRequest()
        val expectedResponse = ListConsumerGroupsResponse(
            groups = listOf(ConsumerGroupListing(groupId = "group1"))
        )

        coEvery { mockConsumerGroupAdminHandler.handle(request) } returns expectedResponse

        val message = createMessage(MessageType.LIST_CONSUMER_GROUPS_REQUEST, 7, request)
        val response = router.route(message)

        assertEquals(MessageType.LIST_CONSUMER_GROUPS_RESPONSE.value, response.type)
        assertEquals(7, response.requestId)

        coVerify { mockConsumerGroupAdminHandler.handle(request) }
    }

    @Test
    fun `route should handle DESCRIBE_CONSUMER_GROUP_REQUEST`() = runTest {
        val request = DescribeConsumerGroupRequest(groupId = "test-group")
        val expectedResponse = DescribeConsumerGroupResponse(
            groupId = "test-group",
            state = "Stable",
            members = emptyList(),
            coordinator = "broker-1:9092"
        )

        coEvery { mockConsumerGroupAdminHandler.handle(request) } returns expectedResponse

        val message = createMessage(MessageType.DESCRIBE_CONSUMER_GROUP_REQUEST, 8, request)
        val response = router.route(message)

        assertEquals(MessageType.DESCRIBE_CONSUMER_GROUP_RESPONSE.value, response.type)
        assertEquals(8, response.requestId)

        coVerify { mockConsumerGroupAdminHandler.handle(request) }
    }

    // Error handling tests

    @Test
    fun `route should return ERROR_RESPONSE for unsupported message type`() = runTest {
        val request = HealthRequest()

        // Use a response type as request (unsupported)
        val message = createMessage(MessageType.PRODUCE_RESPONSE, 10, request)
        val response = router.route(message)

        assertEquals(MessageType.ERROR_RESPONSE.value, response.type)
        assertEquals(10, response.requestId)

        val errorResponse = Serialization.deserialize<ErrorResponse>(response.payload)
        assertEquals("UNSUPPORTED_MESSAGE_TYPE", errorResponse.code)
        assertTrue(errorResponse.message.contains("Unsupported message type"))
    }

    @Test
    fun `route should return ERROR_RESPONSE for unknown message type byte`() = runTest {
        val message = Message(
            type = 0x99.toByte(), // Invalid type
            requestId = 11,
            payload = byteArrayOf()
        )

        val response = router.route(message)

        assertEquals(MessageType.ERROR_RESPONSE.value, response.type)
        assertEquals(11, response.requestId)

        val errorResponse = Serialization.deserialize<ErrorResponse>(response.payload)
        assertEquals("UNKNOWN_MESSAGE_TYPE", errorResponse.code)
        assertTrue(errorResponse.message.contains("Unknown message type byte"))
    }

    @Test
    fun `route should return ERROR_RESPONSE on handler exception`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(ProducerMessage(value = "test"))
        )

        coEvery { mockProduceHandler.handle(any()) } throws RuntimeException("Handler failed")

        val message = createMessage(MessageType.PRODUCE_REQUEST, 12, request)
        val response = router.route(message)

        assertEquals(MessageType.ERROR_RESPONSE.value, response.type)
        assertEquals(12, response.requestId)

        val errorResponse = Serialization.deserialize<ErrorResponse>(response.payload)
        assertEquals("INTERNAL_ERROR", errorResponse.code)
        assertEquals("Handler failed", errorResponse.message)
    }

    @Test
    fun `route should preserve requestId in all responses`() = runTest {
        val requests = listOf(
            Triple(MessageType.HEALTH_REQUEST, 100, HealthRequest()),
            Triple(MessageType.HEALTH_REQUEST, 200, HealthRequest()),
            Triple(MessageType.HEALTH_REQUEST, 999, HealthRequest())
        )

        requests.forEach { (type, requestId, request) ->
            val message = createMessage(type, requestId, request)
            val response = router.route(message)
            assertEquals(requestId, response.requestId)
        }
    }

    // createErrorResponse tests

    @Test
    fun `createErrorResponse should create proper error message`() {
        val errorMessage = router.createErrorResponse(42, "TEST_ERROR", "Test error message")

        assertEquals(MessageType.ERROR_RESPONSE.value, errorMessage.type)
        assertEquals(42, errorMessage.requestId)

        val error = Serialization.deserialize<ErrorResponse>(errorMessage.payload)
        assertEquals("TEST_ERROR", error.code)
        assertEquals("Test error message", error.message)
    }

    @Test
    fun `createErrorResponse should handle empty error message`() {
        val errorMessage = router.createErrorResponse(1, "ERROR_CODE", "")

        val error = Serialization.deserialize<ErrorResponse>(errorMessage.payload)
        assertEquals("ERROR_CODE", error.code)
        assertEquals("", error.message)
    }

    // Integration tests

    @Test
    fun `should route multiple requests correctly`() = runTest {
        coEvery { mockProduceHandler.handle(any()) } returns ProduceResponse(1, 0)
        coEvery { mockConsumeHandler.handle(any()) } returns ConsumeResponse(emptyList(), 0)
        coEvery { mockCommitHandler.handle(any()) } returns CommitResponse("success")

        val produceMsg = createMessage(
            MessageType.PRODUCE_REQUEST,
            1,
            ProduceRequest("topic", listOf(ProducerMessage(value = "test")))
        )
        val consumeMsg = createMessage(
            MessageType.CONSUME_REQUEST,
            2,
            ConsumeRequest(listOf("topic"), "group", 5000, 100)
        )
        val commitMsg = createMessage(
            MessageType.COMMIT_REQUEST,
            3,
            CommitRequest("group", listOf("topic"))
        )
        val healthMsg = createMessage(MessageType.HEALTH_REQUEST, 4, HealthRequest())

        val produceResp = router.route(produceMsg)
        val consumeResp = router.route(consumeMsg)
        val commitResp = router.route(commitMsg)
        val healthResp = router.route(healthMsg)

        assertEquals(MessageType.PRODUCE_RESPONSE.value, produceResp.type)
        assertEquals(MessageType.CONSUME_RESPONSE.value, consumeResp.type)
        assertEquals(MessageType.COMMIT_RESPONSE.value, commitResp.type)
        assertEquals(MessageType.HEALTH_RESPONSE.value, healthResp.type)

        coVerify { mockProduceHandler.handle(any()) }
        coVerify { mockConsumeHandler.handle(any()) }
        coVerify { mockCommitHandler.handle(any()) }
    }

    // Helper function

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
