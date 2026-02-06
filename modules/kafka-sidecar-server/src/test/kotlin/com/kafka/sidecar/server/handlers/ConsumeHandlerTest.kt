package com.kafka.sidecar.server.handlers

import com.kafka.sidecar.protocol.ConsumeRequest
import com.kafka.sidecar.server.consumer.ConsumerManager
import com.kafka.sidecar.server.consumer.KafkaConsumer
import com.kafka.sidecar.server.consumer.KafkaRecord
import io.mockk.*
import kotlinx.coroutines.test.runTest
import java.time.Duration
import kotlin.test.*

class ConsumeHandlerTest {

    private lateinit var mockConsumerManager: ConsumerManager<String, String>
    private lateinit var mockKafkaConsumer: KafkaConsumer<String, String>
    private lateinit var handler: ConsumeHandler

    @BeforeTest
    fun setup() {
        mockConsumerManager = mockk()
        mockKafkaConsumer = mockk()
        handler = ConsumeHandler(mockConsumerManager)
    }

    @AfterTest
    fun cleanup() {
        clearAllMocks()
    }

    @Test
    fun `handle should consume messages and return response`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 1000,
            maxMessages = 10
        )

        val records = listOf(
            KafkaRecord(
                topic = "test-topic",
                partition = 0,
                offset = 100L,
                timestamp = System.currentTimeMillis(),
                key = "key1",
                value = "value1",
                headers = emptyMap()
            ),
            KafkaRecord(
                topic = "test-topic",
                partition = 0,
                offset = 101L,
                timestamp = System.currentTimeMillis(),
                key = "key2",
                value = "value2",
                headers = emptyMap()
            )
        )

        coEvery { mockConsumerManager.getConsumer("test-group") } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns records

        val response = handler.handle(request)

        assertEquals(2, response.count)
        assertEquals(2, response.messages.size)
        assertEquals("test-topic", response.messages[0].topic)
        assertEquals("key1", response.messages[0].key)
        assertEquals("value1", response.messages[0].value)

        coVerify {
            mockConsumerManager.getConsumer("test-group")
            mockKafkaConsumer.consumeBatch(
                topics = listOf("test-topic"),
                pollTimeout = Duration.ofMillis(1000),
                maxRecords = 10
            )
        }
    }

    @Test
    fun `handle should convert consumer records to protocol messages`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 500,
            maxMessages = 5
        )

        val timestamp = System.currentTimeMillis()
        val records = listOf(
            KafkaRecord(
                topic = "test-topic",
                partition = 2,
                offset = 200L,
                timestamp = timestamp,
                key = "testKey",
                value = "testValue",
                headers = mapOf("header1" to "value1", "header2" to "value2")
            )
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns records

        val response = handler.handle(request)

        assertEquals(1, response.count)
        val message = response.messages[0]
        assertEquals("test-topic", message.topic)
        assertEquals(2, message.partition)
        assertEquals(200L, message.offset)
        assertEquals(timestamp, message.timestamp)
        assertEquals("testKey", message.key)
        assertEquals("testValue", message.value)
        assertEquals(2, message.headers.size)
        assertEquals("value1", message.headers["header1"])
        assertEquals("value2", message.headers["header2"])
    }

    @Test
    fun `handle should handle multiple topics`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("topic1", "topic2", "topic3"),
            groupId = "multi-topic-group",
            timeout = 1000,
            maxMessages = 100
        )

        val records = listOf(
            KafkaRecord(
                topic = "topic1",
                partition = 0,
                offset = 10L,
                timestamp = System.currentTimeMillis(),
                key = "key1",
                value = "value1",
                headers = emptyMap()
            ),
            KafkaRecord(
                topic = "topic2",
                partition = 1,
                offset = 20L,
                timestamp = System.currentTimeMillis(),
                key = "key2",
                value = "value2",
                headers = emptyMap()
            )
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns records

        val response = handler.handle(request)

        assertEquals(2, response.count)
        coVerify {
            mockKafkaConsumer.consumeBatch(
                topics = listOf("topic1", "topic2", "topic3"),
                pollTimeout = any(),
                maxRecords = any()
            )
        }
    }

    @Test
    fun `handle should respect maxMessages limit`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 1000,
            maxMessages = 50
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns emptyList()

        handler.handle(request)

        coVerify {
            mockKafkaConsumer.consumeBatch(
                topics = any(),
                pollTimeout = any(),
                maxRecords = 50
            )
        }
    }

    @Test
    fun `handle should use correct poll timeout`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 2500,
            maxMessages = 10
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns emptyList()

        handler.handle(request)

        coVerify {
            mockKafkaConsumer.consumeBatch(
                topics = any(),
                pollTimeout = Duration.ofMillis(2500),
                maxRecords = any()
            )
        }
    }

    @Test
    fun `handle should handle null keys`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 1000,
            maxMessages = 10
        )

        val records = listOf(
            KafkaRecord<String, String>(
                topic = "test-topic",
                partition = 0,
                offset = 100L,
                timestamp = System.currentTimeMillis(),
                key = null,
                value = "value1",
                headers = emptyMap()
            )
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns records

        val response = handler.handle(request)

        assertEquals(1, response.count)
        assertNull(response.messages[0].key)
        assertEquals("value1", response.messages[0].value)
    }

    @Test
    fun `handle should handle empty headers`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 1000,
            maxMessages = 10
        )

        val records = listOf(
            KafkaRecord(
                topic = "test-topic",
                partition = 0,
                offset = 100L,
                timestamp = System.currentTimeMillis(),
                key = "key1",
                value = "value1",
                headers = emptyMap()
            )
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns records

        val response = handler.handle(request)

        assertEquals(1, response.count)
        assertTrue(response.messages[0].headers.isEmpty())
    }

    @Test
    fun `handle should return empty response on exception`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 1000,
            maxMessages = 10
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } throws RuntimeException("Kafka error")

        val response = handler.handle(request)

        assertEquals(0, response.count)
        assertTrue(response.messages.isEmpty())
    }

    @Test
    fun `handle should use correct groupId to get consumer`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "specific-group-id",
            timeout = 1000,
            maxMessages = 10
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns emptyList()

        handler.handle(request)

        coVerify { mockConsumerManager.getConsumer("specific-group-id") }
    }

    @Test
    fun `handle should return empty list when no messages available`() = runTest {
        val request = ConsumeRequest(
            topics = listOf("test-topic"),
            groupId = "test-group",
            timeout = 1000,
            maxMessages = 10
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.consumeBatch(any(), any(), any()) } returns emptyList<KafkaRecord<String, String>>()

        val response = handler.handle(request)

        assertEquals(0, response.count)
        assertTrue(response.messages.isEmpty())
    }
}
