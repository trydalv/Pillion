package com.kafka.sidecar.server.handlers

import com.kafka.sidecar.protocol.CommitRequest
import com.kafka.sidecar.protocol.OffsetSpec
import com.kafka.sidecar.server.consumer.ConsumerManager
import com.kafka.sidecar.server.consumer.KafkaConsumer
import io.mockk.*
import kotlinx.coroutines.test.runTest
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import kotlin.test.*

class CommitHandlerTest {

    private lateinit var mockConsumerManager: ConsumerManager<String, String>
    private lateinit var mockKafkaConsumer: KafkaConsumer<String, String>
    private lateinit var handler: CommitHandler

    @BeforeTest
    fun setup() {
        mockConsumerManager = mockk()
        mockKafkaConsumer = mockk()
        handler = CommitHandler(mockConsumerManager)
    }

    @AfterTest
    fun cleanup() {
        clearAllMocks()
    }

    @Test
    fun `handle should commit all offsets when offsets list is empty`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("test-topic"),
            offsets = emptyList()
        )

        coEvery { mockConsumerManager.getConsumer("test-group") } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit() } just Runs

        val response = handler.handle(request)

        assertEquals("success", response.status)
        assertNull(response.error)

        coVerify {
            mockConsumerManager.getConsumer("test-group")
            mockKafkaConsumer.commit()
        }
    }

    @Test
    fun `handle should commit specific offsets when provided`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("test-topic"),
            offsets = listOf(
                OffsetSpec(topic = "test-topic", partition = 0, offset = 100L),
                OffsetSpec(topic = "test-topic", partition = 1, offset = 200L)
            )
        )

        coEvery { mockConsumerManager.getConsumer("test-group") } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit(any<Map<TopicPartition, OffsetAndMetadata>>()) } just Runs

        val response = handler.handle(request)

        assertEquals("success", response.status)
        assertNull(response.error)

        coVerify {
            mockConsumerManager.getConsumer("test-group")
            mockKafkaConsumer.commit(
                match<Map<TopicPartition, OffsetAndMetadata>> { offsetMap ->
                    offsetMap.size == 2 &&
                    offsetMap[TopicPartition("test-topic", 0)]?.offset() == 100L &&
                    offsetMap[TopicPartition("test-topic", 1)]?.offset() == 200L
                }
            )
        }
    }

    @Test
    fun `handle should convert OffsetSpec to TopicPartition correctly`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("orders"),
            offsets = listOf(
                OffsetSpec(topic = "orders", partition = 5, offset = 500L)
            )
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit(any<Map<TopicPartition, OffsetAndMetadata>>()) } just Runs

        handler.handle(request)

        coVerify {
            mockKafkaConsumer.commit(
                match<Map<TopicPartition, OffsetAndMetadata>> { offsetMap ->
                    val topicPartition = TopicPartition("orders", 5)
                    offsetMap.containsKey(topicPartition) &&
                    offsetMap[topicPartition]?.offset() == 500L
                }
            )
        }
    }

    @Test
    fun `handle should handle multiple partitions`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("test-topic"),
            offsets = listOf(
                OffsetSpec(topic = "test-topic", partition = 0, offset = 10L),
                OffsetSpec(topic = "test-topic", partition = 1, offset = 20L),
                OffsetSpec(topic = "test-topic", partition = 2, offset = 30L),
                OffsetSpec(topic = "test-topic", partition = 3, offset = 40L)
            )
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit(any<Map<TopicPartition, OffsetAndMetadata>>()) } just Runs

        val response = handler.handle(request)

        assertEquals("success", response.status)

        coVerify {
            mockKafkaConsumer.commit(
                match<Map<TopicPartition, OffsetAndMetadata>> { offsetMap ->
                    offsetMap.size == 4 &&
                    offsetMap[TopicPartition("test-topic", 0)]?.offset() == 10L &&
                    offsetMap[TopicPartition("test-topic", 1)]?.offset() == 20L &&
                    offsetMap[TopicPartition("test-topic", 2)]?.offset() == 30L &&
                    offsetMap[TopicPartition("test-topic", 3)]?.offset() == 40L
                }
            )
        }
    }

    @Test
    fun `handle should return error response on exception`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("test-topic"),
            offsets = emptyList()
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit() } throws RuntimeException("Commit failed")

        val response = handler.handle(request)

        assertEquals("error", response.status)
        assertEquals("Commit failed", response.error)
    }

    @Test
    fun `handle should preserve error message in response`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("test-topic"),
            offsets = listOf(
                OffsetSpec(topic = "test-topic", partition = 0, offset = 100L)
            )
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit(any<Map<TopicPartition, OffsetAndMetadata>>()) } throws RuntimeException("Offset out of range")

        val response = handler.handle(request)

        assertEquals("error", response.status)
        assertEquals("Offset out of range", response.error)
    }

    @Test
    fun `handle should handle consumer manager exception`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("test-topic"),
            offsets = emptyList()
        )

        coEvery { mockConsumerManager.getConsumer(any()) } throws RuntimeException("Consumer not available")

        val response = handler.handle(request)

        assertEquals("error", response.status)
        assertEquals("Consumer not available", response.error)
    }

    @Test
    fun `handle should use correct groupId to get consumer`() = runTest {
        val request = CommitRequest(
            groupId = "specific-group-id",
            topics = listOf("test-topic"),
            offsets = emptyList()
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit() } just Runs

        handler.handle(request)

        coVerify { mockConsumerManager.getConsumer("specific-group-id") }
    }

    @Test
    fun `handle should handle exception without message`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("test-topic"),
            offsets = emptyList()
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit() } throws RuntimeException()

        val response = handler.handle(request)

        assertEquals("error", response.status)
        assertEquals("Unknown error", response.error)
    }

    @Test
    fun `handle should commit offsets for multiple topics`() = runTest {
        val request = CommitRequest(
            groupId = "test-group",
            topics = listOf("topic1", "topic2"),
            offsets = listOf(
                OffsetSpec(topic = "topic1", partition = 0, offset = 100L),
                OffsetSpec(topic = "topic2", partition = 0, offset = 200L)
            )
        )

        coEvery { mockConsumerManager.getConsumer(any()) } returns mockKafkaConsumer
        coEvery { mockKafkaConsumer.commit(any<Map<TopicPartition, OffsetAndMetadata>>()) } just Runs

        val response = handler.handle(request)

        assertEquals("success", response.status)

        coVerify {
            mockKafkaConsumer.commit(
                match<Map<TopicPartition, OffsetAndMetadata>> { offsetMap ->
                    offsetMap.size == 2 &&
                    offsetMap.containsKey(TopicPartition("topic1", 0)) &&
                    offsetMap.containsKey(TopicPartition("topic2", 0))
                }
            )
        }
    }
}
