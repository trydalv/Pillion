package com.kafka.sidecar.client

import com.kafka.sidecar.protocol.ProduceResponse
import com.kafka.sidecar.protocol.ProducerMessage
import io.mockk.*
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runTest
import kotlin.test.*
import kotlin.time.Duration.Companion.milliseconds

class BatchingProducerTest {

    private lateinit var mockClient: KafkaSidecarClient
    private lateinit var producer: BatchingProducer

    @BeforeTest
    fun setup() {
        mockClient = mockk(relaxed = true)
    }

    @AfterTest
    fun cleanup() {
        if (::producer.isInitialized) {
            producer.close()
        }
        clearAllMocks()
    }

    @Test
    fun `send should batch messages up to maxBatchSize`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 3, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 3, maxBatchTime = 1000.milliseconds)

        val message1 = ProducerMessage(value = "msg1")
        val message2 = ProducerMessage(value = "msg2")
        val message3 = ProducerMessage(value = "msg3")

        val deferred1 = producer.send("test-topic", message1)
        val deferred2 = producer.send("test-topic", message2)
        val deferred3 = producer.send("test-topic", message3)

        // Third message should trigger batch flush
        val response1 = deferred1.await()
        val response2 = deferred2.await()
        val response3 = deferred3.await()

        assertEquals(3, response1.success)
        assertEquals(3, response2.success)
        assertEquals(3, response3.success)

        coVerify(exactly = 1) {
            mockClient.produce("test-topic", match { it.size == 3 })
        }
    }

    @Test
    fun `send should flush after maxBatchTime`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 1, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 100, maxBatchTime = 100.milliseconds)

        val message = ProducerMessage(value = "msg1")
        val deferred = producer.send("test-topic", message)

        // Wait for time-based flush
        delay(150)

        val response = deferred.await()
        assertEquals(1, response.success)

        coVerify(exactly = 1) {
            mockClient.produce("test-topic", match { it.size == 1 })
        }
    }

    @Test
    fun `send should batch messages per topic`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 2, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 2, maxBatchTime = 1000.milliseconds)

        val msg1 = ProducerMessage(value = "topic1-msg1")
        val msg2 = ProducerMessage(value = "topic2-msg1")
        val msg3 = ProducerMessage(value = "topic1-msg2")

        producer.send("topic1", msg1)
        producer.send("topic2", msg2)
        val deferred3 = producer.send("topic1", msg3)

        // topic1 should flush (2 messages), topic2 should not
        deferred3.await()

        coVerify(exactly = 1) {
            mockClient.produce("topic1", match { it.size == 2 })
        }

        coVerify(exactly = 0) {
            mockClient.produce("topic2", any())
        }
    }

    @Test
    fun `sendAsync should not block on batch flush`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 1, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 1, maxBatchTime = 1000.milliseconds)

        val message = ProducerMessage(value = "msg1")

        // sendAsync should return a deferred immediately
        // We're testing that it doesn't block, not the timing
        producer.sendAsync("test-topic", message)

        // Flush to ensure produce was called
        producer.flush()

        coVerify(exactly = 1) {
            mockClient.produce("test-topic", match { it.size == 1 })
        }
    }

    @Test
    fun `flush should flush all pending batches`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 1, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 100, maxBatchTime = 10000.milliseconds)

        producer.send("topic1", ProducerMessage(value = "msg1"))
        producer.send("topic2", ProducerMessage(value = "msg2"))

        // Flush manually before time-based flush
        producer.flush()

        coVerify(exactly = 1) {
            mockClient.produce("topic1", match { it.size == 1 })
        }
        coVerify(exactly = 1) {
            mockClient.produce("topic2", match { it.size == 1 })
        }
    }

    @Test
    fun `send should handle partial success`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 2, failed = 1, errors = listOf("Failed to send message 3"))

        producer = BatchingProducer(mockClient, maxBatchSize = 3, maxBatchTime = 1000.milliseconds)

        val deferred1 = producer.send("test-topic", ProducerMessage(value = "msg1"))
        val deferred2 = producer.send("test-topic", ProducerMessage(value = "msg2"))
        val deferred3 = producer.send("test-topic", ProducerMessage(value = "msg3"))

        // All deferreds complete with same response (partial success)
        val response1 = deferred1.await()
        val response2 = deferred2.await()
        val response3 = deferred3.await()

        assertEquals(2, response1.success)
        assertEquals(1, response1.failed)
        assertEquals(2, response2.success)
        assertEquals(2, response3.success)
    }

    @Test
    fun `send should handle complete failure`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 0, failed = 2, errors = listOf("All failed"))

        producer = BatchingProducer(mockClient, maxBatchSize = 2, maxBatchTime = 1000.milliseconds)

        val deferred1 = producer.send("test-topic", ProducerMessage(value = "msg1"))
        val deferred2 = producer.send("test-topic", ProducerMessage(value = "msg2"))

        // All deferreds should complete exceptionally
        assertFailsWith<KafkaSidecarException> {
            deferred1.await()
        }
        assertFailsWith<KafkaSidecarException> {
            deferred2.await()
        }
    }

    @Test
    fun `send should handle produce exception`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } throws
                RuntimeException("Network error")

        producer = BatchingProducer(mockClient, maxBatchSize = 1, maxBatchTime = 1000.milliseconds)

        val deferred = producer.send("test-topic", ProducerMessage(value = "msg1"))

        val exception = assertFailsWith<RuntimeException> {
            deferred.await()
        }
        assertEquals("Network error", exception.message)
    }

    @Test
    fun `getStats should return accurate statistics`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 1, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 100, maxBatchTime = 10000.milliseconds)

        val stats1 = producer.getStats()
        assertEquals(0, stats1.pendingBatches)
        assertEquals(0, stats1.pendingMessages)

        producer.send("topic1", ProducerMessage(value = "msg1"))
        producer.send("topic1", ProducerMessage(value = "msg2"))
        producer.send("topic2", ProducerMessage(value = "msg3"))

        val stats2 = producer.getStats()
        assertEquals(2, stats2.pendingBatches)
        assertEquals(3, stats2.pendingMessages)

        producer.flush()

        delay(50) // Give flush time to complete

        val stats3 = producer.getStats()
        assertEquals(0, stats3.pendingBatches)
        assertEquals(0, stats3.pendingMessages)
    }

    @Test
    fun `close should flush all pending batches`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 1, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 100, maxBatchTime = 10000.milliseconds)

        producer.send("topic1", ProducerMessage(value = "msg1"))
        producer.send("topic2", ProducerMessage(value = "msg2"))

        producer.close()

        // Both batches should be flushed
        coVerify(exactly = 1) {
            mockClient.produce("topic1", any())
        }
        coVerify(exactly = 1) {
            mockClient.produce("topic2", any())
        }
    }

    @Test
    fun `send should throw when producer is closed`() = runTest {
        producer = BatchingProducer(mockClient, maxBatchSize = 100, maxBatchTime = 1000.milliseconds)

        producer.close()

        assertFailsWith<IllegalStateException> {
            producer.send("test-topic", ProducerMessage(value = "msg1"))
        }
    }

    @Test
    fun `producer should handle high message volume`() = runTest {
        var totalProduced = 0
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } answers {
            val messages = secondArg<List<ProducerMessage>>()
            totalProduced += messages.size
            ProduceResponse(success = messages.size, failed = 0)
        }

        producer = BatchingProducer(mockClient, maxBatchSize = 50, maxBatchTime = 100.milliseconds)

        val messageCount = 500
        val deferreds = (1..messageCount).map { i ->
            producer.send("test-topic", ProducerMessage(value = "msg$i"))
        }

        // Wait for all to complete
        deferreds.forEach { it.await() }

        assertEquals(messageCount, totalProduced)

        // Should have batched into ~10 produce calls (500 / 50)
        coVerify(atLeast = 10) {
            mockClient.produce("test-topic", any())
        }
    }

    @Test
    fun `producer should handle concurrent sends to different topics`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 10, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 10, maxBatchTime = 1000.milliseconds)

        val job1 = launch {
            repeat(10) {
                producer.send("topic1", ProducerMessage(value = "topic1-msg$it"))
            }
        }

        val job2 = launch {
            repeat(10) {
                producer.send("topic2", ProducerMessage(value = "topic2-msg$it"))
            }
        }

        job1.join()
        job2.join()

        delay(100) // Give time for batches to flush

        coVerify(exactly = 1) {
            mockClient.produce("topic1", match { it.size == 10 })
        }
        coVerify(exactly = 1) {
            mockClient.produce("topic2", match { it.size == 10 })
        }
    }

    @Test
    fun `producer should not flush empty batches`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 0, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 100, maxBatchTime = 50.milliseconds)

        // Don't send any messages, just wait for time-based flush
        delay(100)

        // No produce calls should happen for empty batches
        coVerify(exactly = 0) {
            mockClient.produce(any(), any())
        }
    }

    @Test
    fun `flush should only send batch once even if called multiple times`() = runTest {
        coEvery { mockClient.produce(any(), any<List<ProducerMessage>>()) } returns
                ProduceResponse(success = 1, failed = 0)

        producer = BatchingProducer(mockClient, maxBatchSize = 100, maxBatchTime = 10000.milliseconds)

        producer.send("test-topic", ProducerMessage(value = "msg1"))

        // Flush multiple times
        producer.flush()
        producer.flush()
        producer.flush()

        // Should only produce once (batch is removed after first flush)
        coVerify(exactly = 1) {
            mockClient.produce("test-topic", any())
        }
    }
}
