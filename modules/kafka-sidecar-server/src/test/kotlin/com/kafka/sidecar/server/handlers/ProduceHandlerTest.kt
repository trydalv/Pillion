package com.kafka.sidecar.server.handlers

import com.kafka.sidecar.protocol.ProduceRequest
import com.kafka.sidecar.protocol.ProducerMessage as ProtocolProducerMessage
import com.kafka.sidecar.server.producer.KafkaProducer
import com.kafka.sidecar.server.producer.BatchProduceResult
import com.kafka.sidecar.server.producer.ProduceFailure
import com.kafka.sidecar.server.producer.ProducerMessage as ServerProducerMessage
import io.mockk.*
import kotlinx.coroutines.test.runTest
import kotlin.test.*

class ProduceHandlerTest {

    private lateinit var mockKafkaProducer: KafkaProducer<String, String>
    private lateinit var handler: ProduceHandler

    @BeforeTest
    fun setup() {
        mockKafkaProducer = mockk()
        handler = ProduceHandler(mockKafkaProducer)
    }

    @AfterTest
    fun cleanup() {
        clearAllMocks()
    }

    @Test
    fun `handle should send messages and return success response`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProtocolProducerMessage(key = "key1", value = "value1"),
                ProtocolProducerMessage(key = "key2", value = "value2")
            )
        )

        val batchResult = BatchProduceResult(
            success = 2,
            failed = 0,
            failures = emptyList()
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns batchResult

        val response = handler.handle(request)

        assertEquals(2, response.success)
        assertEquals(0, response.failed)
        assertTrue(response.errors.isEmpty())

        coVerify {
            mockKafkaProducer.sendBatch(
                eq("test-topic"),
                match { it.size == 2 }
            )
        }
    }

    @Test
    fun `handle should convert protocol messages to producer messages`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProtocolProducerMessage(
                    key = "key1",
                    value = "value1",
                    headers = mapOf("header1" to "headerValue1")
                )
            )
        )

        val batchResult = BatchProduceResult(success = 1, failed = 0, failures = emptyList())

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns batchResult

        handler.handle(request)

        coVerify {
            mockKafkaProducer.sendBatch(
                "test-topic",
                match { messages ->
                    messages.size == 1 &&
                            messages[0].key == "key1" &&
                            messages[0].value == "value1" &&
                            messages[0].headers["header1"] == "headerValue1"
                }
            )
        }
    }

    @Test
    fun `handle should handle partial failure`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProtocolProducerMessage(value = "msg1"),
                ProtocolProducerMessage(value = "msg2"),
                ProtocolProducerMessage(value = "msg3")
            )
        )

        val batchResult = BatchProduceResult(
            success = 2,
            failed = 1,
            failures = listOf(
                ProduceFailure(
                    message = ServerProducerMessage<String, String>(value = "msg3"),
                    exception = RuntimeException("Failed to send")
                )
            )
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns batchResult

        val response = handler.handle(request)

        assertEquals(2, response.success)
        assertEquals(1, response.failed)
        assertEquals(1, response.errors.size)
        assertEquals("Failed to send", response.errors[0])
    }

    @Test
    fun `handle should handle complete failure`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProtocolProducerMessage(value = "msg1"),
                ProtocolProducerMessage(value = "msg2")
            )
        )

        val batchResult = BatchProduceResult(
            success = 0,
            failed = 2,
            failures = listOf(
                ProduceFailure(
                    message = ServerProducerMessage<String, String>(value = "msg1"),
                    exception = RuntimeException("Error 1")
                ),
                ProduceFailure(
                    message = ServerProducerMessage<String, String>(value = "msg2"),
                    exception = RuntimeException("Error 2")
                )
            )
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns batchResult

        val response = handler.handle(request)

        assertEquals(0, response.success)
        assertEquals(2, response.failed)
        assertEquals(2, response.errors.size)
    }

    @Test
    fun `handle should handle producer exception`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(ProtocolProducerMessage(value = "test"))
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } throws RuntimeException("Kafka connection failed")

        val response = handler.handle(request)

        assertEquals(0, response.success)
        assertEquals(1, response.failed)
        assertEquals(1, response.errors.size)
        assertEquals("Kafka connection failed", response.errors[0])
    }

    @Test
    fun `handle should handle exception without message`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(ProtocolProducerMessage(value = "test"))
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } throws RuntimeException()

        val response = handler.handle(request)

        assertEquals(0, response.success)
        assertEquals(1, response.failed)
        assertEquals("Unknown error", response.errors[0])
    }

    @Test
    fun `handle should pass correct topic to producer`() = runTest {
        val request = ProduceRequest(
            topic = "orders",
            messages = listOf(ProtocolProducerMessage(value = "order1"))
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns BatchProduceResult(1, 0, emptyList())

        handler.handle(request)

        coVerify { mockKafkaProducer.sendBatch(eq("orders"), any()) }
    }

    @Test
    fun `handle should handle messages with null keys`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProtocolProducerMessage(key = null, value = "value1"),
                ProtocolProducerMessage(key = null, value = "value2")
            )
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns BatchProduceResult(2, 0, emptyList())

        val response = handler.handle(request)

        assertEquals(2, response.success)

        coVerify {
            mockKafkaProducer.sendBatch(
                any(),
                match { messages ->
                    messages.all { it.key == null }
                }
            )
        }
    }

    @Test
    fun `handle should handle empty headers`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(
                ProtocolProducerMessage(value = "test", headers = emptyMap())
            )
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns BatchProduceResult(1, 0, emptyList())

        handler.handle(request)

        coVerify {
            mockKafkaProducer.sendBatch(
                any(),
                match { messages ->
                    messages[0].headers.isEmpty()
                }
            )
        }
    }

    @Test
    fun `handle should handle large batch`() = runTest {
        val messages = (1..1000).map { i ->
            ProtocolProducerMessage(key = "key$i", value = "value$i")
        }

        val request = ProduceRequest(topic = "test-topic", messages = messages)

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns BatchProduceResult(1000, 0, emptyList())

        val response = handler.handle(request)

        assertEquals(1000, response.success)
        assertEquals(0, response.failed)

        coVerify {
            mockKafkaProducer.sendBatch(
                "test-topic",
                match { it.size == 1000 }
            )
        }
    }

    @Test
    fun `handle should preserve error messages from failures`() = runTest {
        val request = ProduceRequest(
            topic = "test-topic",
            messages = listOf(ProtocolProducerMessage(value = "test"))
        )

        val batchResult = BatchProduceResult(
            success = 0,
            failed = 1,
            failures = listOf(
                ProduceFailure(
                    message = ServerProducerMessage<String, String>(value = "test"),
                    exception = RuntimeException("Specific error: timeout")
                )
            )
        )

        coEvery { mockKafkaProducer.sendBatch(any(), any()) } returns batchResult

        val response = handler.handle(request)

        assertEquals("Specific error: timeout", response.errors[0])
    }
}
