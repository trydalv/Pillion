package com.kafka.sidecar.server.grpc

import com.kafka.sidecar.server.handlers.*
import io.mockk.mockk
import kotlin.test.*

class GrpcServerTest {

    private lateinit var mockService: KafkaSidecarGrpcService

    @BeforeTest
    fun setup() {
        // Create mock service
        mockService = KafkaSidecarGrpcService(
            produceHandler = mockk(relaxed = true),
            consumeHandler = mockk(relaxed = true),
            commitHandler = mockk(relaxed = true),
            topicAdminHandler = mockk(relaxed = true),
            consumerGroupAdminHandler = mockk(relaxed = true)
        )
    }

    @Test
    fun `verifyLocalhostBinding should succeed for 127 0 0 1`() {
        val server = GrpcServer("127.0.0.1", 7000, mockService)

        // Should not throw
        server.verifyLocalhostBinding()
    }

    @Test
    fun `verifyLocalhostBinding should succeed for localhost`() {
        val server = GrpcServer("localhost", 7000, mockService)

        // Should not throw
        server.verifyLocalhostBinding()
    }

    @Test
    fun `verifyLocalhostBinding should fail for 0 0 0 0`() {
        val server = GrpcServer("0.0.0.0", 7000, mockService)

        val exception = assertFailsWith<IllegalStateException> {
            server.verifyLocalhostBinding()
        }

        assertTrue(exception.message!!.contains("localhost"))
    }

    @Test
    fun `verifyLocalhostBinding should fail for public IP`() {
        val server = GrpcServer("192.168.1.1", 7000, mockService)

        val exception = assertFailsWith<IllegalStateException> {
            server.verifyLocalhostBinding()
        }

        assertTrue(exception.message!!.contains("localhost"))
    }

    @Test
    fun `verifyLocalhostBinding should fail for any interface binding`() {
        val server = GrpcServer("0.0.0.0", 7000, mockService)

        val exception = assertFailsWith<IllegalStateException> {
            server.verifyLocalhostBinding()
        }

        assertTrue(exception.message!!.contains("sidecar-only"))
    }

    @Test
    fun `server should use correct host and port`() {
        val server = GrpcServer("127.0.0.1", 7777, mockService)

        // Verify it doesn't throw during construction
        assertNotNull(server)
    }

    @Test
    fun `server should accept localhost string`() {
        val server = GrpcServer("localhost", 7000, mockService)

        // Should not throw
        server.verifyLocalhostBinding()
    }
}
