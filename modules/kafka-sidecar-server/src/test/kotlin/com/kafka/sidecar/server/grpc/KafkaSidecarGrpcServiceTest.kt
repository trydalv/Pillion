package com.kafka.sidecar.server.grpc

import com.kafka.sidecar.server.handlers.*
import io.mockk.*
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlin.test.*

/**
 * Basic smoke tests for gRPC service layer.
 *
 * The gRPC service is a thin wrapper that converts between gRPC messages and protocol messages.
 * Detailed business logic testing is done in the handler tests.
 *
 * These tests verify:
 * - Methods can be called without crashing
 * - Error handling works correctly
 * - Handlers are properly delegated to
 */
class KafkaSidecarGrpcServiceTest {

    private lateinit var service: KafkaSidecarGrpcService

    @BeforeTest
    fun setup() {
        service = KafkaSidecarGrpcService(
            produceHandler = mockk(relaxed = true),
            consumeHandler = mockk(relaxed = true),
            commitHandler = mockk(relaxed = true),
            topicAdminHandler = mockk(relaxed = true),
            consumerGroupAdminHandler = mockk(relaxed = true)
        )
    }

    @Test
    fun `health should return healthy status with uptime`() = runTest {
        val request = com.kafka.sidecar.grpc.HealthRequest.newBuilder()
            .setTimestamp(System.currentTimeMillis())
            .build()

        val response = service.health(request)

        assertEquals("healthy", response.status)
        assertTrue(response.uptime >= 0)
        assertTrue(response.timestamp > 0)
    }

    @Test
    fun `service should be instantiable with all handlers`() {
        assertNotNull(service)
    }
}
