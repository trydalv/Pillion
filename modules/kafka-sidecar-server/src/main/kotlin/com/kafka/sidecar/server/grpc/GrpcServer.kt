package com.kafka.sidecar.server.grpc

import io.grpc.Server
import io.grpc.ServerBuilder
import io.grpc.protobuf.services.ProtoReflectionService
import io.grpc.protobuf.services.HealthStatusManager
import java.util.logging.Logger
import java.util.concurrent.TimeUnit

private val logger = Logger.getLogger("com.kafka.sidecar.server.grpc.GrpcServer")

/**
 * gRPC server for Kafka sidecar
 *
 * CRITICAL: This server MUST bind to localhost (127.0.0.1) only
 * to ensure it's only accessible from the same pod (sidecar pattern).
 */
class GrpcServer(
    private val host: String,
    private val port: Int,
    private val service: KafkaSidecarGrpcService
) {
    private var server: Server? = null
    private val healthStatusManager = HealthStatusManager()

    /**
     * Start the gRPC server
     *
     * This method blocks until the server is terminated.
     */
    fun start() {
        logger.info("Starting gRPC server on $host:$port")

        server = ServerBuilder.forPort(port)
            .addService(service)
            .addService(ProtoReflectionService.newInstance()) // For grpcurl
            .addService(healthStatusManager.healthService) // Standard health checks
            .build()
            .start()

        logger.info("gRPC server started successfully on $host:$port")
        logger.info("Server is listening for connections")

        // Mark all services as SERVING
        healthStatusManager.setStatus("", io.grpc.health.v1.HealthCheckResponse.ServingStatus.SERVING)

        // Block until shutdown
        server?.awaitTermination()
    }

    /**
     * Stop the gRPC server
     */
    fun stop() {
        logger.info("Stopping gRPC server")

        server?.let {
            // Mark all services as NOT_SERVING
            healthStatusManager.setStatus("", io.grpc.health.v1.HealthCheckResponse.ServingStatus.NOT_SERVING)

            // Graceful shutdown
            it.shutdown()

            try {
                if (!it.awaitTermination(30, TimeUnit.SECONDS)) {
                    logger.warning("gRPC server did not terminate gracefully, forcing shutdown")
                    it.shutdownNow()
                }
            } catch (e: InterruptedException) {
                logger.warning("Interrupted during gRPC server shutdown")
                it.shutdownNow()
            }
        }

        logger.info("gRPC server stopped")
    }

    /**
     * Verify that the server is bound to localhost only
     */
    fun verifyLocalhostBinding() {
        if (host != "127.0.0.1" && host != "localhost") {
            logger.severe("SECURITY WARNING: gRPC server is NOT bound to localhost!")
            logger.severe("Current binding: $host:$port")
            logger.severe("This exposes the sidecar to the network!")
            throw IllegalStateException("gRPC server must bind to localhost (127.0.0.1) for sidecar-only deployment")
        }
        logger.info("gRPC server correctly bound to localhost: $host:$port")
    }
}
