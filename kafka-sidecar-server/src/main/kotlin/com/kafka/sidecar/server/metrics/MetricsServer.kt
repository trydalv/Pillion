package com.kafka.sidecar.server.metrics

import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.prometheus.PrometheusConfig
import io.micrometer.prometheus.PrometheusMeterRegistry

private val logger = KotlinLogging.logger {}

/**
 * HTTP server for exposing Prometheus metrics
 *
 * Runs on separate port (9090) from main TCP server
 */
class MetricsServer(
    private val port: Int,
    private val meterRegistry: MeterRegistry
) {
    private var server: EmbeddedServer<*, *>? = null

    /**
     * Start metrics HTTP server
     */
    fun start() {
        logger.info { "Starting metrics server on port $port" }

        server = embeddedServer(Netty, port = port) {
            routing {
                // Prometheus endpoint (Spring Boot Actuator compatible path)
                get("/actuator/prometheus") {
                    val metrics = if (meterRegistry is PrometheusMeterRegistry) {
                        meterRegistry.scrape()
                    } else {
                        "# Metrics not available (registry is not PrometheusMeterRegistry)\n"
                    }
                    call.respondText(metrics, ContentType.Text.Plain)
                }

                // Alternative endpoint (shorter path)
                get("/metrics") {
                    val metrics = if (meterRegistry is PrometheusMeterRegistry) {
                        meterRegistry.scrape()
                    } else {
                        "# Metrics not available (registry is not PrometheusMeterRegistry)\n"
                    }
                    call.respondText(metrics, ContentType.Text.Plain)
                }

                // Health check endpoint
                get("/health") {
                    call.respondText(
                        """{"status":"UP","uptime":${System.currentTimeMillis() - startTime}}""",
                        ContentType.Application.Json
                    )
                }

                // Readiness probe
                get("/ready") {
                    call.respondText(
                        """{"status":"READY"}""",
                        ContentType.Application.Json
                    )
                }

                // Liveness probe
                get("/alive") {
                    call.respondText(
                        """{"status":"ALIVE"}""",
                        ContentType.Application.Json
                    )
                }
            }
        }.start(wait = false)

        logger.info { "Metrics server started successfully on http://0.0.0.0:$port" }
    }

    /**
     * Stop metrics server
     */
    fun stop() {
        logger.info { "Stopping metrics server" }
        server?.stop(1000, 5000)
    }

    companion object {
        private val startTime = System.currentTimeMillis()
    }
}
