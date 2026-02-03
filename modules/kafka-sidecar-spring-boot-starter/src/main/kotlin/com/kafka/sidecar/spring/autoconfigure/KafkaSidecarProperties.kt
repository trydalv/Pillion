package com.kafka.sidecar.spring.autoconfigure

import org.springframework.boot.context.properties.ConfigurationProperties

/**
 * Configuration properties for Kafka Sidecar client.
 *
 * Usage in application.yml:
 * ```yaml
 * kafka:
 *   sidecar:
 *     host: localhost
 *     port: 7000
 *     max-connections: 10
 *     connect-timeout: 5s
 * ```
 */
@ConfigurationProperties(prefix = "kafka.sidecar")
data class KafkaSidecarProperties(
    /**
     * Sidecar host address.
     * - Local development: "localhost"
     * - Kubernetes (same pod): "localhost"
     * - Kubernetes (cross-pod): "kafka-sidecar.default.svc.cluster.local"
     */
    var host: String = "localhost",

    /**
     * Sidecar TCP port (custom binary protocol).
     * Default: 7000
     */
    var port: Int = 7000,

    /**
     * Maximum number of connections in the connection pool.
     * Default: 10
     */
    var maxConnections: Int = 10,

    /**
     * Connection timeout in seconds.
     * Default: 5 seconds
     */
    var connectTimeoutSeconds: Long = 5,

    /**
     * Enable auto-configuration.
     * Default: true
     */
    var enabled: Boolean = true
)
