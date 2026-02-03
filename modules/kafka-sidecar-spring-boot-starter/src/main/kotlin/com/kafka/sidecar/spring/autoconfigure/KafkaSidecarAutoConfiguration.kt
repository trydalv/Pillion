package com.kafka.sidecar.spring.autoconfigure

import com.kafka.sidecar.client.KafkaSidecarClient
import io.github.oshai.kotlinlogging.KotlinLogging
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import kotlin.time.Duration.Companion.seconds

private val logger = KotlinLogging.logger {}

/**
 * Auto-configuration for Kafka Sidecar client.
 *
 * Automatically creates a KafkaSidecarClient bean when:
 * 1. KafkaSidecarClient class is on the classpath
 * 2. No KafkaSidecarClient bean is already defined
 * 3. kafka.sidecar.enabled=true (default)
 *
 * Configuration via application.yml:
 * ```yaml
 * kafka:
 *   sidecar:
 *     host: localhost
 *     port: 7000
 *     max-connections: 10
 * ```
 */
@AutoConfiguration
@ConditionalOnClass(KafkaSidecarClient::class)
@ConditionalOnProperty(
    prefix = "kafka.sidecar",
    name = ["enabled"],
    havingValue = "true",
    matchIfMissing = true
)
@EnableConfigurationProperties(KafkaSidecarProperties::class)
class KafkaSidecarAutoConfiguration {

    /**
     * Creates a KafkaSidecarClient bean if one doesn't already exist.
     *
     * @param properties Configuration properties from application.yml
     * @return Configured KafkaSidecarClient instance
     */
    @Bean
    @ConditionalOnMissingBean
    fun kafkaSidecarClient(properties: KafkaSidecarProperties): KafkaSidecarClient {
        logger.info {
            "Auto-configuring KafkaSidecarClient: " +
                    "host=${properties.host}, " +
                    "port=${properties.port}, " +
                    "maxConnections=${properties.maxConnections}"
        }

        return KafkaSidecarClient(
            host = properties.host,
            port = properties.port,
            maxConnections = properties.maxConnections
        )
    }
}
