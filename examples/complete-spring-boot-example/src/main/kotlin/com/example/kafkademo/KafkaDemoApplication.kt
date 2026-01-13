package com.example.kafkademo

import com.kafka.sidecar.client.KafkaSidecarClient
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@SpringBootApplication
@EnableConfigurationProperties(KafkaSidecarProperties::class)
class KafkaDemoApplication

fun main(args: Array<String>) {
    runApplication<KafkaDemoApplication>(*args)
}

/**
 * Configuration properties for Kafka Sidecar connection
 */
@ConfigurationProperties(prefix = "kafka.sidecar")
data class KafkaSidecarProperties(
    var host: String = "localhost",
    var port: Int = 7000,
    var maxConnections: Int = 10
)

/**
 * Kafka Sidecar Client configuration
 */
@Configuration
class KafkaSidecarConfig {

    @Bean
    fun kafkaSidecarClient(properties: KafkaSidecarProperties): KafkaSidecarClient {
        return KafkaSidecarClient(
            host = properties.host,
            port = properties.port,
            maxConnections = properties.maxConnections
        )
    }
}
