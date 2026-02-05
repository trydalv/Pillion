package com.kafka.sidecar.server

import com.kafka.sidecar.server.config.KafkaConfig
import com.kafka.sidecar.server.consumer.KafkaConsumer
import com.kafka.sidecar.server.handlers.CommitHandler
import com.kafka.sidecar.server.handlers.ConsumeHandler
import com.kafka.sidecar.server.handlers.ConsumerGroupAdminHandler
import com.kafka.sidecar.server.handlers.ProduceHandler
import com.kafka.sidecar.server.handlers.TopicAdminHandler
import com.kafka.sidecar.server.producer.KafkaProducer
import com.kafka.sidecar.server.serialization.StringKafkaDeserializer
import com.kafka.sidecar.server.serialization.StringKafkaSerializer
import com.kafka.sidecar.server.tcp.RequestRouter
import com.kafka.sidecar.server.tcp.TcpServer
import com.sksamuel.hoplite.ConfigLoaderBuilder
import com.sksamuel.hoplite.addResourceSource
import com.sksamuel.hoplite.addFileSource
import com.sksamuel.hoplite.sources.EnvironmentVariablesPropertySource
import com.kafka.sidecar.server.metrics.MetricsServer
import io.github.oshai.kotlinlogging.KotlinLogging
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.prometheus.PrometheusConfig
import io.micrometer.prometheus.PrometheusMeterRegistry
import kotlinx.coroutines.runBlocking

private val logger = KotlinLogging.logger {}

data class ServerConfig(
    val tcpPort: Int = 7000,  // Custom binary TCP protocol
    val metricsPort: Int = 9090  // HTTP metrics endpoint
)

data class AppConfig(
    val server: ServerConfig = ServerConfig(),
    val kafka: KafkaConfig
)

fun main() = runBlocking {
    logger.info { "Starting Kafka Sidecar Kotlin Native TCP" }

    // Load configuration from CONFIG_PATH or fallback to classpath resource
    val configPath = System.getenv("CONFIG_PATH")
    val configLoader = if (configPath != null) {
        logger.info { "Loading configuration from: $configPath" }
        ConfigLoaderBuilder.default()
            .addFileSource(configPath)
            .addPropertySource(EnvironmentVariablesPropertySource(useUnderscoresAsSeparator = false, allowUppercaseNames = true))
            .build()
    } else {
        logger.info { "Loading configuration from classpath: /application.yml" }
        ConfigLoaderBuilder.default()
            .addResourceSource("/application.yml")
            .addPropertySource(EnvironmentVariablesPropertySource(useUnderscoresAsSeparator = false, allowUppercaseNames = true))
            .build()
    }

    var config = configLoader.loadConfigOrThrow<AppConfig>()

    // Manual environment variable overrides (Hoplite's auto env vars don't work reliably)
    config = config.copy(
        kafka = config.kafka.copy(
            bootstrapServers = System.getenv("KAFKA_BOOTSTRAP_SERVERS") ?: config.kafka.bootstrapServers
        )
    )

    logger.info { "Loaded configuration: tcpPort=${config.server.tcpPort}, metricsPort=${config.server.metricsPort}, kafka=${config.kafka.bootstrapServers}" }

    // Create Prometheus meter registry for metrics
    val meterRegistry: MeterRegistry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)

    // Create Kafka producer
    val producer = KafkaProducer(
        config = config.kafka,
        keySerializer = StringKafkaSerializer(),
        valueSerializer = StringKafkaSerializer(),
        meterRegistry = meterRegistry
    )

    // Create consumer manager (manages one consumer per groupId)
    val consumerManager = com.kafka.sidecar.server.consumer.ConsumerManager(
        config = config.kafka,
        keyDeserializer = StringKafkaDeserializer(),
        valueDeserializer = StringKafkaDeserializer(),
        meterRegistry = meterRegistry
    )

    // Create handlers
    val produceHandler = ProduceHandler(producer)
    val consumeHandler = ConsumeHandler(consumerManager)
    val commitHandler = CommitHandler(consumerManager)

    // Create admin handlers
    val topicAdminHandler = TopicAdminHandler(config.kafka)
    val consumerGroupAdminHandler = ConsumerGroupAdminHandler(config.kafka)

    // Create request router
    val router = RequestRouter(produceHandler, consumeHandler, commitHandler, topicAdminHandler, consumerGroupAdminHandler)

    // Create TCP server
    val tcpServer = TcpServer(config.server.tcpPort, router)

    // Create and start metrics server
    val metricsServer = MetricsServer(config.server.metricsPort, meterRegistry)
    metricsServer.start()

    // Register shutdown hook
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info { "Shutting down Kafka Sidecar" }
        metricsServer.stop()
        tcpServer.stop()
        producer.close()
        consumerManager.close()
        topicAdminHandler.close()
        consumerGroupAdminHandler.close()
    })

    // Start TCP server (blocks)
    try {
        logger.info { "All services started successfully" }
        tcpServer.start()
    } catch (e: Exception) {
        logger.error(e) { "Error starting TCP server" }
        metricsServer.stop()
        throw e
    }
}
