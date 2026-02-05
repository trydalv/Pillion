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
import com.kafka.sidecar.server.metrics.MetricsServer
import com.kafka.sidecar.server.metrics.SimpleMetricsRegistry
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.io.File
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.KafkaSidecarApplication")

@Serializable
data class ServerConfig(
    val tcpPort: Int = 7000,  // Custom binary TCP protocol
    val metricsPort: Int = 9090  // HTTP metrics endpoint
)

@Serializable
data class AppConfig(
    val server: ServerConfig = ServerConfig(),
    val kafka: KafkaConfig
)

fun main() = runBlocking {
    logger.info("Starting Kafka Sidecar Kotlin Native TCP")

    // JSON configuration parser with lenient settings
    val json = Json {
        ignoreUnknownKeys = true
        isLenient = true
        coerceInputValues = true
    }

    // Load configuration from CONFIG_PATH or fallback to classpath resource
    val configPath = System.getenv("CONFIG_PATH")
    val configJson = if (configPath != null) {
        logger.info("Loading configuration from: $configPath")
        File(configPath).readText()
    } else {
        logger.info("Loading configuration from classpath: /application.json")
        object {}.javaClass.getResourceAsStream("/application.json")?.bufferedReader()?.readText()
            ?: throw IllegalStateException("Could not find /application.json in classpath")
    }

    var config = json.decodeFromString<AppConfig>(configJson)

    // Environment variable overrides
    config = config.copy(
        kafka = config.kafka.copy(
            bootstrapServers = System.getenv("KAFKA_BOOTSTRAP_SERVERS") ?: config.kafka.bootstrapServers
        )
    )

    logger.info("Loaded configuration: tcpPort=${config.server.tcpPort}, metricsPort=${config.server.metricsPort}, kafka=${config.kafka.bootstrapServers}")

    // Create simple metrics registry
    val metricsRegistry = SimpleMetricsRegistry()

    // Create Kafka producer
    val producer = KafkaProducer(
        config = config.kafka,
        keySerializer = StringKafkaSerializer(),
        valueSerializer = StringKafkaSerializer(),
        metricsRegistry = metricsRegistry
    )

    // Create consumer manager (manages one consumer per groupId)
    val consumerManager = com.kafka.sidecar.server.consumer.ConsumerManager(
        config = config.kafka,
        keyDeserializer = StringKafkaDeserializer(),
        valueDeserializer = StringKafkaDeserializer(),
        metricsRegistry = metricsRegistry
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
    val metricsServer = MetricsServer(config.server.metricsPort, metricsRegistry)
    metricsServer.start()

    // Register shutdown hook
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info("Shutting down Kafka Sidecar")
        metricsServer.stop()
        tcpServer.stop()
        producer.close()
        consumerManager.close()
        topicAdminHandler.close()
        consumerGroupAdminHandler.close()
    })

    // Start TCP server (blocks)
    try {
        logger.info("All services started successfully")
        tcpServer.start()
    } catch (e: Exception) {
        logger.log(Level.SEVERE, "Error starting TCP server", e)
        metricsServer.stop()
        throw e
    }
}
