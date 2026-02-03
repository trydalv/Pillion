package com.kafka.sidecar.server.config

import kotlinx.serialization.Serializable

/**
 * Type-safe Kafka configuration using Kotlin data classes
 */
@Serializable
data class KafkaConfig(
    val bootstrapServers: String,
    val producer: ProducerConfig = ProducerConfig(),
    val consumer: ConsumerConfig = ConsumerConfig(),
    val rack: RackConfig = RackConfig()
)

@Serializable
data class ProducerConfig(
    // Platform-enforced settings (cannot be overridden)
    val compressionType: CompressionType = CompressionType.LZ4,
    val acks: Acks = Acks.ALL,
    val enableIdempotence: Boolean = true,

    // Tunable settings
    val lingerMs: Long = 10,
    val batchSize: Int = 16384,
    val maxInFlightRequestsPerConnection: Int = 5,
    val retries: Int = Int.MAX_VALUE,
    val requestTimeoutMs: Int = 30000,
    val deliveryTimeoutMs: Int = 120000,

    // Optional custom properties
    val customProperties: Map<String, String> = emptyMap()
) {
    /**
     * Convert to Kafka Properties
     */
    fun toProperties(): Map<String, Any> = buildMap {
        put("compression.type", compressionType.value)
        put("acks", acks.value)
        put("enable.idempotence", enableIdempotence)
        put("linger.ms", lingerMs)
        put("batch.size", batchSize)
        put("max.in.flight.requests.per.connection", maxInFlightRequestsPerConnection)
        put("retries", retries)
        put("request.timeout.ms", requestTimeoutMs)
        put("delivery.timeout.ms", deliveryTimeoutMs)
        putAll(customProperties)
    }
}

@Serializable
data class ConsumerConfig(
    // Platform-enforced settings
    val enableAutoCommit: Boolean = false,
    val isolationLevel: IsolationLevel = IsolationLevel.READ_COMMITTED,
    val autoOffsetReset: AutoOffsetReset = AutoOffsetReset.EARLIEST,

    // Tunable settings
    val groupId: String = "default-group",
    val sessionTimeoutMs: Int = 10000,
    val heartbeatIntervalMs: Int = 3000,
    val maxPollRecords: Int = 500,
    val maxPollIntervalMs: Int = 300000,
    val fetchMinBytes: Int = 1,
    val fetchMaxWaitMs: Int = 500,

    // Optional custom properties
    val customProperties: Map<String, String> = emptyMap()
) {
    /**
     * Convert to Kafka Properties
     */
    fun toProperties(): Map<String, Any> = buildMap {
        put("enable.auto.commit", enableAutoCommit)
        put("isolation.level", isolationLevel.value)
        put("auto.offset.reset", autoOffsetReset.value)
        put("group.id", groupId)
        put("session.timeout.ms", sessionTimeoutMs)
        put("heartbeat.interval.ms", heartbeatIntervalMs)
        put("max.poll.records", maxPollRecords)
        put("max.poll.interval.ms", maxPollIntervalMs)
        put("fetch.min.bytes", fetchMinBytes)
        put("fetch.max.wait.ms", fetchMaxWaitMs)
        putAll(customProperties)
    }
}

@Serializable
data class RackConfig(
    val enabled: Boolean = false,
    val source: RackSource = RackSource.ENV,
    val envVar: String = "POD_ZONE",
    val staticValue: String? = null
)

@Serializable
enum class CompressionType(val value: String) {
    NONE("none"),
    GZIP("gzip"),
    SNAPPY("snappy"),
    LZ4("lz4"),
    ZSTD("zstd")
}

@Serializable
enum class Acks(val value: String) {
    ZERO("0"),
    ONE("1"),
    ALL("all")
}

@Serializable
enum class IsolationLevel(val value: String) {
    READ_UNCOMMITTED("read_uncommitted"),
    READ_COMMITTED("read_committed")
}

@Serializable
enum class AutoOffsetReset(val value: String) {
    EARLIEST("earliest"),
    LATEST("latest"),
    NONE("none")
}

@Serializable
enum class RackSource {
    ENV,
    STATIC,
    DISABLED
}

/**
 * Helper to apply rack awareness
 */
fun RackConfig.getRackId(): String? {
    if (!enabled) return null

    return when (source) {
        RackSource.ENV -> System.getenv(envVar)
        RackSource.STATIC -> staticValue
        RackSource.DISABLED -> null
    }
}
