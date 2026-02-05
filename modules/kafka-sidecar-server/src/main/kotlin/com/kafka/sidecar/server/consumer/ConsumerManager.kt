package com.kafka.sidecar.server.consumer

import com.kafka.sidecar.server.config.KafkaConfig
import com.kafka.sidecar.server.serialization.KafkaDeserializer
import com.kafka.sidecar.server.metrics.SimpleMetricsRegistry
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.ConcurrentHashMap
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes

private val logger = Logger.getLogger("com.kafka.sidecar.server.consumer.ConsumerManager")

/**
 * Manages Kafka consumers per group ID
 *
 * Ensures one consumer instance per groupId to prevent conflicts.
 * Automatically closes idle consumers to prevent memory leaks.
 *
 * @param config Kafka configuration
 * @param keyDeserializer Key deserializer
 * @param valueDeserializer Value deserializer
 * @param metricsRegistry Optional metrics registry for metrics
 * @param idleTimeout Time before idle consumer is closed (default: 15 minutes)
 * @param cleanupInterval How often to check for idle consumers (default: 5 minutes)
 */
class ConsumerManager<K : Any, V : Any>(
    private val config: KafkaConfig,
    private val keyDeserializer: KafkaDeserializer<K>,
    private val valueDeserializer: KafkaDeserializer<V>,
    private val metricsRegistry: SimpleMetricsRegistry? = null,
    private val idleTimeout: Duration = 15.minutes,
    private val cleanupInterval: Duration = 5.minutes
) : AutoCloseable {

    private val consumers = ConcurrentHashMap<String, KafkaConsumer<K, V>>()
    private val lastUsed = ConcurrentHashMap<String, Long>()
    private val mutex = Mutex()
    private val cleanupScope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    init {
        // Start background cleanup task
        startCleanupTask()
    }

    /**
     * Get or create consumer for group ID
     *
     * Updates last usage timestamp for idle cleanup.
     *
     * @param groupId Consumer group ID
     * @return Consumer instance for this group
     */
    suspend fun getConsumer(groupId: String): KafkaConsumer<K, V> {
        // Update last used timestamp
        lastUsed[groupId] = System.currentTimeMillis()

        // Fast path: consumer already exists
        consumers[groupId]?.let { return it }

        // Slow path: create new consumer (with lock)
        return mutex.withLock {
            // Double-check after acquiring lock
            consumers[groupId]?.let { return it }

            // Create new consumer
            logger.info("Creating new consumer for group: $groupId")
            val consumer = KafkaConsumer(
                config = config.withGroupId(groupId),
                keyDeserializer = keyDeserializer,
                valueDeserializer = valueDeserializer,
                metricsRegistry = metricsRegistry
            )

            consumers[groupId] = consumer
            consumer
        }
    }

    /**
     * Remove and close consumer for group ID
     *
     * @param groupId Consumer group ID
     */
    suspend fun removeConsumer(groupId: String) {
        mutex.withLock {
            consumers.remove(groupId)?.let { consumer ->
                logger.info("Closing consumer for group: $groupId")
                consumer.close()
            }
            lastUsed.remove(groupId)
        }
    }

    /**
     * Start background task to clean up idle consumers
     */
    private fun startCleanupTask() {
        cleanupScope.launch {
            logger.info("Starting consumer idle cleanup task (interval: $cleanupInterval, timeout: $idleTimeout)")

            while (isActive) {
                delay(cleanupInterval)

                try {
                    cleanupIdleConsumers()
                } catch (e: Exception) {
                    logger.log(Level.SEVERE, "Error during consumer cleanup", e)
                }
            }
        }
    }

    /**
     * Clean up idle consumers that haven't been used recently
     */
    private suspend fun cleanupIdleConsumers() {
        val now = System.currentTimeMillis()
        val idleTimeoutMs = idleTimeout.inWholeMilliseconds

        // Find idle consumers
        val idleGroupIds = lastUsed
            .filterValues { lastUsedTime -> now - lastUsedTime > idleTimeoutMs }
            .keys
            .toList()

        if (idleGroupIds.isNotEmpty()) {
            logger.info("Found ${idleGroupIds.size} idle consumers to clean up: $idleGroupIds")

            // Remove idle consumers
            idleGroupIds.forEach { groupId ->
                try {
                    removeConsumer(groupId)
                    logger.info("Cleaned up idle consumer for group: $groupId")
                } catch (e: Exception) {
                    logger.log(Level.SEVERE, "Error cleaning up consumer for group: $groupId", e)
                }
            }
        }
    }

    /**
     * Get statistics for all consumers
     */
    fun getStats(): Map<String, ConsumerStats> {
        return consumers.mapValues { (groupId, consumer) ->
            ConsumerStats(
                groupId = groupId,
                subscribed = true // Would need to track this
            )
        }
    }

    /**
     * Close all consumers and stop cleanup task
     */
    override fun close() {
        logger.info("Closing all consumers (total: ${consumers.size})")

        // Cancel cleanup task
        cleanupScope.cancel()

        // Close all consumers
        consumers.values.forEach { it.close() }
        consumers.clear()
        lastUsed.clear()
    }
}

/**
 * Consumer statistics
 */
data class ConsumerStats(
    val groupId: String,
    val subscribed: Boolean
)

/**
 * Extension to add groupId to config
 */
private fun KafkaConfig.withGroupId(groupId: String): KafkaConfig {
    return this.copy(
        consumer = this.consumer.copy(
            groupId = groupId
        )
    )
}
