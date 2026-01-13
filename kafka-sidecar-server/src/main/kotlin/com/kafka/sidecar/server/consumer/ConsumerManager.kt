package com.kafka.sidecar.server.consumer

import com.kafka.sidecar.server.config.KafkaConfig
import com.kafka.sidecar.server.serialization.KafkaDeserializer
import io.github.oshai.kotlinlogging.KotlinLogging
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.ConcurrentHashMap

private val logger = KotlinLogging.logger {}

/**
 * Manages Kafka consumers per group ID
 *
 * Ensures one consumer instance per groupId to prevent conflicts
 */
class ConsumerManager<K : Any, V : Any>(
    private val config: KafkaConfig,
    private val keyDeserializer: KafkaDeserializer<K>,
    private val valueDeserializer: KafkaDeserializer<V>,
    private val meterRegistry: MeterRegistry? = null
) : AutoCloseable {

    private val consumers = ConcurrentHashMap<String, KafkaConsumer<K, V>>()
    private val mutex = Mutex()

    /**
     * Get or create consumer for group ID
     *
     * @param groupId Consumer group ID
     * @return Consumer instance for this group
     */
    suspend fun getConsumer(groupId: String): KafkaConsumer<K, V> {
        // Fast path: consumer already exists
        consumers[groupId]?.let { return it }

        // Slow path: create new consumer (with lock)
        return mutex.withLock {
            // Double-check after acquiring lock
            consumers[groupId]?.let { return it }

            // Create new consumer
            logger.info { "Creating new consumer for group: $groupId" }
            val consumer = KafkaConsumer(
                config = config.withGroupId(groupId),
                keyDeserializer = keyDeserializer,
                valueDeserializer = valueDeserializer,
                meterRegistry = meterRegistry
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
                logger.info { "Closing consumer for group: $groupId" }
                consumer.close()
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
     * Close all consumers
     */
    override fun close() {
        logger.info { "Closing all consumers (total: ${consumers.size})" }
        consumers.values.forEach { it.close() }
        consumers.clear()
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
