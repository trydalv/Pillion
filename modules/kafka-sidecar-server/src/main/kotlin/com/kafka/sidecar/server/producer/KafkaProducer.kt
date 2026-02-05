package com.kafka.sidecar.server.producer

import com.kafka.sidecar.server.config.KafkaConfig
import com.kafka.sidecar.server.config.getRackId
import com.kafka.sidecar.server.serialization.KafkaSerializer
import com.kafka.sidecar.server.metrics.SimpleMetricsRegistry
import kotlinx.coroutines.*
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.serialization.ByteArraySerializer
import java.util.concurrent.ConcurrentHashMap
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

private val logger = Logger.getLogger("com.kafka.sidecar.server.producer.KafkaProducer")

/**
 * Kotlin-native Kafka producer with coroutines support
 */
class KafkaProducer<K : Any, V : Any>(
    private val config: KafkaConfig,
    private val keySerializer: KafkaSerializer<K>,
    private val valueSerializer: KafkaSerializer<V>,
    private val metricsRegistry: SimpleMetricsRegistry? = null
) : AutoCloseable {

    private val producer: org.apache.kafka.clients.producer.KafkaProducer<ByteArray, ByteArray>

    // Metrics
    private val messagesProduced = ConcurrentHashMap<String, Long>()
    private val messagesFailed = ConcurrentHashMap<String, Long>()

    init {
        val props = buildProducerProperties()
        producer = org.apache.kafka.clients.producer.KafkaProducer(props)
        logger.info("Kafka producer initialized with bootstrap servers: ${config.bootstrapServers}")
    }

    /**
     * Send a message and suspend until delivery confirmation
     */
    suspend fun send(
        topic: String,
        key: K? = null,
        value: V,
        headers: Map<String, String> = emptyMap()
    ): RecordMetadata = withContext(Dispatchers.IO) {
        suspendCancellableCoroutine { continuation ->
            try {
                val record = buildProducerRecord(topic, key, value, headers)

                producer.send(record) { metadata, exception ->
                    if (exception != null) {
                        logger.log(Level.SEVERE, "Failed to produce message to topic $topic", exception)
                        recordFailure(topic)
                        continuation.resumeWithException(exception)
                    } else {
                        logger.fine("Message produced to topic $topic, partition ${metadata.partition()}, offset ${metadata.offset()}")
                        recordSuccess(topic)
                        continuation.resume(metadata)
                    }
                }
            } catch (e: Exception) {
                logger.log(Level.SEVERE, "Error preparing message for topic $topic", e)
                recordFailure(topic)
                continuation.resumeWithException(e)
            }
        }
    }

    /**
     * Send a message asynchronously (fire and forget)
     * Returns a Deferred that can be awaited later
     */
    fun sendAsync(
        topic: String,
        key: K? = null,
        value: V,
        headers: Map<String, String> = emptyMap()
    ): Deferred<RecordMetadata> = CoroutineScope(Dispatchers.IO).async {
        send(topic, key, value, headers)
    }

    /**
     * Send multiple messages in a batch
     */
    suspend fun sendBatch(
        topic: String,
        messages: List<ProducerMessage<K, V>>
    ): BatchProduceResult = coroutineScope {
        val results = messages.map { msg ->
            async(Dispatchers.IO) {
                try {
                    val metadata = send(topic, msg.key, msg.value, msg.headers)
                    ProduceSuccess(metadata)
                } catch (e: Exception) {
                    ProduceFailure(msg, e)
                }
            }
        }

        val completed = results.awaitAll()
        val success = completed.filterIsInstance<ProduceSuccess>()
        val failed = completed.filterIsInstance<ProduceFailure>()

        BatchProduceResult(
            success = success.size,
            failed = failed.size,
            failures = failed
        )
    }

    /**
     * Flush pending messages
     */
    suspend fun flush(timeout: Duration = 30.seconds): Unit = withContext(Dispatchers.IO) {
        withTimeout(timeout) {
            producer.flush()
        }
    }

    /**
     * Get metrics for a topic
     */
    fun getMetrics(topic: String): ProducerMetrics {
        return ProducerMetrics(
            messagesProduced = messagesProduced.getOrDefault(topic, 0),
            messagesFailed = messagesFailed.getOrDefault(topic, 0)
        )
    }

    override fun close() {
        logger.info("Closing Kafka producer")
        producer.close()
    }

    private fun buildProducerProperties(): Map<String, Any> {
        val props = mutableMapOf<String, Any>()

        // Bootstrap servers
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = config.bootstrapServers

        // Serializers (we use ByteArray internally)
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = ByteArraySerializer::class.java.name
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = ByteArraySerializer::class.java.name

        // Producer config
        props.putAll(config.producer.toProperties())

        // Rack awareness
        config.rack.getRackId()?.let { rackId ->
            props["client.rack"] = rackId
            logger.info("Rack awareness enabled: client.rack=$rackId")
        }

        return props
    }

    private fun buildProducerRecord(
        topic: String,
        key: K?,
        value: V,
        headers: Map<String, String>
    ): ProducerRecord<ByteArray, ByteArray> {
        val keyBytes = key?.let { keySerializer.serialize(topic, it) }
        val valueBytes = valueSerializer.serialize(topic, value)

        val record = ProducerRecord<ByteArray, ByteArray>(topic, keyBytes, valueBytes)

        // Add headers
        headers.forEach { (k, v) ->
            record.headers().add(k, v.toByteArray())
        }

        return record
    }

    private fun recordSuccess(topic: String) {
        messagesProduced.compute(topic) { _, current -> (current ?: 0) + 1 }
        metricsRegistry?.incrementCounter("kafka.producer.messages.sent", mapOf("topic" to topic))
    }

    private fun recordFailure(topic: String) {
        messagesFailed.compute(topic) { _, current -> (current ?: 0) + 1 }
        metricsRegistry?.incrementCounter("kafka.producer.messages.failed", mapOf("topic" to topic))
    }
}

/**
 * Data class for producer messages
 */
data class ProducerMessage<K : Any, V : Any>(
    val key: K? = null,
    val value: V,
    val headers: Map<String, String> = emptyMap()
)

/**
 * Result of batch produce operation
 */
data class BatchProduceResult(
    val success: Int,
    val failed: Int,
    val failures: List<ProduceFailure>
)

sealed interface ProduceResult
data class ProduceSuccess(val metadata: RecordMetadata) : ProduceResult
data class ProduceFailure(val message: ProducerMessage<*, *>, val exception: Exception) : ProduceResult

/**
 * Producer metrics
 */
data class ProducerMetrics(
    val messagesProduced: Long,
    val messagesFailed: Long
)
