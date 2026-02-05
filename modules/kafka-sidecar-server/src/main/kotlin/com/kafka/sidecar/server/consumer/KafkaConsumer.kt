package com.kafka.sidecar.server.consumer

import com.kafka.sidecar.server.config.KafkaConfig
import com.kafka.sidecar.server.config.getRackId
import com.kafka.sidecar.server.serialization.KafkaDeserializer
import com.kafka.sidecar.server.metrics.SimpleMetricsRegistry
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.withContext
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.consumer.KafkaConsumer")

/**
 * Kotlin-native Kafka consumer with Flow support
 */
class KafkaConsumer<K : Any, V : Any>(
    private val config: KafkaConfig,
    private val keyDeserializer: KafkaDeserializer<K>,
    private val valueDeserializer: KafkaDeserializer<V>,
    private val metricsRegistry: SimpleMetricsRegistry? = null
) : AutoCloseable {

    private val consumer: org.apache.kafka.clients.consumer.KafkaConsumer<ByteArray, ByteArray>
    private val closed = AtomicBoolean(false)

    // Metrics
    private val messagesConsumed = ConcurrentHashMap<String, Long>()

    init {
        val props = buildConsumerProperties()
        consumer = org.apache.kafka.clients.consumer.KafkaConsumer(props)
        logger.info("Kafka consumer initialized with bootstrap servers: ${config.bootstrapServers}")
    }

    /**
     * Consume messages as a Kotlin Flow
     *
     * Example:
     * ```kotlin
     * kafkaConsumer.consume(listOf("orders"))
     *     .filter { it.value.amount > 100 }
     *     .collect { record ->
     *         processOrder(record)
     *         kafkaConsumer.commit(record)
     *     }
     * ```
     */
    fun consume(
        topics: List<String>,
        pollTimeout: Duration = Duration.ofMillis(1000)
    ): Flow<KafkaRecord<K, V>> = callbackFlow {
        logger.info("Starting to consume from topics: $topics")
        consumer.subscribe(topics)

        try {
            while (!closed.get()) {
                val records = withContext(Dispatchers.IO) {
                    consumer.poll(pollTimeout)
                }

                for (record in records) {
                    val kafkaRecord = mapToKafkaRecord(record)
                    recordConsumed(record.topic())
                    send(kafkaRecord)
                }
            }
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error consuming messages", e)
            close(e)
        }

        awaitClose {
            logger.info("Closing consumer flow for topics: $topics")
        }
    }

    /**
     * Consume messages in batches
     */
    suspend fun consumeBatch(
        topics: List<String>,
        pollTimeout: Duration = Duration.ofMillis(1000),
        maxRecords: Int = 500
    ): List<KafkaRecord<K, V>> = withContext(Dispatchers.IO) {
        if (consumer.subscription().isEmpty()) {
            consumer.subscribe(topics)
        }

        val records = consumer.poll(pollTimeout)
        val result = records.take(maxRecords).map { record ->
            recordConsumed(record.topic())
            mapToKafkaRecord(record)
        }

        logger.fine("Consumed ${result.size} messages from topics: $topics")
        result
    }

    /**
     * Commit offsets for a specific record
     */
    suspend fun commit(record: KafkaRecord<K, V>): Unit = withContext(Dispatchers.IO) {
        val offsets = mapOf(
            TopicPartition(record.topic, record.partition) to
                    OffsetAndMetadata(record.offset + 1)
        )
        consumer.commitSync(offsets)
        logger.fine("Committed offset ${record.offset + 1} for topic ${record.topic}, partition ${record.partition}")
    }

    /**
     * Commit all consumed offsets
     */
    suspend fun commit(): Unit = withContext(Dispatchers.IO) {
        consumer.commitSync()
        logger.fine("Committed all consumed offsets")
    }

    /**
     * Commit specific offsets
     */
    suspend fun commit(offsets: Map<TopicPartition, OffsetAndMetadata>): Unit = withContext(Dispatchers.IO) {
        consumer.commitSync(offsets)
        logger.fine("Committed offsets: $offsets")
    }

    /**
     * Seek to a specific offset
     */
    suspend fun seek(topic: String, partition: Int, offset: Long): Unit = withContext(Dispatchers.IO) {
        val topicPartition = TopicPartition(topic, partition)
        consumer.seek(topicPartition, offset)
        logger.info("Seeked to offset $offset for topic $topic, partition $partition")
    }

    /**
     * Seek to beginning of all assigned partitions
     */
    suspend fun seekToBeginning(topics: List<String>): Unit = withContext(Dispatchers.IO) {
        val partitions = topics.flatMap { topic ->
            consumer.partitionsFor(topic).map { TopicPartition(it.topic(), it.partition()) }
        }
        consumer.seekToBeginning(partitions)
        logger.info("Seeked to beginning for topics: $topics")
    }

    /**
     * Get current consumer lag
     */
    suspend fun getLag(): Map<TopicPartition, Long> = withContext(Dispatchers.IO) {
        val assignment = consumer.assignment()
        val endOffsets = consumer.endOffsets(assignment)
        val currentOffsets = assignment.associateWith { consumer.position(it) }

        assignment.associateWith { partition ->
            val endOffset = endOffsets[partition] ?: 0L
            val currentOffset = currentOffsets[partition] ?: 0L
            endOffset - currentOffset
        }
    }

    /**
     * Get metrics for a topic
     */
    fun getMetrics(topic: String): ConsumerMetrics {
        return ConsumerMetrics(
            messagesConsumed = messagesConsumed.getOrDefault(topic, 0)
        )
    }

    override fun close() {
        if (closed.compareAndSet(false, true)) {
            logger.info("Closing Kafka consumer")
            consumer.close()
        }
    }

    private fun buildConsumerProperties(): Map<String, Any> {
        val props = mutableMapOf<String, Any>()

        // Bootstrap servers
        props[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = config.bootstrapServers

        // Deserializers (we use ByteArray internally)
        props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = ByteArrayDeserializer::class.java.name
        props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = ByteArrayDeserializer::class.java.name

        // Consumer config
        props.putAll(config.consumer.toProperties())

        // Rack awareness
        config.rack.getRackId()?.let { rackId ->
            props[ConsumerConfig.CLIENT_RACK_CONFIG] = rackId
            logger.info("Rack awareness enabled: client.rack=$rackId")
        }

        return props
    }

    private fun mapToKafkaRecord(record: ConsumerRecord<ByteArray, ByteArray>): KafkaRecord<K, V> {
        val key = record.key()?.let { keyDeserializer.deserialize(record.topic(), it) }
        val value = valueDeserializer.deserialize(record.topic(), record.value())

        val headers = record.headers().associate { header ->
            header.key() to String(header.value())
        }

        return KafkaRecord(
            topic = record.topic(),
            partition = record.partition(),
            offset = record.offset(),
            timestamp = record.timestamp(),
            key = key,
            value = value,
            headers = headers
        )
    }

    private fun recordConsumed(topic: String) {
        messagesConsumed.compute(topic) { _, current -> (current ?: 0) + 1 }
        metricsRegistry?.incrementCounter("kafka.consumer.messages.received", mapOf("topic" to topic))
    }
}

/**
 * Kafka record with typed key and value
 */
data class KafkaRecord<K : Any, V : Any>(
    val topic: String,
    val partition: Int,
    val offset: Long,
    val timestamp: Long,
    val key: K?,
    val value: V,
    val headers: Map<String, String> = emptyMap()
)

/**
 * Consumer metrics
 */
data class ConsumerMetrics(
    val messagesConsumed: Long
)
