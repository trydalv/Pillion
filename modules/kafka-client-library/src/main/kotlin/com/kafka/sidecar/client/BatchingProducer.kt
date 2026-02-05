package com.kafka.sidecar.client

import com.kafka.sidecar.protocol.ProduceResponse
import com.kafka.sidecar.protocol.ProducerMessage
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

private val logger = Logger.getLogger("com.kafka.sidecar.client.BatchingProducer")

/**
 * Batching producer for client-side message batching
 *
 * Collects messages and flushes them when:
 * - Batch size reaches maxBatchSize
 * - Time since first message reaches maxBatchTime
 * - flush() is called manually
 *
 * @param client Kafka sidecar client
 * @param maxBatchSize Maximum messages per batch (default: 100)
 * @param maxBatchTime Maximum time to wait before flushing (default: 100ms)
 */
class BatchingProducer(
    private val client: KafkaSidecarClient,
    private val maxBatchSize: Int = 100,
    private val maxBatchTime: Duration = 100.milliseconds
) : AutoCloseable {

    private val batches = mutableMapOf<String, TopicBatch>()
    private val mutex = Mutex()
    private val flushChannel = Channel<String>(Channel.UNLIMITED)
    private val producerScope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private var closed = false

    init {
        // Start background flusher
        producerScope.launch {
            for (topic in flushChannel) {
                flushTopic(topic)
            }
        }
    }

    /**
     * Send message (batched)
     *
     * Message is added to batch and will be sent when batch conditions are met
     */
    suspend fun send(topic: String, message: ProducerMessage): CompletableDeferred<ProduceResponse> {
        if (closed) {
            throw IllegalStateException("BatchingProducer is closed")
        }

        val deferred = CompletableDeferred<ProduceResponse>()

        mutex.withLock {
            val batch = batches.getOrPut(topic) {
                TopicBatch(topic).also { newBatch ->
                    // Schedule flush after maxBatchTime
                    producerScope.launch {
                        delay(maxBatchTime)
                        flushChannel.send(topic)
                    }
                }
            }

            batch.add(message, deferred)

            // Flush if batch size reached
            if (batch.size >= maxBatchSize) {
                flushChannel.send(topic)
            }
        }

        return deferred
    }

    /**
     * Send message (batched, fire-and-forget)
     *
     * Returns immediately without waiting for response
     */
    suspend fun sendAsync(topic: String, message: ProducerMessage) {
        send(topic, message)
        // Don't wait for deferred
    }

    /**
     * Flush all pending batches
     *
     * Waits for all batches to be sent
     */
    suspend fun flush() {
        val topics = mutex.withLock {
            batches.keys.toList()
        }

        topics.forEach { topic ->
            flushTopic(topic)
        }
    }

    /**
     * Flush pending batch for specific topic
     */
    private suspend fun flushTopic(topic: String) {
        val batch = mutex.withLock {
            batches.remove(topic)
        } ?: return

        if (batch.isEmpty()) {
            return
        }

        logger.fine("Flushing batch for topic $topic: ${batch.size} messages")

        try {
            val response = client.produce(topic, batch.messages)

            // Complete all deferreds with response
            if (response.success == batch.size) {
                // All succeeded
                batch.deferreds.forEach { it.complete(response) }
            } else if (response.failed == batch.size) {
                // All failed
                val error = KafkaSidecarException("Batch produce failed: ${response.errors.firstOrNull() ?: "Unknown error"}")
                batch.deferreds.forEach { it.completeExceptionally(error) }
            } else {
                // Partial success - complete all with response, let caller handle errors
                batch.deferreds.forEach { it.complete(response) }
            }
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error flushing batch for topic $topic", e)
            batch.deferreds.forEach { it.completeExceptionally(e) }
        }
    }

    /**
     * Get statistics
     */
    fun getStats(): BatchingStats {
        return BatchingStats(
            pendingBatches = batches.size,
            pendingMessages = batches.values.sumOf { it.size }
        )
    }

    /**
     * Close producer and flush all pending messages
     */
    override fun close() {
        if (closed) return
        closed = true

        logger.info("Closing batching producer, flushing pending batches")

        runBlocking {
            flush()
        }

        flushChannel.close()
        producerScope.cancel()
    }

    /**
     * Batch for a single topic
     */
    private class TopicBatch(val topic: String) {
        val messages = mutableListOf<ProducerMessage>()
        val deferreds = mutableListOf<CompletableDeferred<ProduceResponse>>()

        val size: Int get() = messages.size

        fun add(message: ProducerMessage, deferred: CompletableDeferred<ProduceResponse>) {
            messages.add(message)
            deferreds.add(deferred)
        }

        fun isEmpty(): Boolean = messages.isEmpty()
    }
}

/**
 * Batching statistics
 */
data class BatchingStats(
    val pendingBatches: Int,
    val pendingMessages: Int
)
