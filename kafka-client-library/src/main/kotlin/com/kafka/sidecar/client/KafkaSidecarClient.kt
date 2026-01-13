package com.kafka.sidecar.client

import com.kafka.sidecar.protocol.*
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.isActive
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private val logger = KotlinLogging.logger {}

/**
 * Client for Kafka Sidecar Kotlin Native TCP
 *
 * Provides type-safe API for producing, consuming, and committing Kafka messages
 * via the native TCP sidecar.
 *
 * @param host Sidecar host (default: localhost for same-pod)
 * @param port Sidecar TCP port (default: 7000 - custom binary protocol)
 * @param maxConnections Maximum connections in pool (default: 10)
 */
class KafkaSidecarClient(
    host: String = "localhost",
    port: Int = 7000,  // Custom binary TCP protocol
    maxConnections: Int = 10
) : AutoCloseable {

    private val connectionPool = ConnectionPool(host, port, maxConnections)
    private val requestIdGenerator = AtomicInteger(0)

    /**
     * Produce messages to a topic
     *
     * @param topic Target Kafka topic
     * @param messages List of messages to produce
     * @return Response with success/failed counts
     */
    suspend fun produce(
        topic: String,
        messages: List<ProducerMessage>
    ): ProduceResponse {
        logger.debug { "Producing ${messages.size} messages to topic: $topic" }

        val request = ProduceRequest(topic, messages)
        return sendRequest(MessageType.PRODUCE_REQUEST, request)
    }

    /**
     * Produce single message (convenience method)
     */
    suspend fun produce(topic: String, key: String?, value: String): ProduceResponse {
        return produce(topic, listOf(ProducerMessage(key, value)))
    }

    /**
     * Consume messages from topics (batch mode)
     *
     * @param topics List of topics to consume from
     * @param groupId Consumer group ID
     * @param timeout Poll timeout in milliseconds
     * @param maxMessages Maximum messages to return
     * @return Response with consumed messages
     */
    suspend fun consume(
        topics: List<String>,
        groupId: String,
        timeout: Long = 5000,
        maxMessages: Int = 100
    ): ConsumeResponse {
        logger.debug { "Consuming from topics: $topics, groupId: $groupId" }

        val request = ConsumeRequest(topics, groupId, timeout, maxMessages)
        return sendRequest(MessageType.CONSUME_REQUEST, request)
    }

    /**
     * Consume messages as a Flow (streaming mode)
     *
     * Continuously polls for messages and emits them as a Flow.
     * Useful for long-running consumers.
     *
     * @param topics List of topics to consume from
     * @param groupId Consumer group ID
     * @param pollInterval Interval between polls when no messages
     * @return Flow of Kafka messages
     */
    fun consumeFlow(
        topics: List<String>,
        groupId: String,
        pollInterval: Duration = 1.seconds
    ): Flow<KafkaMessage> = flow {
        logger.info { "Starting consume flow for topics: $topics, groupId: $groupId" }

        while (currentCoroutineContext().isActive) {
            val response = consume(topics, groupId)

            if (response.messages.isNotEmpty()) {
                response.messages.forEach { emit(it) }
            } else {
                // No messages, wait before next poll
                delay(pollInterval)
            }
        }

        logger.info { "Consume flow stopped for topics: $topics" }
    }

    /**
     * Commit consumer offsets
     *
     * @param groupId Consumer group ID
     * @param topics List of topics (for metadata)
     * @param offsets Specific offsets to commit (empty = commit all)
     * @return Commit response with status
     */
    suspend fun commit(
        groupId: String,
        topics: List<String>,
        offsets: List<OffsetSpec> = emptyList()
    ): CommitResponse {
        logger.debug { "Committing offsets for groupId: $groupId, topics: $topics" }

        val request = CommitRequest(groupId, topics, offsets)
        return sendRequest(MessageType.COMMIT_REQUEST, request)
    }

    /**
     * Health check
     *
     * @return Health response with status
     */
    suspend fun health(): HealthResponse {
        logger.debug { "Checking sidecar health" }

        val request = HealthRequest()
        return sendRequest(MessageType.HEALTH_REQUEST, request)
    }

    /**
     * Send request and receive response
     *
     * Generic method for sending typed requests and receiving typed responses
     */
    private suspend inline fun <reified Req : Any, reified Res : Any> sendRequest(
        messageType: MessageType,
        request: Req
    ): Res {
        val requestId = requestIdGenerator.incrementAndGet()

        // Serialize request
        val payload = Serialization.serialize(request)
        val message = Message(
            type = messageType.value,
            requestId = requestId,
            payload = payload
        )

        // Acquire connection from pool
        val connection = connectionPool.acquire()

        try {
            // Send request
            connection.send(message)

            // Receive response
            val response = connection.receive()

            // Check for error response
            if (response.type == MessageType.ERROR_RESPONSE.value) {
                val error = Serialization.deserialize<ErrorResponse>(response.payload)
                throw KafkaSidecarException("Server error [${error.code}]: ${error.message}")
            }

            // Deserialize response
            return Serialization.deserialize(response.payload)
        } catch (e: Exception) {
            // Close connection on error
            connection.close()
            throw e
        } finally {
            // Return connection to pool
            connectionPool.release(connection)
        }
    }

    /**
     * Get connection pool statistics
     */
    fun getPoolStats(): PoolStats = connectionPool.getStats()

    /**
     * Create batching producer for client-side batching
     *
     * @param maxBatchSize Maximum messages per batch (default: 100)
     * @param maxBatchTime Maximum time to wait before flushing (default: 100ms)
     * @return BatchingProducer instance
     */
    fun createBatchingProducer(
        maxBatchSize: Int = 100,
        maxBatchTime: Duration = 100.milliseconds
    ): BatchingProducer {
        return BatchingProducer(this, maxBatchSize, maxBatchTime)
    }

    // Admin Operations - Topics

    /**
     * Create a new Kafka topic
     */
    suspend fun createTopic(
        name: String,
        partitions: Int = 1,
        replicationFactor: Short = 1,
        configs: Map<String, String> = emptyMap()
    ): CreateTopicResponse {
        logger.debug { "Creating topic: $name (partitions: $partitions)" }

        val request = CreateTopicRequest(name, partitions, replicationFactor, configs)
        return sendRequest(MessageType.CREATE_TOPIC_REQUEST, request)
    }

    /**
     * List all Kafka topics
     */
    suspend fun listTopics(includeInternal: Boolean = false): ListTopicsResponse {
        logger.debug { "Listing topics (includeInternal: $includeInternal)" }

        val request = ListTopicsRequest(includeInternal)
        return sendRequest(MessageType.LIST_TOPICS_REQUEST, request)
    }

    /**
     * Describe a Kafka topic
     */
    suspend fun describeTopic(name: String): DescribeTopicResponse {
        logger.debug { "Describing topic: $name" }

        val request = DescribeTopicRequest(name)
        return sendRequest(MessageType.DESCRIBE_TOPIC_REQUEST, request)
    }

    /**
     * Delete a Kafka topic
     */
    suspend fun deleteTopic(name: String): DeleteTopicResponse {
        logger.debug { "Deleting topic: $name" }

        val request = DeleteTopicRequest(name)
        return sendRequest(MessageType.DELETE_TOPIC_REQUEST, request)
    }

    // Admin Operations - Consumer Groups

    /**
     * List all consumer groups
     */
    suspend fun listConsumerGroups(): ListConsumerGroupsResponse {
        logger.debug { "Listing consumer groups" }

        val request = ListConsumerGroupsRequest()
        return sendRequest(MessageType.LIST_CONSUMER_GROUPS_REQUEST, request)
    }

    /**
     * Describe a consumer group
     */
    suspend fun describeConsumerGroup(groupId: String): DescribeConsumerGroupResponse {
        logger.debug { "Describing consumer group: $groupId" }

        val request = DescribeConsumerGroupRequest(groupId)
        return sendRequest(MessageType.DESCRIBE_CONSUMER_GROUP_REQUEST, request)
    }

    /**
     * Close client and all connections
     */
    override fun close() {
        logger.info { "Closing Kafka sidecar client" }
        connectionPool.close()
    }
}

/**
 * Exception thrown by Kafka sidecar client
 */
class KafkaSidecarException(message: String, cause: Throwable? = null) : Exception(message, cause)
