package com.kafka.sidecar.server.handlers

import com.kafka.sidecar.protocol.*
import com.kafka.sidecar.server.config.KafkaConfig
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.common.config.ConfigResource
import java.util.Properties
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.handlers.TopicAdminHandler")

/**
 * Handler for topic admin operations (read-only)
 *
 * Provides list and describe operations for Kafka topics.
 * Topic creation/deletion is handled by infrastructure/CI-CD.
 */
class TopicAdminHandler(
    private val kafkaConfig: KafkaConfig
) : AutoCloseable {

    private val adminClient: AdminClient

    init {
        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaConfig.bootstrapServers)
            put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000)
            put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 60000)
        }
        adminClient = AdminClient.create(props)
        logger.info("Topic admin handler (read-only) initialized with bootstrap servers: ${kafkaConfig.bootstrapServers}")
    }

    /**
     * List all Kafka topics
     */
    suspend fun handle(request: ListTopicsRequest): ListTopicsResponse = withContext(Dispatchers.IO) {
        logger.fine("Listing topics (includeInternal: ${request.includeInternal})")

        return@withContext try {
            val listings = adminClient.listTopics().listings().get()

            val topics = listings
                .filter { !it.isInternal || request.includeInternal }
                .map { it.name() }
                .sorted()

            logger.fine("Found ${topics.size} topics")
            ListTopicsResponse(topics = topics)
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Failed to list topics", e)
            ListTopicsResponse(topics = emptyList())
        }
    }

    /**
     * Describe a Kafka topic
     */
    suspend fun handle(request: DescribeTopicRequest): DescribeTopicResponse = withContext(Dispatchers.IO) {
        logger.fine("Describing topic: ${request.name}")

        return@withContext try {
            // Get topic description
            val description = adminClient.describeTopics(listOf(request.name))
                .allTopicNames()
                .get()[request.name]
                ?: throw IllegalArgumentException("Topic '${request.name}' not found")

            // Get topic configs
            val configResource = ConfigResource(ConfigResource.Type.TOPIC, request.name)
            val configEntries = adminClient.describeConfigs(listOf(configResource))
                .all()
                .get()[configResource]
                ?.entries()
                ?.associate { it.name() to it.value() }
                ?: emptyMap()

            // Extract partition info
            val partitionInfoList = description.partitions().map { partition ->
                PartitionInfo(
                    partition = partition.partition(),
                    leader = partition.leader()?.id() ?: -1,
                    replicas = partition.replicas().map { it.id() },
                    isr = partition.isr().map { it.id() }
                )
            }

            logger.fine("Topic ${request.name} has ${description.partitions().size} partitions")

            DescribeTopicResponse(
                name = description.name(),
                partitions = description.partitions().size,
                replicationFactor = description.partitions().firstOrNull()?.replicas()?.size?.toShort() ?: 1,
                configs = configEntries,
                partitionInfo = partitionInfoList
            )
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Failed to describe topic: ${request.name}", e)
            throw e
        }
    }

    override fun close() {
        logger.info("Closing topic admin handler")
        adminClient.close()
    }
}
