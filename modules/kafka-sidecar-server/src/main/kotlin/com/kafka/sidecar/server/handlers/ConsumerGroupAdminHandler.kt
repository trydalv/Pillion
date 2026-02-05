package com.kafka.sidecar.server.handlers

import com.kafka.sidecar.protocol.*
import com.kafka.sidecar.server.config.KafkaConfig
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import java.util.Properties
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.handlers.ConsumerGroupAdminHandler")

/**
 * Handler for consumer group admin operations
 *
 * Provides list and describe operations for Kafka consumer groups
 */
class ConsumerGroupAdminHandler(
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
        logger.info("Consumer group admin handler initialized with bootstrap servers: ${kafkaConfig.bootstrapServers}")
    }

    /**
     * List all consumer groups
     */
    suspend fun handle(request: ListConsumerGroupsRequest): ListConsumerGroupsResponse = withContext(Dispatchers.IO) {
        logger.fine("Listing consumer groups")

        return@withContext try {
            val listings = adminClient.listConsumerGroups().all().get()

            val groups = listings.map { listing ->
                ConsumerGroupListing(
                    groupId = listing.groupId(),
                    isSimpleConsumerGroup = listing.isSimpleConsumerGroup
                )
            }.sortedBy { it.groupId }

            logger.fine("Found ${groups.size} consumer groups")
            ListConsumerGroupsResponse(groups = groups)
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Failed to list consumer groups", e)
            ListConsumerGroupsResponse(groups = emptyList())
        }
    }

    /**
     * Describe a consumer group
     */
    suspend fun handle(request: DescribeConsumerGroupRequest): DescribeConsumerGroupResponse = withContext(Dispatchers.IO) {
        logger.fine("Describing consumer group: ${request.groupId}")

        return@withContext try {
            val description = adminClient.describeConsumerGroups(listOf(request.groupId))
                .all()
                .get()[request.groupId]
                ?: throw IllegalArgumentException("Consumer group '${request.groupId}' not found")

            // Extract member information
            val members = description.members().map { member ->
                // Parse topic-partition assignments
                val assignments = mutableMapOf<String, MutableList<Int>>()
                member.assignment().topicPartitions().forEach { topicPartition ->
                    assignments.getOrPut(topicPartition.topic()) { mutableListOf() }
                        .add(topicPartition.partition())
                }

                // Convert to protocol format
                val assignmentList = assignments.map { (topic, partitions) ->
                    TopicPartitionAssignment(
                        topic = topic,
                        partitions = partitions.sorted()
                    )
                }

                ConsumerGroupMember(
                    memberId = member.consumerId(),
                    clientId = member.clientId(),
                    host = member.host(),
                    assignment = assignmentList
                )
            }

            val coordinator = description.coordinator()
            val coordinatorInfo = "${coordinator.host()}:${coordinator.port()}"

            logger.fine("Consumer group ${request.groupId} has ${members.size} members")

            DescribeConsumerGroupResponse(
                groupId = description.groupId(),
                state = description.state().toString(),
                members = members,
                coordinator = coordinatorInfo
            )
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Failed to describe consumer group: ${request.groupId}", e)
            throw e
        }
    }

    override fun close() {
        logger.info("Closing consumer group admin handler")
        adminClient.close()
    }
}
