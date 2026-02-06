package com.kafka.sidecar.server.grpc

import com.kafka.sidecar.grpc.*
import com.kafka.sidecar.server.handlers.*
import io.grpc.Status
import io.grpc.StatusException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import java.time.Duration
import java.time.Instant
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.server.grpc.KafkaSidecarGrpcService")

/**
 * gRPC service implementation for Kafka sidecar
 *
 * This service implements the gRPC interface and delegates to existing handlers.
 * It converts between gRPC-generated messages and protocol messages.
 */
class KafkaSidecarGrpcService(
    private val produceHandler: ProduceHandler,
    private val consumeHandler: ConsumeHandler,
    private val commitHandler: CommitHandler,
    private val topicAdminHandler: TopicAdminHandler,
    private val consumerGroupAdminHandler: ConsumerGroupAdminHandler
) : KafkaSidecarGrpcKt.KafkaSidecarCoroutineImplBase() {

    private val startTime = Instant.now()

    override suspend fun produce(request: ProduceRequest): ProduceResponse {
        logger.fine("gRPC Produce: topic=${request.topic}, messages=${request.messagesList.size}")

        return try {
            // Convert gRPC request to protocol request
            val protocolRequest = com.kafka.sidecar.protocol.ProduceRequest(
                topic = request.topic,
                messages = request.messagesList.map { grpcMsg ->
                    com.kafka.sidecar.protocol.ProducerMessage(
                        key = if (grpcMsg.hasKey()) grpcMsg.key else null,
                        value = grpcMsg.value,
                        headers = grpcMsg.headersMap
                    )
                }
            )

            // Call handler
            val protocolResponse = produceHandler.handle(protocolRequest)

            // Convert protocol response to gRPC response
            ProduceResponse.newBuilder()
                .setSuccess(protocolResponse.success)
                .setFailed(protocolResponse.failed)
                .addAllErrors(protocolResponse.errors)
                .build()
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in gRPC Produce", e)
            ProduceResponse.newBuilder()
                .setSuccess(0)
                .setFailed(request.messagesList.size)
                .addErrors(e.message ?: "Unknown error")
                .build()
        }
    }

    override fun consume(request: ConsumeRequest): Flow<KafkaMessage> = flow {
        logger.fine("gRPC Consume: topics=${request.topicsList}, groupId=${request.groupId}")

        try {
            // Convert gRPC request to protocol request
            val protocolRequest = com.kafka.sidecar.protocol.ConsumeRequest(
                topics = request.topicsList,
                groupId = request.groupId,
                timeout = request.timeout,
                maxMessages = request.maxMessages
            )

            // Call handler
            val protocolResponse = consumeHandler.handle(protocolRequest)

            // Convert and emit each message
            protocolResponse.messages.forEach { protocolMsg ->
                val grpcMsg = KafkaMessage.newBuilder()
                    .setTopic(protocolMsg.topic)
                    .setPartition(protocolMsg.partition)
                    .setOffset(protocolMsg.offset)
                    .setTimestamp(protocolMsg.timestamp)
                    .setValue(protocolMsg.value)
                    .putAllHeaders(protocolMsg.headers)
                    .apply {
                        if (protocolMsg.key != null) {
                            setKey(protocolMsg.key)
                        }
                    }
                    .build()

                emit(grpcMsg)
            }
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in gRPC Consume", e)
            throw StatusException(
                Status.INTERNAL
                    .withDescription(e.message ?: "Internal server error during consume")
                    .withCause(e)
            )
        }
    }

    override suspend fun commit(request: CommitRequest): CommitResponse {
        logger.fine("gRPC Commit: groupId=${request.groupId}, topics=${request.topicsList}")

        return try {
            // Convert gRPC request to protocol request
            val protocolRequest = com.kafka.sidecar.protocol.CommitRequest(
                groupId = request.groupId,
                topics = request.topicsList,
                offsets = request.offsetsList.map { grpcOffset ->
                    com.kafka.sidecar.protocol.OffsetSpec(
                        topic = grpcOffset.topic,
                        partition = grpcOffset.partition,
                        offset = grpcOffset.offset
                    )
                }
            )

            // Call handler
            val protocolResponse = commitHandler.handle(protocolRequest)

            // Convert protocol response to gRPC response
            CommitResponse.newBuilder()
                .setStatus(protocolResponse.status)
                .apply {
                    if (protocolResponse.error != null) {
                        setError(protocolResponse.error)
                    }
                }
                .build()
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in gRPC Commit", e)
            CommitResponse.newBuilder()
                .setStatus("error")
                .setError(e.message ?: "Unknown error")
                .build()
        }
    }

    override suspend fun health(request: HealthRequest): HealthResponse {
        logger.fine("gRPC Health check")

        val uptime = Duration.between(startTime, Instant.now()).toMillis()

        return HealthResponse.newBuilder()
            .setStatus("healthy")
            .setUptime(uptime)
            .setTimestamp(System.currentTimeMillis())
            .build()
    }

    override suspend fun listTopics(request: ListTopicsRequest): ListTopicsResponse {
        logger.fine("gRPC ListTopics: includeInternal=${request.includeInternal}")

        return try {
            // Convert gRPC request to protocol request
            val protocolRequest = com.kafka.sidecar.protocol.ListTopicsRequest(
                includeInternal = request.includeInternal
            )

            // Call handler
            val protocolResponse = topicAdminHandler.handle(protocolRequest)

            // Convert protocol response to gRPC response
            ListTopicsResponse.newBuilder()
                .addAllTopics(protocolResponse.topics)
                .build()
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in gRPC ListTopics", e)
            ListTopicsResponse.newBuilder()
                .build()
        }
    }

    override suspend fun describeTopic(request: DescribeTopicRequest): DescribeTopicResponse {
        logger.fine("gRPC DescribeTopic: name=${request.name}")

        return try {
            // Convert gRPC request to protocol request
            val protocolRequest = com.kafka.sidecar.protocol.DescribeTopicRequest(
                name = request.name
            )

            // Call handler
            val protocolResponse = topicAdminHandler.handle(protocolRequest)

            // Convert protocol response to gRPC response
            DescribeTopicResponse.newBuilder()
                .setName(protocolResponse.name)
                .setPartitions(protocolResponse.partitions)
                .setReplicationFactor(protocolResponse.replicationFactor.toInt())
                .putAllConfigs(protocolResponse.configs)
                .addAllPartitionInfo(protocolResponse.partitionInfo.map { protocolPartInfo ->
                    PartitionInfo.newBuilder()
                        .setPartition(protocolPartInfo.partition)
                        .setLeader(protocolPartInfo.leader)
                        .addAllReplicas(protocolPartInfo.replicas)
                        .addAllIsr(protocolPartInfo.isr)
                        .build()
                })
                .build()
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in gRPC DescribeTopic", e)
            throw e
        }
    }

    override suspend fun listConsumerGroups(request: ListConsumerGroupsRequest):
            ListConsumerGroupsResponse {
        logger.fine("gRPC ListConsumerGroups")

        return try {
            // Convert gRPC request to protocol request
            val protocolRequest = com.kafka.sidecar.protocol.ListConsumerGroupsRequest(
                dummy = request.dummy
            )

            // Call handler
            val protocolResponse = consumerGroupAdminHandler.handle(protocolRequest)

            // Convert protocol response to gRPC response
            ListConsumerGroupsResponse.newBuilder()
                .addAllGroups(protocolResponse.groups.map { protocolGroup ->
                    ConsumerGroupListing.newBuilder()
                        .setGroupId(protocolGroup.groupId)
                        .setIsSimpleConsumerGroup(protocolGroup.isSimpleConsumerGroup)
                        .build()
                })
                .build()
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in gRPC ListConsumerGroups", e)
            ListConsumerGroupsResponse.newBuilder()
                .build()
        }
    }

    override suspend fun describeConsumerGroup(request: DescribeConsumerGroupRequest):
            DescribeConsumerGroupResponse {
        logger.fine("gRPC DescribeConsumerGroup: groupId=${request.groupId}")

        return try {
            // Convert gRPC request to protocol request
            val protocolRequest = com.kafka.sidecar.protocol.DescribeConsumerGroupRequest(
                groupId = request.groupId
            )

            // Call handler
            val protocolResponse = consumerGroupAdminHandler.handle(protocolRequest)

            // Convert protocol response to gRPC response
            DescribeConsumerGroupResponse.newBuilder()
                .setGroupId(protocolResponse.groupId)
                .setState(protocolResponse.state)
                .setCoordinator(protocolResponse.coordinator)
                .addAllMembers(protocolResponse.members.map { protocolMember ->
                    ConsumerGroupMember.newBuilder()
                        .setMemberId(protocolMember.memberId)
                        .setClientId(protocolMember.clientId)
                        .setHost(protocolMember.host)
                        .addAllAssignment(protocolMember.assignment.map { protocolAssignment ->
                            TopicPartitionAssignment.newBuilder()
                                .setTopic(protocolAssignment.topic)
                                .addAllPartitions(protocolAssignment.partitions)
                                .build()
                        })
                        .build()
                })
                .build()
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in gRPC DescribeConsumerGroup", e)
            throw e
        }
    }
}
