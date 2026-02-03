package com.example.kafkademo.service

import com.example.kafkademo.model.Order
import com.example.kafkademo.model.OrderResponse
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage
import io.github.oshai.kotlinlogging.KotlinLogging
import org.springframework.stereotype.Service

private val logger = KotlinLogging.logger {}

/**
 * Service layer for Order operations
 *
 * Demonstrates best practices for using the Kafka Sidecar Client
 */
@Service
class OrderService(
    private val kafkaClient: KafkaSidecarClient,
    private val objectMapper: ObjectMapper
) {

    companion object {
        const val ORDERS_TOPIC = "orders"
        const val CONSUMER_GROUP = "order-service-consumer"
    }

    /**
     * Create an order by producing to Kafka
     */
    suspend fun createOrder(order: Order): OrderResponse {
        logger.debug { "Producing order to Kafka: ${order.id}" }

        return try {
            // Serialize order to JSON
            val orderJson = objectMapper.writeValueAsString(order)

            // Create Kafka message
            val message = ProducerMessage(
                key = order.customerId,  // Use customerId as partition key
                value = orderJson,
                headers = mapOf(
                    "order-id" to order.id,
                    "customer-id" to order.customerId,
                    "source" to "order-service"
                )
            )

            // Produce to Kafka via sidecar
            val result = kafkaClient.produce(ORDERS_TOPIC, listOf(message))

            if (result.success > 0) {
                logger.info { "Order ${order.id} created successfully" }
                OrderResponse(
                    orderId = order.id,
                    success = true,
                    message = "Order created successfully"
                )
            } else {
                val error = result.errors.firstOrNull() ?: "Unknown error"
                logger.error { "Failed to create order ${order.id}: $error" }
                OrderResponse(
                    orderId = order.id,
                    success = false,
                    message = "Failed to create order: $error"
                )
            }
        } catch (e: Exception) {
            logger.error(e) { "Error creating order ${order.id}" }
            OrderResponse(
                orderId = order.id,
                success = false,
                message = "Error: ${e.message}"
            )
        }
    }

    /**
     * Get recent orders by consuming from Kafka
     */
    suspend fun getRecentOrders(limit: Int): List<Order> {
        logger.debug { "Consuming up to $limit orders from Kafka" }

        return try {
            val response = kafkaClient.consume(
                topics = listOf(ORDERS_TOPIC),
                groupId = CONSUMER_GROUP,
                timeout = 5000,
                maxMessages = limit
            )

            // Parse messages to Order objects
            val orders = response.messages.mapNotNull { message ->
                try {
                    objectMapper.readValue<Order>(message.value)
                } catch (e: Exception) {
                    logger.warn(e) { "Failed to parse order message" }
                    null
                }
            }

            // Commit offsets
            if (response.count > 0) {
                kafkaClient.commit(CONSUMER_GROUP, listOf(ORDERS_TOPIC))
                logger.info { "Consumed and committed ${orders.size} orders" }
            }

            orders
        } catch (e: Exception) {
            logger.error(e) { "Error consuming orders" }
            emptyList()
        }
    }

    /**
     * Get orders for a specific customer
     */
    suspend fun getOrdersByCustomer(customerId: String, limit: Int): List<Order> {
        logger.debug { "Fetching orders for customer: $customerId" }

        // Consume messages and filter by customer
        val allOrders = getRecentOrders(limit * 2)  // Fetch more to ensure we get enough
        return allOrders
            .filter { it.customerId == customerId }
            .take(limit)
    }

    /**
     * Check health of Kafka sidecar connection
     */
    suspend fun checkHealth(): Map<String, Any> {
        return try {
            val health = kafkaClient.health()
            mapOf(
                "status" to health.status,
                "uptime" to health.uptime,
                "sidecar" to "UP"
            )
        } catch (e: Exception) {
            logger.error(e) { "Sidecar health check failed" }
            mapOf(
                "status" to "DOWN",
                "error" to (e.message ?: "Unknown error"),
                "sidecar" to "DOWN"
            )
        }
    }
}
