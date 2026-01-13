package com.example.kafkademo.controller

import com.example.kafkademo.model.Order
import com.example.kafkademo.model.OrderResponse
import com.example.kafkademo.service.OrderService
import io.github.oshai.kotlinlogging.KotlinLogging
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*

private val logger = KotlinLogging.logger {}

/**
 * REST Controller for Order operations
 *
 * Demonstrates how to produce and consume messages using the Kafka Sidecar
 */
@RestController
@RequestMapping("/api/orders")
class OrderController(
    private val orderService: OrderService
) {

    /**
     * Create a new order (produces to Kafka)
     *
     * POST /api/orders
     * Body: {"id": "order-123", "customerId": "customer-456", "amount": 99.99, "items": [...]}
     */
    @PostMapping
    suspend fun createOrder(@RequestBody order: Order): ResponseEntity<OrderResponse> {
        logger.info { "Creating order: ${order.id}" }

        return try {
            val response = orderService.createOrder(order)
            ResponseEntity.ok(response)
        } catch (e: Exception) {
            logger.error(e) { "Failed to create order: ${order.id}" }
            ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(OrderResponse(
                    orderId = order.id,
                    success = false,
                    message = "Failed to create order: ${e.message}"
                ))
        }
    }

    /**
     * Get recent orders (consumes from Kafka)
     *
     * GET /api/orders?limit=10
     */
    @GetMapping
    suspend fun getOrders(
        @RequestParam(defaultValue = "10") limit: Int
    ): ResponseEntity<List<Order>> {
        logger.info { "Fetching up to $limit orders" }

        return try {
            val orders = orderService.getRecentOrders(limit)
            ResponseEntity.ok(orders)
        } catch (e: Exception) {
            logger.error(e) { "Failed to fetch orders" }
            ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(emptyList())
        }
    }

    /**
     * Get orders by customer ID
     *
     * GET /api/orders/customer/{customerId}
     */
    @GetMapping("/customer/{customerId}")
    suspend fun getOrdersByCustomer(
        @PathVariable customerId: String,
        @RequestParam(defaultValue = "20") limit: Int
    ): ResponseEntity<List<Order>> {
        logger.info { "Fetching orders for customer: $customerId" }

        return try {
            val orders = orderService.getOrdersByCustomer(customerId, limit)
            ResponseEntity.ok(orders)
        } catch (e: Exception) {
            logger.error(e) { "Failed to fetch orders for customer: $customerId" }
            ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(emptyList())
        }
    }

    /**
     * Health check endpoint
     *
     * GET /api/orders/health
     */
    @GetMapping("/health")
    suspend fun healthCheck(): ResponseEntity<Map<String, Any>> {
        return try {
            val health = orderService.checkHealth()
            ResponseEntity.ok(health)
        } catch (e: Exception) {
            logger.error(e) { "Health check failed" }
            ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(mapOf("status" to "DOWN", "error" to (e.message ?: "Unknown error")))
        }
    }
}
