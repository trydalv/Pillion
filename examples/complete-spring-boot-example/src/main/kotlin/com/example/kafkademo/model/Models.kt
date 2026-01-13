package com.example.kafkademo.model

import com.fasterxml.jackson.annotation.JsonProperty

/**
 * Order domain model
 */
data class Order(
    val id: String,
    val customerId: String,
    val amount: Double,
    val items: List<OrderItem>,
    val timestamp: Long = System.currentTimeMillis()
)

/**
 * Order item
 */
data class OrderItem(
    val productId: String,
    val quantity: Int,
    val price: Double
)

/**
 * Response when creating an order
 */
data class OrderResponse(
    val orderId: String,
    val success: Boolean,
    val message: String
)
