package com.kafka.sidecar.spring.autoconfigure

import org.springframework.context.annotation.Import
import kotlin.annotation.AnnotationRetention.RUNTIME
import kotlin.annotation.AnnotationTarget.CLASS

/**
 * Annotation to explicitly enable Kafka Sidecar client auto-configuration.
 *
 * **Note:** This annotation is OPTIONAL. Auto-configuration happens automatically
 * when the starter is on the classpath and kafka.sidecar.enabled=true.
 *
 * Use this annotation if you want to explicitly document that your application
 * uses the Kafka Sidecar.
 *
 * Usage:
 * ```kotlin
 * @SpringBootApplication
 * @EnableKafkaSidecar
 * class MyApplication
 *
 * fun main(args: Array<String>) {
 *     runApplication<MyApplication>(*args)
 * }
 * ```
 *
 * With this annotation (or auto-configuration), you can inject KafkaSidecarClient:
 * ```kotlin
 * @Service
 * class OrderService(
 *     private val kafkaClient: KafkaSidecarClient
 * ) {
 *     suspend fun createOrder(order: Order) {
 *         kafkaClient.produce("orders", listOf(
 *             ProducerMessage(value = json)
 *         ))
 *     }
 * }
 * ```
 */
@Target(CLASS)
@Retention(RUNTIME)
@MustBeDocumented
@Import(KafkaSidecarAutoConfiguration::class)
annotation class EnableKafkaSidecar
