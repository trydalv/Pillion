#!/usr/bin/env kotlin

@file:DependsOn("com.kafka.sidecar:kafka-client-library:1.0-SNAPSHOT")
@file:DependsOn("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")

import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    println("=== Kafka Sidecar Test ===")
    println()

    val client = KafkaSidecarClient("localhost", 7000)

    try {
        // Test 1: List topics
        println("1. Listing topics...")
        val topics = client.listTopics()
        println("   Found ${topics.topics.size} topics:")
        topics.topics.take(10).forEach { println("   - $it") }
        println()

        // Test 2: Create test topic or use existing
        val testTopic = "sidecar-test"

        // Test 3: Produce messages
        println("2. Producing 5 test messages to topic '$testTopic'...")
        val messages = (1..5).map { i ->
            ProducerMessage(
                key = "test-key-$i",
                value = """{"id": $i, "message": "Test message $i", "timestamp": ${System.currentTimeMillis()}}""",
                headers = mapOf("source" to "sidecar-test")
            )
        }

        val produceResult = client.produce(testTopic, messages)
        println("   Success: ${produceResult.success}, Failed: ${produceResult.failed}")
        if (produceResult.errors.isNotEmpty()) {
            println("   Errors: ${produceResult.errors}")
        }
        println()

        // Test 4: Consume messages
        println("3. Consuming messages from topic '$testTopic'...")
        val consumeResult = client.consume(
            topics = listOf(testTopic),
            groupId = "test-consumer-group",
            timeout = 5000,
            maxMessages = 10
        )
        println("   Consumed ${consumeResult.count} messages:")
        consumeResult.messages.forEach { msg ->
            println("   - Partition ${msg.partition}, Offset ${msg.offset}: ${msg.value}")
        }
        println()

        // Test 5: Commit offsets
        if (consumeResult.count > 0) {
            println("4. Committing offsets...")
            val commitResult = client.commit(
                groupId = "test-consumer-group",
                topics = listOf(testTopic)
            )
            println("   Commit status: ${commitResult.status}")
            if (commitResult.error != null) {
                println("   Error: ${commitResult.error}")
            }
        }

        println()
        println("=== Test Complete ===")

    } catch (e: Exception) {
        println("ERROR: ${e.message}")
        e.printStackTrace()
    } finally {
        client.close()
    }
}
