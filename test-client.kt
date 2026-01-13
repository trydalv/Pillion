import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.time.Duration.Companion.seconds

/**
 * Simple test client for kafka-sidecar-kotlin-native-tcp
 */
fun main() = runBlocking {
    println("=== Kafka Sidecar Native TCP Test ===")
    println()

    val testTopic = "test-native-tcp-${System.currentTimeMillis()}"
    val groupId = "test-group-${System.currentTimeMillis()}"

    println("Test configuration:")
    println("  Topic: $testTopic")
    println("  Group ID: $groupId")
    println("  Sidecar: localhost:8080")
    println()

    // Wait for sidecar to be ready
    println("[1/5] Waiting for sidecar to be ready...")
    delay(3.seconds)

    // Create client
    println("[2/5] Creating client connection...")
    val client = KafkaSidecarClient("localhost", 8080)

    try {
        // Produce messages
        println("[3/5] Producing 10 test messages...")
        val messages = (1..10).map { i ->
            ProducerMessage(
                key = "test-key-$i",
                value = """{"id": $i, "message": "Test message $i", "timestamp": ${System.currentTimeMillis()}}"""
            )
        }

        val produceResponse = withTimeout(10.seconds) {
            client.produce(testTopic, messages)
        }

        println("  ✓ Produced: ${produceResponse.success} messages")
        if (produceResponse.failed > 0) {
            println("  ✗ Failed: ${produceResponse.failed} messages")
            produceResponse.errors.forEach { println("    Error: $it") }
        }
        println()

        // Give Kafka time to commit
        delay(2.seconds)

        // Consume messages
        println("[4/5] Consuming messages...")
        val consumeResponse = withTimeout(10.seconds) {
            client.consume(
                topics = listOf(testTopic),
                groupId = groupId,
                timeout = 5000,
                maxMessages = 100
            )
        }

        println("  ✓ Consumed: ${consumeResponse.count} messages")
        consumeResponse.messages.take(3).forEach { msg ->
            println("    - Topic: ${msg.topic}, Partition: ${msg.partition}, Offset: ${msg.offset}")
            println("      Key: ${msg.key}")
            println("      Value: ${msg.value}")
        }
        if (consumeResponse.messages.size > 3) {
            println("    ... and ${consumeResponse.messages.size - 3} more")
        }
        println()

        // Commit offsets
        println("[5/5] Committing offsets...")
        val commitResponse = withTimeout(10.seconds) {
            client.commit(groupId, listOf(testTopic))
        }

        println("  ✓ Commit status: ${commitResponse.status}")
        println()

        // Verify consumed count matches produced count
        if (consumeResponse.count == produceResponse.success) {
            println("✅ SUCCESS: All messages produced and consumed correctly!")
            println("   Produced: ${produceResponse.success}")
            println("   Consumed: ${consumeResponse.count}")
        } else {
            println("⚠️  WARNING: Message count mismatch")
            println("   Produced: ${produceResponse.success}")
            println("   Consumed: ${consumeResponse.count}")
        }

        // Test connection pool stats
        println()
        println("Connection pool stats:")
        val stats = client.getPoolStats()
        println("  Active: ${stats.active}")
        println("  Available: ${stats.available}")
        println("  Max: ${stats.max}")
        println("  Created: ${stats.created}")

    } catch (e: Exception) {
        println("❌ ERROR: ${e.message}")
        e.printStackTrace()
    } finally {
        println()
        println("Closing client...")
        client.close()
        println("✓ Client closed")
    }

    println()
    println("=== Test Complete ===")
}
