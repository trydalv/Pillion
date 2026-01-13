import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.time.Duration.Companion.seconds

fun main() = runBlocking {
    println("\n=== Kafka Sidecar Native TCP Test ===\n")

    val testTopic = "test-native-tcp-${System.currentTimeMillis()}"
    val groupId = "test-group-${System.currentTimeMillis()}"

    println("Test Configuration:")
    println("  Topic: $testTopic")
    println("  Group ID: $groupId")
    println("  Sidecar: localhost:8080")
    println()

    // Create client
    println("[1/4] Creating client...")
    val client = KafkaSidecarClient("localhost", 8080)

    try {
        // Produce messages
        println("[2/4] Producing 5 test messages...")
        val messages = (1..5).map { i ->
            ProducerMessage(
                key = "key-$i",
                value = """{"id":$i,"message":"Test message $i","timestamp":${System.currentTimeMillis()}}"""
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
        delay(3.seconds)

        // Consume messages
        println("[3/4] Consuming messages...")
        val consumeResponse = withTimeout(10.seconds) {
            client.consume(
                topics = listOf(testTopic),
                groupId = groupId,
                timeout = 5000,
                maxMessages = 100
            )
        }

        println("  ✓ Consumed: ${consumeResponse.count} messages")
        consumeResponse.messages.forEach { msg ->
            println("    - Partition ${msg.partition}, Offset ${msg.offset}: ${msg.value}")
        }
        println()

        // Commit offsets
        println("[4/4] Committing offsets...")
        val commitResponse = withTimeout(10.seconds) {
            client.commit(groupId, listOf(testTopic))
        }

        println("  ✓ Commit status: ${commitResponse.status}")
        println()

        // Verify
        if (consumeResponse.count == produceResponse.success) {
            println("✅ SUCCESS: All messages verified!")
            println("   Produced: ${produceResponse.success}")
            println("   Consumed: ${consumeResponse.count}")
        } else {
            println("⚠️  WARNING: Message count mismatch")
            println("   Produced: ${produceResponse.success}")
            println("   Consumed: ${consumeResponse.count}")
        }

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
        throw e
    } finally {
        println()
        client.close()
        println("✓ Client closed")
    }

    println("\n=== Test Complete ===\n")
}
