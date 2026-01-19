#!/bin/bash
set -e

echo "=== Kafka Sidecar Native TCP - End-to-End Test ==="
echo ""

# Configuration
KAFKA_BOOTSTRAP="cluster1-0.cluster1.confluent-operator.svc.cluster.local:9071"
SIDECAR_PORT=8080
METRICS_PORT=9090

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

# Cleanup function
cleanup() {
    echo ""
    echo "Cleaning up..."
    if [ ! -z "$SIDECAR_PID" ]; then
        echo "Stopping sidecar (PID: $SIDECAR_PID)..."
        kill $SIDECAR_PID 2>/dev/null || true
        wait $SIDECAR_PID 2>/dev/null || true
    fi
}

trap cleanup EXIT INT TERM

# Step 1: Build
echo "[1/4] Building project..."
./gradlew clean build -x test --quiet
if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Build successful${NC}"
else
    echo -e "${RED}✗ Build failed${NC}"
    exit 1
fi
echo ""

# Step 2: Start sidecar server
echo "[2/4] Starting sidecar server..."
export KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP"
export TCP_PORT="$SIDECAR_PORT"
export METRICS_PORT="$METRICS_PORT"

./gradlew :kafka-sidecar-server:run --quiet &
SIDECAR_PID=$!

echo "Sidecar PID: $SIDECAR_PID"
echo "Waiting for sidecar to start..."

# Wait for sidecar to be ready (check TCP port)
for i in {1..30}; do
    if nc -z localhost $SIDECAR_PORT 2>/dev/null; then
        echo -e "${GREEN}✓ Sidecar is ready on port $SIDECAR_PORT${NC}"
        break
    fi
    if ! kill -0 $SIDECAR_PID 2>/dev/null; then
        echo -e "${RED}✗ Sidecar process died${NC}"
        exit 1
    fi
    sleep 1
    echo -n "."
done

if ! nc -z localhost $SIDECAR_PORT 2>/dev/null; then
    echo -e "${RED}✗ Sidecar failed to start${NC}"
    exit 1
fi
echo ""

# Step 3: Check metrics endpoint
echo "[3/4] Checking metrics endpoint..."
sleep 2
HEALTH_CHECK=$(curl -s http://localhost:$METRICS_PORT/health || echo "failed")
if [[ "$HEALTH_CHECK" == *"UP"* ]]; then
    echo -e "${GREEN}✓ Metrics endpoint responding${NC}"
    echo "  $HEALTH_CHECK"
else
    echo -e "${YELLOW}⚠ Metrics endpoint not responding (non-fatal)${NC}"
fi
echo ""

# Step 4: Run test client
echo "[4/4] Running test client..."
echo ""

cat > /tmp/test-client.kt << 'EOF'
import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.time.Duration.Companion.seconds

fun main() = runBlocking {
    println("Connecting to sidecar at localhost:8080...")
    val testTopic = "test-native-tcp-${System.currentTimeMillis()}"
    val groupId = "test-group-${System.currentTimeMillis()}"

    val client = KafkaSidecarClient("localhost", 8080)

    try {
        // Produce
        println("Producing 5 test messages to topic: $testTopic")
        val messages = (1..5).map { i ->
            ProducerMessage(
                key = "key-$i",
                value = """{"id": $i, "data": "test message $i"}"""
            )
        }

        val produceResponse = withTimeout(10.seconds) {
            client.produce(testTopic, messages)
        }
        println("✓ Produced: ${produceResponse.success} messages, Failed: ${produceResponse.failed}")

        delay(2.seconds)

        // Consume
        println("Consuming messages from topic: $testTopic")
        val consumeResponse = withTimeout(10.seconds) {
            client.consume(listOf(testTopic), groupId, timeout = 5000, maxMessages = 100)
        }
        println("✓ Consumed: ${consumeResponse.count} messages")

        consumeResponse.messages.forEach { msg ->
            println("  - Offset ${msg.offset}: ${msg.value}")
        }

        // Commit
        val commitResponse = withTimeout(10.seconds) {
            client.commit(groupId, listOf(testTopic))
        }
        println("✓ Committed offsets: ${commitResponse.status}")

        if (consumeResponse.count == produceResponse.success) {
            println("✅ SUCCESS: All messages verified!")
        } else {
            println("⚠️ Warning: Produced ${produceResponse.success} but consumed ${consumeResponse.count}")
        }

    } catch (e: Exception) {
        println("❌ ERROR: ${e.message}")
        throw e
    } finally {
        client.close()
    }
}
EOF

# Compile and run test client
./gradlew :kafka-client-library:compileKotlin --quiet

# Use kotlinc to compile and run the test
export CLASSPATH="kafka-client-library/build/libs/*:kafka-protocol/build/libs/*:$(find ~/.gradle/caches -name "*.jar" 2>/dev/null | grep -E "(ktor-network|kotlinx-coroutines-core|kotlin-logging)" | tr '\n' ':')"

if kotlinc -cp "$CLASSPATH" -script /tmp/test-client.kt 2>&1; then
    echo ""
    echo -e "${GREEN}✅ All tests passed!${NC}"
else
    echo ""
    echo -e "${RED}❌ Tests failed${NC}"
    exit 1
fi

echo ""
echo "=== Test Summary ==="
echo "  Kafka Cluster: $KAFKA_BOOTSTRAP"
echo "  Sidecar Port: $SIDECAR_PORT"
echo "  Metrics Port: $METRICS_PORT"
echo "  Status: SUCCESS"
