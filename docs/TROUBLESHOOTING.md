# Troubleshooting Guide

This guide covers common issues you might encounter when using the Kafka Sidecar, with step-by-step solutions.

## Table of Contents

- [Connection Issues](#connection-issues)
- [Message Issues](#message-issues)
- [Performance Issues](#performance-issues)
- [Deployment Issues](#deployment-issues)
- [Configuration Issues](#configuration-issues)
- [Debugging Tips](#debugging-tips)

---

## Connection Issues

### 1. Connection Refused to Sidecar

**Symptom:**
```
java.net.ConnectException: Connection refused (Connection refused)
    at com.kafka.sidecar.client.TcpConnection.connect()
```

**Cause:** The sidecar is not running or not listening on the expected port.

**Solution:**

**Kubernetes Deployment:**
```bash
# Check if sidecar pod is running
kubectl get pods -l app=my-app

# Check sidecar container status
kubectl describe pod <pod-name>

# Check sidecar logs
kubectl logs <pod-name> -c kafka-sidecar

# Verify readiness probe
kubectl get pod <pod-name> -o jsonpath='{.status.containerStatuses[?(@.name=="kafka-sidecar")].ready}'
```

**Application Configuration:**
```kotlin
// Make sure host and port match your environment

// Kubernetes (same pod - sidecar pattern)
KafkaSidecarClient(host = "localhost", port = 7000)

// Kubernetes (cross-pod via service)
KafkaSidecarClient(host = "kafka-sidecar.default.svc.cluster.local", port = 7000)

// Local testing via port-forward
// kubectl port-forward svc/kafka-sidecar-test 7000:7000 -n confluent-operator
KafkaSidecarClient(host = "localhost", port = 7000)
```

### 2. Connection Timeout

**Symptom:**
```
java.net.SocketTimeoutException: connect timed out
```

**Cause:** Network issues, firewall blocking, or sidecar is overloaded.

**Solution:**

```bash
# Test network connectivity
telnet localhost 7000  # Local
kubectl exec -it <pod> -- telnet localhost 7000  # Kubernetes

# Check if port is blocked by firewall
# macOS
sudo pfctl -s rules | grep 7000

# Linux
sudo iptables -L -n | grep 7000

# Check sidecar load
curl http://localhost:9090/metrics | grep tcp_connections_active
```

**Increase timeout in client:**
```kotlin
val client = KafkaSidecarClient(
    host = "localhost",
    port = 7000,
    connectTimeout = 10.seconds  // Increase from default 5s
)
```

### 3. Connection Pool Exhausted

**Symptom:**
```
TimeoutCancellationException: Timed out waiting for connection from pool
```

**Cause:** All connections in the pool are in use, and waiting timeout expired.

**Solution:**

**Increase pool size:**
```kotlin
val client = KafkaSidecarClient(
    host = "localhost",
    port = 7000,
    maxConnections = 20  // Default is 10
)
```

**Or reduce connection hold time:**
```kotlin
// Use client in a scoped block
suspend fun sendMessage() {
    val result = client.produce(...)  // Returns connection immediately
    // Don't hold references to streams/flows unnecessarily
}
```

**Check current pool usage:**
```bash
curl http://localhost:9090/metrics | grep connection_pool
# Look for: connection_pool_active vs connection_pool_available
```

---

## Message Issues

### 4. Topic Does Not Exist

**Symptom:**
```
org.apache.kafka.common.errors.UnknownTopicOrPartitionException:
This server does not host this topic-partition
```

**Cause:** The topic hasn't been created yet.

**Solution:**

**Local Development (auto-create enabled):**
```bash
# Topics are auto-created on first produce
# Just wait a moment and try again

# Verify topic was created
KAFKA_POD=$(kubectl get pods -n confluent-operator -l app=kafka -o jsonpath='{.items[0].metadata.name}')
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-topics --list --bootstrap-server localhost:9092
```

**Production (auto-create disabled):**
You need to request topic creation from the platform team. See [TOPICS.md](TOPICS.md) for the workflow.

**Manually create for testing:**
```bash
# Find Kafka pod
KAFKA_POD=$(kubectl get pods -n confluent-operator -l app=kafka -o jsonpath='{.items[0].metadata.name}')

# Create topic
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-topics \
  --create \
  --topic my-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 3
```

### 5. No Messages Received from Consumer

**Symptom:** `consumeFlow()` doesn't emit any messages, even though messages were produced.

**Possible Causes & Solutions:**

**A. Wrong consumer group offset:**
```bash
# Find Kafka pod
KAFKA_POD=$(kubectl get pods -n confluent-operator -l app=kafka -o jsonpath='{.items[0].metadata.name}')

# Check consumer group status
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group my-consumer-group

# Reset offsets to beginning (CAREFUL: reads all messages)
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group my-consumer-group \
  --reset-offsets \
  --to-earliest \
  --topic my-topic \
  --execute
```

**B. Consumer group rebalancing:**
```kotlin
// Wait for rebalancing to complete (this is automatic)
// Check logs for: "Successfully joined group" or "Rebalance completed"
```

**C. Committed offset is at end:**
```kotlin
// Consumer already read all messages and committed
// Either produce new messages, or reset offsets (see A)
```

**D. Timeout too short:**
```kotlin
// Increase poll timeout
val messages = client.consume(
    topics = listOf("my-topic"),
    groupId = "my-group",
    timeout = 30000,  // Increase to 30 seconds
    maxMessages = 100
)
```

### 6. Messages Sent but Not Persisted

**Symptom:** `produce()` returns success, but messages don't appear in Kafka.

**Cause:** Producer acknowledgment settings or Kafka broker issues.

**Solution:**

**Check producer configuration:**
```yaml
# In sidecar application.yml, ensure:
kafka:
  producer:
    acks: ALL  # Wait for all replicas (most reliable)
    enable-idempotence: true  # Prevents duplicates
```

**Verify in Kafka directly:**
```bash
# Consume from beginning to see all messages
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic my-topic \
  --from-beginning \
  --max-messages 10
```

**Check broker health:**
```bash
# Check broker logs for errors
kubectl logs -l app=kafka -n confluent-operator | tail -n 50

# Or in Kubernetes
kubectl logs <kafka-pod> | tail -n 50
```

### 7. Duplicate Messages

**Symptom:** Same message consumed multiple times.

**Possible Causes:**

**A. Not committing offsets:**
```kotlin
// Make sure you commit after processing
client.consumeFlow(listOf("orders"), "my-group")
    .collect { message ->
        processMessage(message)
        // Don't forget to commit!
        client.commit("my-group", listOf("orders"))
    }
```

**B. Committing too infrequently:**
```kotlin
// Commit after every message (safe but slower)
client.commit("my-group", listOf("orders"))

// Or batch commits (faster but may reprocess on failure)
messages.chunked(10).forEach { batch ->
    batch.forEach { processMessage(it) }
    client.commit("my-group", listOf("orders"))  // Commit every 10
}
```

**C. Consumer rebalancing:**
This is normal Kafka behavior. Use idempotent message processing:
```kotlin
fun processMessage(message: KafkaMessage) {
    val orderId = message.key  // Use message key as idempotency key
    if (alreadyProcessed(orderId)) {
        logger.debug { "Skipping duplicate message: $orderId" }
        return
    }
    // Process message
    markAsProcessed(orderId)
}
```

---

## Performance Issues

### 8. High Latency (>10ms per message)

**Symptom:** Slow message production or consumption.

**Diagnosis:**

```bash
# Check sidecar metrics
curl http://localhost:9090/metrics | grep tcp_request_duration_seconds

# Check connection pool
curl http://localhost:9090/metrics | grep connection_pool_active

# Check Kafka broker lag
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group my-group
```

**Solutions:**

**A. Increase connection pool:**
```kotlin
val client = KafkaSidecarClient(
    host = "localhost",
    port = 7000,
    maxConnections = 20  // More concurrent connections
)
```

**B. Use batching for high throughput:**
```kotlin
val batchingProducer = client.createBatchingProducer(
    maxBatchSize = 100,
    maxBatchTime = 100.milliseconds
)

// Send many messages quickly
repeat(1000) {
    batchingProducer.send("orders", ProducerMessage(value = "order-$it"))
}
```

**C. Check JVM heap:**
```bash
# Sidecar might be GC thrashing
kubectl logs -l app=kafka-sidecar -c kafka-sidecar -n confluent-operator | grep "GC"

# Increase heap if needed (in K8s deployment)
environment:
  JAVA_OPTS: "-Xmx512m -Xms512m"
```

**D. Check network latency:**
```bash
# Measure ping time to Kafka broker
# Local
kubectl exec -it $SIDECAR_POD -n confluent-operator -c kafka-sidecar -- ping -c 5 kafka

# Kubernetes
kubectl exec <sidecar-pod> -c kafka-sidecar -- ping -c 5 kafka-broker-service
```

### 9. Low Throughput (<1K msg/s)

**Symptom:** Can only send/receive a few thousand messages per second.

**Solutions:**

**Enable request pipelining (automatic in client library):**
```kotlin
// Client automatically pipelines requests
// No code changes needed, but ensure connection pool is adequate
```

**Use batching:**
```kotlin
// Batch on producer side
val batchingProducer = client.createBatchingProducer(
    maxBatchSize = 100,  // Larger batches = higher throughput
    maxBatchTime = 50.milliseconds
)
```

**Process messages in parallel:**
```kotlin
client.consumeFlow(listOf("orders"), "my-group")
    .buffer(100)  // Buffer messages
    .collect { message ->
        // Process in parallel
        launch {
            processMessage(message)
        }
    }
```

### 10. High Memory Usage (>1GB)

**Symptom:** Sidecar or client using excessive memory.

**Diagnosis:**
```bash
# Check sidecar memory
docker stats kafka-sidecar-server

# Or in Kubernetes
kubectl top pod <pod-name> --containers
```

**Solutions:**

**A. Limit JVM heap:**
```yaml
# In Kubernetes deployment
environment:
  JAVA_OPTS: "-Xmx512m -Xms256m"
```

**B. Reduce connection pool:**
```kotlin
val client = KafkaSidecarClient(
    host = "localhost",
    port = 7000,
    maxConnections = 5  // Fewer connections = less memory
)
```

**C. Reduce consumer batch size:**
```kotlin
client.consume(
    topics = listOf("orders"),
    groupId = "my-group",
    maxMessages = 50  // Smaller batches
)
```

---

## Deployment Issues

### 11. Sidecar Crashes on Startup (Kubernetes)

**Symptom:** Pod keeps restarting, `CrashLoopBackOff` status.

**Diagnosis:**
```bash
# Check pod events
kubectl describe pod <pod-name>

# Check sidecar logs
kubectl logs <pod-name> -c kafka-sidecar --previous

# Check for common issues:
# 1. Can't connect to Kafka broker
# 2. Invalid configuration
# 3. Out of memory
# 4. Port already in use
```

**Solutions:**

**A. Kafka broker unreachable:**
```yaml
# Verify KAFKA_BOOTSTRAP_SERVERS is correct
env:
- name: KAFKA_BOOTSTRAP_SERVERS
  value: "cluster1.confluent-operator.svc.cluster.local:9071"

# Test connectivity
kubectl exec <pod> -c app -- nc -zv kafka-broker 9071
```

**B. Invalid configuration:**
```bash
# Check ConfigMap
kubectl get configmap kafka-sidecar-config -o yaml

# Validate syntax
kubectl apply --dry-run=client -f deployment/kubernetes/base/configmap.yaml
```

**C. Increase startup time:**
```yaml
livenessProbe:
  initialDelaySeconds: 60  # Give more time to start
  periodSeconds: 10

readinessProbe:
  initialDelaySeconds: 30
  periodSeconds: 5
```

### 12. Readiness Probe Failing

**Symptom:** Pod stays in `0/2 READY` status.

**Diagnosis:**
```bash
# Check readiness endpoint
kubectl exec <pod> -c app -- curl http://localhost:9090/ready

# Check sidecar logs for startup errors
kubectl logs <pod> -c kafka-sidecar | tail -n 50
```

**Solutions:**

**A. Sidecar not ready yet:**
```yaml
# Increase initialDelaySeconds
readinessProbe:
  httpGet:
    path: /ready
    port: 9090
  initialDelaySeconds: 30  # Was 10
  periodSeconds: 5
```

**B. Port mismatch:**
```yaml
# Ensure metrics port matches
env:
- name: METRICS_PORT
  value: "9090"

readinessProbe:
  httpGet:
    port: 9090  # Must match METRICS_PORT
```

---

## Configuration Issues

### 13. Consumer Group Conflicts

**Symptom:**
```
org.apache.kafka.common.errors.RebalanceInProgressException
```

**Cause:** Multiple consumers with same groupId causing rebalances.

**Solution:**

**Use unique consumer group per application:**
```kotlin
// Bad: Same groupId in multiple apps
client.consumeFlow(listOf("orders"), "my-group")  // App 1
client.consumeFlow(listOf("orders"), "my-group")  // App 2 (conflicts!)

// Good: Unique groupId per app
client.consumeFlow(listOf("orders"), "order-service-consumer")  // App 1
client.consumeFlow(listOf("orders"), "analytics-consumer")      // App 2
```

**Check active consumer groups:**
```bash
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --list

# Describe a specific group
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group my-group
```

### 14. Serialization Errors

**Symptom:**
```
com.kafka.sidecar.protocol.SerializationException: Failed to deserialize message
```

**Cause:** Client library version mismatch or corrupted message.

**Solution:**

**A. Ensure version compatibility:**
```kotlin
// Check client library version
dependencies {
    implementation("com.kafka.sidecar:kafka-client-library:1.0.0")
}

// Must match server version
// Check server version:
kubectl exec -it $SIDECAR_POD -n confluent-operator -c kafka-sidecar -- cat /app/VERSION
```

**B. Validate message format:**
```kotlin
// Ensure you're sending valid data
val message = ProducerMessage(
    key = "key-123",
    value = """{"orderId":"001"}""",  // Valid JSON string
    headers = mapOf("type" to "order")  // String map
)
```

**C. Check for corrupted frames:**
```bash
# Enable debug logging
kubectl exec -it $SIDECAR_POD -n confluent-operator -c kafka-sidecar -- tail -f /var/log/sidecar.log | grep ERROR
```

---

## Debugging Tips

### Enable Debug Logging

**Sidecar (Docker):**
```yaml
# In Kubernetes ConfigMap
environment:
  LOG_LEVEL: DEBUG
```

**Sidecar (Kubernetes):**
```yaml
# In ConfigMap
logging:
  level:
    com.kafka.sidecar: DEBUG
    org.apache.kafka: INFO
```

**Client Library:**
```kotlin
// In application.yml or logback.xml
logging:
  level:
    com.kafka.sidecar.client: DEBUG
```

### Check Metrics

```bash
# Producer metrics
curl http://localhost:9090/actuator/prometheus | grep kafka_producer_messages_sent_total

# Consumer metrics
curl http://localhost:9090/actuator/prometheus | grep kafka_consumer_messages_received_total

# Connection metrics
curl http://localhost:9090/actuator/prometheus | grep tcp_connections

# Request metrics
curl http://localhost:9090/actuator/prometheus | grep tcp_request_duration
```

### Network Debugging

```bash
# Test TCP connection
telnet localhost 7000

# Check if port is listening
netstat -tln | grep 7000

# Capture network traffic (for protocol debugging)
tcpdump -i lo0 -A port 7000

# In Kubernetes
kubectl exec <pod> -c kafka-sidecar -- netstat -tln | grep 7000
```

### Kafka Broker Debugging

```bash
# Check broker logs
kubectl logs -l app=kafka -n confluent-operator | grep ERROR

# Check broker status
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-broker-api-versions --bootstrap-server localhost:9092

# Check topic details
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-topics \
  --describe \
  --topic my-topic \
  --bootstrap-server localhost:9092

# Check consumer lag
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group my-group
```

### Health Checks

```bash
# Sidecar health
curl http://localhost:9090/health

# Readiness
curl http://localhost:9090/ready

# Liveness
curl http://localhost:9090/alive

# Full metrics dump
curl http://localhost:9090/actuator/prometheus > metrics.txt
```

---

## Still Having Issues?

If you're still stuck after trying these solutions:

1. **Check the logs** - Most issues leave traces in logs
2. **Enable DEBUG logging** - See detailed operation logs
3. **Check metrics** - Identify bottlenecks or errors
4. **Test with kafka-console-producer/consumer** - Isolate whether issue is with Kafka or sidecar
5. **Simplify** - Test with minimal configuration to isolate the problem

### Useful Commands Reference

```bash
# Quick health check
make health

# View all logs
make docker-logs

# Restart sidecar
make restart-sidecar

# Check metrics
make metrics

# List topics
make list-topics

# Send test message
make send-test-message
```

See also:
- [QUICKSTART.md](QUICKSTART.md) - Getting started guide
- [MONITORING.md](MONITORING.md) - Production monitoring
- [CLAUDE.md](CLAUDE.md) - Implementation details
