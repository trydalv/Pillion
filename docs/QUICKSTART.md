# Quick Start Guide - Kubernetes Deployment

This guide will get you from zero to sending your first Kafka message through the sidecar in Kubernetes.

## Prerequisites

Before you start, make sure you have:
- Java 21+ installed (`java -version`)
- kubectl configured to access your Kubernetes cluster
- **Access to a Kafka broker in your Kubernetes cluster**
- Basic Kotlin knowledge (coroutines helpful but not required)
- A code editor (IntelliJ IDEA recommended)

## What You'll Build

By the end of this guide, you'll have:
1. The Kafka sidecar deployed in Kubernetes
2. A test client application using the sidecar
3. Successfully sent and received messages through the sidecar

## Important Note

**This sidecar requires an existing Kafka broker.** It does NOT create or manage Kafka infrastructure.

Ask your platform team for:
- Kafka bootstrap servers address (e.g., `kafka.confluent-operator.svc.cluster.local:9071`)
- Namespace where Kafka is running
- Any authentication credentials if required

## Step 1: Configure Kafka Connection

Edit the ConfigMap in `deployment/kubernetes/base/configmap.yaml`:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: kafka-sidecar-config
data:
  application.yml: |
    kafka:
      bootstrap-servers: YOUR_KAFKA_BROKER:9092  # Update this!
      producer:
        compression-type: LZ4
        acks: ALL
        enable-idempotence: true
      consumer:
        enable-auto-commit: false
        isolation-level: READ_COMMITTED
        auto-offset-reset: earliest
```

## Step 2: Deploy the Sidecar

```bash
# Deploy all Kubernetes resources
make k8s-deploy

# Or manually:
kubectl apply -f deployment/kubernetes/base/

# Check deployment status
kubectl get pods -n confluent-operator -l app=kafka-sidecar
```

You should see:
```
NAME                                  READY   STATUS    RESTARTS   AGE
kafka-sidecar-test-xxxxxxxxxx-xxxxx   2/2     Running   0          30s
```

## Step 3: Verify Sidecar Connectivity

```bash
# View sidecar logs
make k8s-logs

# Or:
kubectl logs -f -l app=kafka-sidecar -c kafka-sidecar -n confluent-operator

# Check for successful startup
# You should see:
# "Started KafkaSidecarApplication"
# "TCP server listening on port 7000"
# "Metrics server started on port 9090"
```

## Step 4: Port-Forward to Access Sidecar

```bash
# Forward ports to your local machine
kubectl port-forward svc/kafka-sidecar-test 7000:7000 9090:9090 -n confluent-operator

# In another terminal, check health
curl http://localhost:9090/health

# Should return:
# {"status":"UP","uptime":12345}
```

## Step 5: Run the Example Client Locally

The example client will connect to the sidecar running in Kubernetes:

```bash
# Run the standalone Kotlin example (connects via port-forward)
./gradlew :examples:kotlin-standalone:run
```

Wait for the app to start. You should see output like:

```
Connecting to Kafka Sidecar at localhost:7000
Health check: Status=UP, Uptime=123456ms
Producing message to orders topic...
Message sent successfully: success=1, failed=0
Starting consumer flow...
```

## Step 6: Watch Messages Flow

The Kotlin standalone example will:

1. **Send a test message** to the `orders` topic via the sidecar
2. **Start consuming** from the same topic
3. **Display received messages** in the console
4. **Commit offsets** after processing

You should see output like:

```
Received message:
  Topic: orders
  Partition: 0
  Offset: 42
  Key: customer-001
  Value: {"orderId":"order-001","amount":99.99}
  Headers: {source=kotlin-example}

Committed offsets for group: kotlin-example-group
```

**Congratulations!** You just sent and received your first Kafka message through the sidecar!

## What Just Happened?

Let's break down what happened:

1. **Kotlin client connected** → To sidecar via port-forward (TCP port 7000)
2. **Client produced message** → Binary protocol (ProtoBuf) to sidecar
3. **Sidecar sent to Kafka** → Your Kafka broker in Kubernetes
4. **Kafka stored message** → In the `orders` topic
5. **Sidecar consumed message** → Polling Kafka with consumer group
6. **Client received message** → Via the consumeFlow() API with coroutines

```
[Kotlin Client] → [Port Forward] → [Kafka Sidecar Pod] → [Kafka Broker]
  (localhost)       (localhost:7000)   (K8s Service)        (K8s)
                   ↓                    ↓                    ↓
                HTTP REST           TCP Binary          Kafka Protocol
```

The key point: **The sidecar runs in Kubernetes alongside your app, handling all Kafka complexity.**

## Understanding the Deployment

### Deployment Architecture

The sidecar uses the Kubernetes sidecar pattern:

```yaml
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      containers:
      - name: test-client  # Your application container
        env:
        - name: KAFKA_SIDECAR_HOST
          value: "localhost"  # Same pod!
        - name: KAFKA_SIDECAR_PORT
          value: "7000"

      - name: kafka-sidecar  # Sidecar container
        image: kafka-tcp-sidecar:latest
        ports:
        - containerPort: 7000  # TCP binary protocol
        - containerPort: 9090  # HTTP metrics
```

Both containers run in the same pod and communicate via `localhost`.

## Next Steps

### Explore the Code

Open `examples/kotlin-standalone/src/main/kotlin/` and check out:

**1. Configuration** - How the client connects:
```kotlin
fun main() = runBlocking {
    val client = KafkaSidecarClient(
        host = "localhost",  // Sidecar via port-forward
        port = 7000
    )
}
```

**2. Producing Messages**:
```kotlin
suspend fun produceMessages(client: KafkaSidecarClient) {
    val result = client.produce("orders", listOf(
        ProducerMessage(
            key = "customer-001",
            value = """{"orderId":"order-001","amount":99.99}""",
            headers = mapOf("source" to "kotlin-example")
        )
    ))
    println("Sent: success=${result.success}, failed=${result.failed}")
}
```

**3. Consuming Messages**:
```kotlin
suspend fun consumeMessages(client: KafkaSidecarClient) {
    client.consumeFlow(listOf("orders"), "kotlin-example-group")
        .collect { message ->
            println("Received: ${message.value}")
            client.commit("kotlin-example-group", listOf("orders"))
        }
}
```

### Check Sidecar Metrics

```bash
# With port-forward active, check metrics
curl http://localhost:9090/actuator/prometheus | grep kafka_producer
curl http://localhost:9090/actuator/prometheus | grep kafka_consumer
curl http://localhost:9090/actuator/prometheus | grep tcp_
```

### Deploy Your Own Application

To deploy your application with the sidecar:

1. Add the sidecar container to your deployment YAML
2. Configure your app to connect to `localhost:7000`
3. Deploy: `kubectl apply -f your-deployment.yaml`

See [DEPLOYMENT.md](DEPLOYMENT.md) for complete deployment guide.

## Understanding Consumer Groups

**What's a consumer group?**
- A unique identifier for your application's consumers
- Each consumer group gets its own copy of messages
- Messages are divided among consumers in the same group

**Example:**
```kotlin
// Consumer group 1 - Order processing
client.consumeFlow(listOf("orders"), "order-processor")

// Consumer group 2 - Analytics (independent!)
client.consumeFlow(listOf("orders"), "analytics-service")

// Both receive ALL messages from the orders topic
```

**Best practice:**
- Use one consumer group per application/microservice
- Use descriptive names: `{service-name}-consumer` (e.g., `order-service-consumer`)

## Common Issues

### Sidecar Can't Connect to Kafka

**Error in logs:** `Connection to node -1 could not be established`

**Fix:** Verify Kafka bootstrap servers in ConfigMap:
```bash
# Check current config
kubectl get configmap kafka-sidecar-config -n confluent-operator -o yaml

# Update if needed
kubectl edit configmap kafka-sidecar-config -n confluent-operator

# Restart pods to pick up changes
kubectl rollout restart deployment kafka-sidecar-test -n confluent-operator
```

### Connection Refused to Sidecar

**Error:** `Connection refused: localhost/127.0.0.1:7000`

**Fix:**
```bash
# Check sidecar pod is running
kubectl get pods -n confluent-operator -l app=kafka-sidecar

# Check sidecar container logs
kubectl logs -f POD_NAME -c kafka-sidecar -n confluent-operator

# Restart if needed
kubectl delete pod POD_NAME -n confluent-operator
```

### Port-Forward Not Working

**Error:** `Unable to listen on port 7000`

**Fix:**
```bash
# Check if port is already in use
lsof -i :7000

# Kill the process or use different local port
kubectl port-forward svc/kafka-sidecar-test 7001:7000 9091:9090 -n confluent-operator

# Update your app config to use 7001
```

### Topic Doesn't Exist

**Error:** `Unknown topic or partition`

**Fix:**
- Topics must exist before you can produce/consume
- Ask your platform team to create the topic
- See [TOPICS.md](TOPICS.md) for topic request workflow

## Cleanup

When you're done experimenting:

```bash
# Stop port-forward (Ctrl+C in its terminal)

# Stop the Kotlin example (Ctrl+C in its terminal)

# Delete Kubernetes resources (optional)
make k8s-clean

# Or:
kubectl delete -f deployment/kubernetes/base/ -n confluent-operator
```

## Configuration Reference

### Sidecar Configuration (ConfigMap)

```yaml
kafka:
  bootstrap-servers: kafka-broker:9092  # Your Kafka broker

  producer:
    compression-type: LZ4       # Compression for messages
    acks: ALL                   # Wait for all replicas
    enable-idempotence: true    # Exactly-once semantics

  consumer:
    enable-auto-commit: false         # Manual commit for control
    isolation-level: READ_COMMITTED   # Read only committed messages
    auto-offset-reset: earliest       # Start from beginning if no offset
```

### Client Configuration

In your Kotlin application:

```kotlin
val client = KafkaSidecarClient(
    host = "localhost",  // Same pod in Kubernetes
    port = 7000          // Sidecar TCP port
)
```

## Next: Deep Dive

Ready for more? Check out:

- **[DEPLOYMENT.md](DEPLOYMENT.md)** - Complete Kubernetes deployment guide
- **[TOPICS.md](TOPICS.md)** - How to work with Kafka topics
- **[TROUBLESHOOTING.md](TROUBLESHOOTING.md)** - Common errors and fixes
- **[MONITORING.md](MONITORING.md)** - Production monitoring guide
- **[Kotlin Standalone Example](../examples/kotlin-standalone/)** - Full working code

## Questions?

**Q: Do I need to understand ProtoBuf?**
A: No! The client library handles all serialization. You just work with Kotlin data classes.

**Q: Can I use this in production?**
A: Yes! Just deploy the sidecar pattern in your application's deployment. See [DEPLOYMENT.md](DEPLOYMENT.md).

**Q: How do I create Kafka topics?**
A: You don't! Topics are managed by your platform team. See [TOPICS.md](TOPICS.md) for the workflow.

**Q: What if I don't have a Kafka broker in Kubernetes?**
A: Your organization should provide a Kafka cluster. Talk to your platform team.

**Q: Can the sidecar manage Kafka infrastructure?**
A: No. The sidecar only handles message production/consumption. Kafka cluster management is done by platform teams using dedicated tools.

**Q: How do I monitor the sidecar in production?**
A: Use Prometheus to scrape metrics from port 9090. See [MONITORING.md](MONITORING.md) for details.
