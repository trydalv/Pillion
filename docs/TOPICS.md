# Kafka Topics Management Guide

This guide explains how Kafka topics are managed in your organization and how to work with them effectively.

## Understanding Topic Management

### Why Can't I Create Topics from My Application?

**Short answer:** Topic creation is an infrastructure operation, not an application operation.

**Detailed explanation:**

The Kafka Sidecar is designed for **data operations** (produce, consume), not **infrastructure operations** (create topics, modify configs). Here's why:

| Concern | Reason |
|---------|--------|
| **Safety** | Prevents accidental topic deletion or misconfiguration in production |
| **Governance** | Topics follow organizational naming standards and policies |
| **Resource Management** | Partition count, replication factor, and retention policies are standardized |
| **Security** | Topic-level ACLs and permissions managed by platform team |
| **Auditability** | All topic changes tracked through CI/CD and approval workflows |

### What CAN You Do?

**Read-only operations** - Available in the sidecar:
- List available topics (`listTopics()`)
- Describe topic metadata (`describeTopic()`)
- Produce to existing topics
- Consume from existing topics
- List consumer groups (`listConsumerGroups()`)
- Describe consumer group status (`describeConsumerGroup()`)

**Admin operations** - Handled by platform team:
- Create topics
- Delete topics
- Alter topic configurations
- Manage ACLs
- Partition reassignment

## Topic Lifecycle Workflow

### Development Environment

For **local development** in Kubernetes, you can manually create topics if you have admin access:

```bash
# Deploy sidecar to Kubernetes
make k8s-deploy

# Find a Kafka pod
KAFKA_POD=$(kubectl get pods -n confluent-operator -l app=kafka -o jsonpath='{.items[0].metadata.name}')

# Create a topic for testing
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-topics \
  --create --topic orders \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 3
```

**Verify topic creation:**
```bash
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-topics \
  --list \
  --bootstrap-server localhost:9092
```

### Production Environment

For **production**, topic auto-creation is **disabled**. You must request topic creation through the proper workflow.

## Topic Request Workflow

### Step 1: Determine Your Requirements

Before requesting a topic, answer these questions:

| Question | Guidance |
|----------|----------|
| **Topic name** | Use naming convention: `{domain}.{entity}.{version}` (e.g., `orders.created.v1`) |
| **Purpose** | What data will this topic contain? |
| **Partitions** | Default: 3-6 for most use cases. Higher for high-throughput topics (e.g., 12-24). |
| **Replication Factor** | Default: 3 (production). Never use 1 in production. |
| **Retention** | How long to keep data? Default: 7 days. Options: 1d, 7d, 30d, 90d, forever. |
| **Cleanup Policy** | `delete` (default) or `compact` (for keyed data/state). |
| **Expected Throughput** | Messages/second (helps determine partition count). |
| **Producers** | Which services will produce to this topic? |
| **Consumers** | Which services will consume from this topic? |

### Step 2: Choose Your Request Method

Your organization may have one of these workflows:

#### Option A: Self-Service Portal (Recommended)

Many organizations have a web portal for topic requests:

```
1. Go to: https://kafka-portal.yourcompany.com
2. Click "Request New Topic"
3. Fill out the form with requirements (see Step 1)
4. Submit
5. Auto-approved for dev/staging
6. Approval required for production (1-2 days)
7. Receive notification when topic is ready
```

#### Option B: Infrastructure-as-Code (GitOps)

Topics defined in code and deployed via CI/CD:

```yaml
# File: kafka-topics/orders-service-topics.yaml
topics:
  - name: orders.created.v1
    partitions: 6
    replication_factor: 3
    retention_ms: 604800000  # 7 days
    cleanup_policy: delete
    config:
      compression.type: lz4
      min.insync.replicas: 2
```

**Steps:**
1. Create PR with topic definition
2. Platform team reviews
3. Merge to main
4. CI/CD creates topic automatically
5. Verify topic exists

#### Option C: Ticket System (Legacy)

For organizations without automation:

1. File a ticket: "Create Kafka Topic"
2. Include all requirements from Step 1
3. Wait for platform team to create topic
4. Receive notification with topic details

### Step 3: Verify Topic Creation

Once you receive confirmation, verify the topic exists:

**Using the sidecar client:**
```kotlin
val client = KafkaSidecarClient("localhost", 7000)

// List all topics
val topics = client.listTopics()
println(topics)  // Should include your new topic

// Describe your topic
val topicInfo = client.describeTopic("orders.created.v1")
println("Partitions: ${topicInfo.partitions}")
println("Replication: ${topicInfo.replicationFactor}")
```

**Using Kafka CLI:**
```bash
# List topics
kafka-topics --list --bootstrap-server broker:9092

# Describe specific topic
kafka-topics --describe --topic orders.created.v1 --bootstrap-server broker:9092
```

### Step 4: Start Using the Topic

```kotlin
// Produce to your new topic
client.produce("orders.created.v1", listOf(
    ProducerMessage(
        key = "order-123",
        value = """{"orderId":"123","amount":99.99}""",
        headers = mapOf("version" to "1.0")
    )
))

// Consume from your new topic
client.consumeFlow(listOf("orders.created.v1"), "order-processor-group")
    .collect { message ->
        processOrder(message)
        client.commit("order-processor-group", listOf("orders.created.v1"))
    }
```

## Topic Naming Best Practices

### Recommended Naming Convention

```
{domain}.{entity}.{event-type}.{version}
```

**Examples:**
- `orders.order.created.v1` - Order creation events
- `payments.payment.completed.v1` - Payment completion events
- `inventory.product.updated.v2` - Product update events (v2)
- `notifications.email.sent.v1` - Email sent events

### Rules

1. **Use lowercase** - `orders.created` not `Orders.Created`
2. **Use dots for hierarchy** - `orders.created` not `orders_created`
3. **Use hyphens within words** - `payment-failed` not `payment_failed`
4. **Include version** - Enables schema evolution
5. **Be descriptive** - `payment.completed` not `payment.done`
6. **Avoid abbreviations** - `notification.sent` not `notif.sent`

### Anti-Patterns

**Too vague:**
- `data` - What data?
- `events` - What events?
- `topic1` - Not descriptive

**Too specific:**
- `orders.created.from.web.app.v1.prod` - Overly coupled to implementation

**Wrong separators:**
- `orders_created_v1` - Underscores (harder to read)
- `OrdersCreated` - CamelCase (convention is lowercase)

## Managing Existing Topics

### Listing Available Topics

```kotlin
// Using the sidecar client
val client = KafkaSidecarClient("localhost", 7000)
val topics = client.listTopics()

topics.forEach { topic ->
    println("Topic: ${topic.name}")
}
```

### Getting Topic Details

```kotlin
val topicInfo = client.describeTopic("orders.created.v1")

println("""
    Name: ${topicInfo.name}
    Partitions: ${topicInfo.partitions.size}
    Replication Factor: ${topicInfo.replicationFactor}
    Configs: ${topicInfo.configs}
""")
```

### Checking Consumer Group Status

```kotlin
// List all consumer groups
val groups = client.listConsumerGroups()

groups.forEach { group ->
    println("Consumer Group: ${group.groupId}")
}

// Describe a specific consumer group
val groupInfo = client.describeConsumerGroup("order-processor-group")

println("""
    Group: ${groupInfo.groupId}
    State: ${groupInfo.state}
    Members: ${groupInfo.members.size}
    Coordinator: ${groupInfo.coordinator}
""")
```

## Modifying Topics

### Changing Topic Configuration

**You cannot change topic configs from the application.** Submit a request through the same workflow as topic creation.

**Example modifications:**
- Increase partition count (cannot decrease!)
- Change retention period
- Update compression settings
- Modify `min.insync.replicas`

**Request format:**
```
Topic: orders.created.v1
Change: Increase partitions from 6 to 12
Reason: Throughput increased from 1K to 10K msg/s
```

### Deleting Topics

**You cannot delete topics from the application.** Submit a request to the platform team.

**Warning:** Topic deletion is **irreversible** and will:
- Delete all messages in the topic
- Break any producers/consumers still using it
- Require explicit approval from platform team

**Better alternatives:**
- Set retention to 1 day to automatically purge old data
- Stop producing to the topic (let it become empty naturally)
- Mark as deprecated in documentation

## Common Scenarios

### Scenario 1: Local Development

**Goal:** Quick iteration without waiting for approvals.

**Solution:** Create topics manually in your Kubernetes test environment:
```bash
# Deploy sidecar to Kubernetes
make k8s-deploy

# Find a Kafka pod
KAFKA_POD=$(kubectl get pods -n confluent-operator -l app=kafka -o jsonpath='{.items[0].metadata.name}')

# Create topic for testing
kubectl exec -it $KAFKA_POD -n confluent-operator -- kafka-topics \
  --create \
  --topic test.orders.v1 \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 3 \
  --config retention.ms=86400000  # 1 day
```

### Scenario 2: New Microservice in Production

**Goal:** New service needs topics for its events.

**Workflow:**
1. **Design phase:** Identify topics needed (e.g., `users.registered.v1`, `users.updated.v1`)
2. **Request topics:** Submit via portal/IaC before deployment
3. **Wait for approval:** Production topics require approval (1-2 days)
4. **Verify:** Use `listTopics()` to confirm creation
5. **Deploy service:** Now safe to deploy since topics exist

**Timeline:**
```
Day 1: Submit topic request
Day 2: Platform team approves + creates topics
Day 3: Deploy microservice to production
```

### Scenario 3: Migrating to New Topic Version

**Goal:** Change message schema without breaking consumers.

**Strategy: Dual-write + dual-read:**

```kotlin
// Phase 1: Start producing to BOTH old and new versions
fun publishOrderCreated(order: Order) {
    // Old version (v1)
    client.produce("orders.created.v1", listOf(
        ProducerMessage(value = serializeV1(order))
    ))

    // New version (v2) - with new schema
    client.produce("orders.created.v2", listOf(
        ProducerMessage(value = serializeV2(order))
    ))
}

// Phase 2: Update consumers to read from v2
client.consumeFlow(listOf("orders.created.v2"), "consumer-group")

// Phase 3: Stop producing to v1 after all consumers migrated

// Phase 4: Request deletion of v1 topic (after retention period)
```

### Scenario 4: High-Throughput Topic

**Goal:** Topic receiving 50K+ messages/second.

**Considerations:**
- **Partitions:** 24+ (more parallelism for consumers)
- **Replication:** 3 (for reliability)
- **Compression:** LZ4 or Snappy (reduce network load)
- **Batch size:** Increase producer batch size
- **Min ISR:** 2 (balance between durability and performance)

**Request template:**
```yaml
topic: events.clickstream.v1
partitions: 24
replication_factor: 3
retention_ms: 259200000  # 3 days (shorter for high volume)
compression_type: lz4
min_insync_replicas: 2
```

## FAQ

### Q: How long does topic creation take?

**A:** Depends on environment and workflow:
- **Local development:** Instant (auto-create)
- **Dev/Staging:** Minutes to hours (often auto-approved)
- **Production:** 1-3 days (requires approval)

### Q: What happens if I produce to a non-existent topic?

**A:** Depends on Kafka configuration:
- **Auto-create enabled** (dev): Topic created automatically with default settings
- **Auto-create disabled** (prod): Error `UnknownTopicOrPartitionException`

### Q: Can I change the number of partitions later?

**A:** Yes, but only **increase** (never decrease):
- Submit modification request
- Kafka adds new partitions
- New messages distributed across all partitions
- Existing messages stay in original partitions

### Q: How do I know how many partitions I need?

**A:** Use this formula:
```
partitions = max(
    target_throughput_mb_per_sec / producer_throughput_per_partition,
    target_throughput_mb_per_sec / consumer_throughput_per_partition
)
```

**Rule of thumb:**
- Low volume (<1K msg/s): 3 partitions
- Medium volume (1K-10K msg/s): 6 partitions
- High volume (10K-50K msg/s): 12 partitions
- Very high volume (>50K msg/s): 24+ partitions

### Q: What's the difference between retention and cleanup policy?

**A:**
- **Retention:** How long to keep messages (time-based: 7 days, or size-based: 10GB)
- **Cleanup Policy:**
  - `delete`: Delete old messages after retention period
  - `compact`: Keep only latest value per key (for state/changelog topics)

### Q: Can multiple teams/services use the same topic?

**A:** Generally **no**:
- Each topic should have a clear owner (single producing service)
- Multiple consumers are fine (different consumer groups)
- Prevents coupling between services

**Exception:** Shared event/audit topics (e.g., `platform.audit.v1`)

### Q: How do I monitor my topics?

**A:** See [MONITORING.md](MONITORING.md) for details. Quick checks:
```bash
# Using sidecar metrics
curl http://localhost:9090/actuator/prometheus | grep kafka_producer_messages_sent_total

# Using Kafka tools
kafka-consumer-groups --bootstrap-server broker:9092 --describe --group my-group
```

## Resources

- **[QUICKSTART.md](QUICKSTART.md)** - Local development setup
- **[TROUBLESHOOTING.md](TROUBLESHOOTING.md)** - Common topic-related errors
- **[MONITORING.md](MONITORING.md)** - Production monitoring
- **[CLAUDE.md](CLAUDE.md)** - Implementation details

## Internal Resources

Check your organization's internal documentation for:
- Topic request portal URL
- Topic naming standards
- SLA for topic creation
- Contact info for platform team
- CI/CD pipeline for infrastructure-as-code
