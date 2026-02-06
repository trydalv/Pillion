# JavaScript/Node.js Client Example

Complete JavaScript/Node.js example for using the Kafka gRPC Sidecar.

## Setup

### 1. Install Dependencies

```bash
npm init -y
npm install @grpc/grpc-js @grpc/proto-loader
```

### 2. Generate gRPC Stubs

Option 1: **Dynamic Loading (Recommended for Node.js)**
```javascript
// Load proto file at runtime - no code generation needed!
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');

const packageDefinition = protoLoader.loadSync(
    '../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto',
    {
        keepCase: true,
        longs: String,
        enums: String,
        defaults: true,
        oneofs: true
    }
);
const proto = grpc.loadPackageDefinition(packageDefinition).kafka.sidecar;
```

Option 2: **Static Code Generation**
```bash
npm install -g grpc-tools

grpc_tools_node_protoc \
  --js_out=import_style=commonjs:. \
  --grpc_out=grpc_js:. \
  ../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

## Usage Examples

### Simple Producer/Consumer

**client.js:**
```javascript
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');

// Load proto file
const packageDefinition = protoLoader.loadSync(
    '../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto',
    { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true }
);
const proto = grpc.loadPackageDefinition(packageDefinition).kafka.sidecar;

// Create client (localhost only in sidecar mode)
const client = new proto.KafkaSidecar('127.0.0.1:7000',
    grpc.credentials.createInsecure());

// Produce messages (simple - no keys or headers needed)
console.log('Producing messages...');
client.Produce({
    topic: 'orders',
    messages: [
        { value: '{"orderId":"001","amount":99.99}' },
        { value: '{"orderId":"002","amount":149.99}' }
    ]
}, (err, response) => {
    if (err) {
        console.error('Produce error:', err);
        return;
    }
    console.log(`Produced: ${response.success} success, ${response.failed} failed`);

    // Consume messages (streaming)
    console.log('\nConsuming messages...');
    const stream = client.Consume({
        topics: ['orders'],
        group_id: 'node-consumer-group',
        timeout: 5000,
        max_messages: 100
    });

    stream.on('data', (message) => {
        console.log(`Consumed: topic=${message.topic}, partition=${message.partition}, ` +
                    `offset=${message.offset}, key=${message.key}, value=${message.value}`);
    });

    stream.on('end', () => {
        console.log('\nStream ended');

        // Commit offsets
        console.log('Committing offsets...');
        client.Commit({
            group_id: 'node-consumer-group',
            topics: ['orders']
        }, (err, response) => {
            if (err) {
                console.error('Commit error:', err);
                return;
            }
            console.log(`Commit status: ${response.status}`);
        });
    });

    stream.on('error', (err) => {
        console.error('Stream error:', err);
    });
});
```

### Async/Await with Promises

**async-client.js:**
```javascript
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const { promisify } = require('util');

// Load proto
const packageDefinition = protoLoader.loadSync(
    '../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto',
    { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true }
);
const proto = grpc.loadPackageDefinition(packageDefinition).kafka.sidecar;

// Create client
const client = new proto.KafkaSidecar('127.0.0.1:7000',
    grpc.credentials.createInsecure());

// Promisify methods
const produceAsync = promisify(client.Produce.bind(client));
const commitAsync = promisify(client.Commit.bind(client));

async function main() {
    try {
        // Produce
        console.log('Producing messages...');
        const produceResponse = await produceAsync({
            topic: 'orders',
            messages: [{ value: '{"orderId":"003","amount":199.99}' }]
        });
        console.log(`Produced: ${produceResponse.success} success`);

        // Consume (streaming)
        console.log('\nConsuming messages...');
        await consumeMessages();

        // Commit
        console.log('\nCommitting offsets...');
        const commitResponse = await commitAsync({
            group_id: 'node-async-group',
            topics: ['orders']
        });
        console.log(`Commit status: ${commitResponse.status}`);

    } catch (err) {
        console.error('Error:', err);
    }
}

function consumeMessages() {
    return new Promise((resolve, reject) => {
        const stream = client.Consume({
            topics: ['orders'],
            group_id: 'node-async-group',
            timeout: 5000,
            max_messages: 100
        });

        stream.on('data', (message) => {
            console.log(`Consumed: ${message.value}`);
        });

        stream.on('end', () => {
            resolve();
        });

        stream.on('error', (err) => {
            reject(err);
        });
    });
}

main();
```

### Health Check

```javascript
function checkHealth(client) {
    return new Promise((resolve, reject) => {
        client.Health({ timestamp: Date.now() }, (err, response) => {
            if (err) {
                reject(err);
                return;
            }
            console.log(`Health: ${response.status}, uptime: ${response.uptime}ms`);
            resolve(response);
        });
    });
}
```

### Admin Operations

```javascript
async function adminExamples(client) {
    const listTopics = promisify(client.ListTopics.bind(client));
    const describeTopic = promisify(client.DescribeTopic.bind(client));
    const listGroups = promisify(client.ListConsumerGroups.bind(client));
    const describeGroup = promisify(client.DescribeConsumerGroup.bind(client));

    // List topics
    const topicsResponse = await listTopics({ include_internal: false });
    console.log('Topics:', topicsResponse.topics);

    // Describe topic
    const describeResponse = await describeTopic({ name: 'orders' });
    console.log(`Topic 'orders': ${describeResponse.partitions} partitions, ` +
                `replication factor: ${describeResponse.replication_factor}`);

    // List consumer groups
    const groupsResponse = await listGroups({});
    console.log(`Consumer groups: ${groupsResponse.groups.length}`);

    // Describe consumer group
    const groupResponse = await describeGroup({ group_id: 'node-consumer-group' });
    console.log(`Group state: ${groupResponse.state}, members: ${groupResponse.members.length}`);
}
```

## Running the Example

### With Sidecar in Kubernetes

```bash
# Deploy your app with sidecar
kubectl apply -f deployment.yaml

# The app automatically connects to sidecar on localhost:7000
```

### Local Development

```bash
# Terminal 1: Start sidecar
cd kafka-sidecar-grpc
./gradlew :modules:kafka-sidecar-server:run

# Terminal 2: Run Node.js client
cd examples/clients/javascript
node client.js
```

## Optional Features

### Keys and Headers

The simplest message only needs a value:

```javascript
// Minimal - just a value
{ value: 'my message' }
```

Add a key for partition routing:

```javascript
// With key (for consistent partitioning)
{
    key: 'user-123',
    value: '{"userId":"123","action":"purchase"}'
}
```

Add headers for metadata/tracing:

```javascript
// With headers (for tracing, metadata, etc.)
{
    value: 'my message',
    headers: {
        'trace-id': 'abc-123',
        'source': 'payment-service',
        'version': '2.0'
    }
}
```

All together:

```javascript
// Key + headers (full example)
{
    key: 'order-001',
    value: '{"orderId":"001","amount":99.99}',
    headers: {
        'trace-id': 'xyz-789',
        'source': 'node-client'
    }
}
```

**When to use:**
- **No key**: For unordered events (logs, metrics)
- **With key**: For partition routing and ordering (user events, order updates)
- **Headers**: For tracing, metadata, routing hints (optional but useful for observability)

## Best Practices

### Client Wrapper Class

```javascript
class KafkaClient {
    constructor(host = '127.0.0.1', port = 7000) {
        const packageDefinition = protoLoader.loadSync(
            '../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto',
            { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true }
        );
        const proto = grpc.loadPackageDefinition(packageDefinition).kafka.sidecar;

        this.client = new proto.KafkaSidecar(`${host}:${port}`,
            grpc.credentials.createInsecure());

        // Promisify methods
        this.produce = promisify(this.client.Produce.bind(this.client));
        this.commit = promisify(this.client.Commit.bind(this.client));
        this.health = promisify(this.client.Health.bind(this.client));
        this.listTopics = promisify(this.client.ListTopics.bind(this.client));
    }

    consume(topics, groupId, timeout = 5000, maxMessages = 100) {
        return this.client.Consume({
            topics,
            group_id: groupId,
            timeout,
            max_messages: maxMessages
        });
    }

    close() {
        this.client.close();
    }
}

// Usage
const kafka = new KafkaClient();

// Produce
const response = await kafka.produce({
    topic: 'orders',
    messages: [{ value: 'test' }]
});

// Consume
const stream = kafka.consume(['orders'], 'my-group');
stream.on('data', msg => console.log(msg.value));

// Close
kafka.close();
```

### Error Handling

```javascript
function safeProduce(client, topic, value) {
    return new Promise((resolve, reject) => {
        client.Produce({
            topic,
            messages: [{ value }]
        }, (err, response) => {
            if (err) {
                // Check gRPC error codes
                if (err.code === grpc.status.UNAVAILABLE) {
                    reject(new Error('Sidecar not available'));
                } else if (err.code === grpc.status.DEADLINE_EXCEEDED) {
                    reject(new Error('Request timeout'));
                } else if (err.code === grpc.status.INVALID_ARGUMENT) {
                    reject(new Error('Invalid request'));
                } else {
                    reject(err);
                }
                return;
            }

            if (response.failed > 0) {
                reject(new Error(`Some messages failed: ${response.errors}`));
                return;
            }

            resolve(response);
        });
    });
}
```

### Streaming with Backpressure

```javascript
function consumeWithBackpressure(client, topics, groupId) {
    const stream = client.Consume({
        topics,
        group_id: groupId,
        timeout: 5000,
        max_messages: 100
    });

    let paused = false;
    let messageCount = 0;

    stream.on('data', async (message) => {
        // Pause stream while processing
        if (!paused) {
            stream.pause();
            paused = true;
        }

        try {
            await processMessage(message);
            messageCount++;

            // Commit every 10 messages
            if (messageCount % 10 === 0) {
                await new Promise((resolve, reject) => {
                    client.Commit({
                        group_id: groupId,
                        topics
                    }, (err, response) => {
                        if (err) reject(err);
                        else resolve(response);
                    });
                });
            }
        } catch (err) {
            console.error('Processing error:', err);
        } finally {
            // Resume stream
            stream.resume();
            paused = false;
        }
    });

    stream.on('error', (err) => {
        console.error('Stream error:', err);
    });

    stream.on('end', () => {
        console.log('Stream ended');
    });
}

async function processMessage(message) {
    console.log(`Processing: ${message.value}`);
    // Simulate async work
    await new Promise(resolve => setTimeout(resolve, 100));
}
```

### Batch Producer

```javascript
class BatchProducer {
    constructor(client, topic, batchSize = 100, flushInterval = 1000) {
        this.client = client;
        this.topic = topic;
        this.batchSize = batchSize;
        this.buffer = [];

        // Auto-flush on interval
        this.timer = setInterval(() => this.flush(), flushInterval);
    }

    send(value, key = null, headers = null) {
        const message = { value };
        if (key) message.key = key;
        if (headers) message.headers = headers;

        this.buffer.push(message);

        if (this.buffer.length >= this.batchSize) {
            this.flush();
        }
    }

    flush() {
        if (this.buffer.length === 0) return;

        const messages = [...this.buffer];
        this.buffer = [];

        this.client.Produce({
            topic: this.topic,
            messages
        }, (err, response) => {
            if (err) {
                console.error('Flush error:', err);
            } else {
                console.log(`Flushed ${response.success} messages`);
            }
        });
    }

    close() {
        clearInterval(this.timer);
        this.flush();
    }
}

// Usage
const producer = new BatchProducer(client, 'orders', 50, 1000);
for (let i = 0; i < 150; i++) {
    producer.send(`{"orderId":"${i}","amount":99.99}`);
}
producer.close();
```

### Configuration from Environment

```javascript
const host = process.env.KAFKA_SIDECAR_HOST || '127.0.0.1';
const port = parseInt(process.env.KAFKA_SIDECAR_PORT || '7000', 10);

const client = new proto.KafkaSidecar(`${host}:${port}`,
    grpc.credentials.createInsecure());
```

### Channel Options

```javascript
const channelOptions = {
    'grpc.keepalive_time_ms': 30000,
    'grpc.keepalive_timeout_ms': 10000,
    'grpc.keepalive_permit_without_calls': 1,
    'grpc.http2.max_pings_without_data': 0
};

const client = new proto.KafkaSidecar('127.0.0.1:7000',
    grpc.credentials.createInsecure(),
    channelOptions);
```

## Testing

### Unit Tests with Jest

**package.json:**
```json
{
  "scripts": {
    "test": "jest"
  },
  "devDependencies": {
    "jest": "^29.0.0"
  }
}
```

**client.test.js:**
```javascript
const grpc = require('@grpc/grpc-js');

// Mock client
jest.mock('@grpc/grpc-js');

describe('Kafka Client', () => {
    let mockClient;

    beforeEach(() => {
        mockClient = {
            Produce: jest.fn(),
            Consume: jest.fn(),
            Commit: jest.fn()
        };
    });

    test('produce should send messages', (done) => {
        const mockResponse = { success: 1, failed: 0 };
        mockClient.Produce.mockImplementation((req, callback) => {
            callback(null, mockResponse);
        });

        mockClient.Produce({
            topic: 'test',
            messages: [{ value: 'test' }]
        }, (err, response) => {
            expect(err).toBeNull();
            expect(response.success).toBe(1);
            done();
        });
    });
});
```

## Project Structure

```
examples/clients/javascript/
├── package.json
├── package-lock.json
├── client.js
├── async-client.js
├── kafka-client.js (wrapper class)
└── README.md
```

## Dependencies

**package.json:**
```json
{
  "name": "kafka-sidecar-client",
  "version": "1.0.0",
  "description": "Kafka gRPC Sidecar Client for Node.js",
  "main": "client.js",
  "scripts": {
    "start": "node client.js"
  },
  "dependencies": {
    "@grpc/grpc-js": "^1.9.0",
    "@grpc/proto-loader": "^0.7.0"
  },
  "devDependencies": {
    "jest": "^29.0.0"
  }
}
```

## Troubleshooting

### Connection Issues

```javascript
const net = require('net');

function testConnection(host = '127.0.0.1', port = 7000) {
    return new Promise((resolve, reject) => {
        const socket = new net.Socket();
        socket.setTimeout(2000);

        socket.on('connect', () => {
            socket.destroy();
            resolve(true);
        });

        socket.on('timeout', () => {
            socket.destroy();
            reject(new Error(`Connection timeout to ${host}:${port}`));
        });

        socket.on('error', (err) => {
            reject(new Error(`Cannot connect to ${host}:${port}: ${err.message}`));
        });

        socket.connect(port, host);
    });
}

// Test before creating client
testConnection()
    .then(() => console.log('Sidecar reachable'))
    .catch(err => console.error(err.message));
```

### Debug Logging

```javascript
// Enable gRPC debug logging
process.env.GRPC_VERBOSITY = 'DEBUG';
process.env.GRPC_TRACE = 'all';
```

## Next Steps

- See [deployment example](../../../deployment/kubernetes/sidecar-only/deployment.yaml)
- Read [gRPC service definition](../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto)
- Check [troubleshooting guide](../../../README.md#troubleshooting)
