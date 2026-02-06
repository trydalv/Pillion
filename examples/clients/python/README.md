# Python Client Example

Complete Python example for using the Kafka gRPC Sidecar.

## Setup

### 1. Install Dependencies

```bash
pip install grpcio grpcio-tools
```

### 2. Generate gRPC Stubs

```bash
# From the root of kafka-sidecar-grpc project
python -m grpc_tools.protoc \
  -I. \
  --python_out=examples/clients/python \
  --grpc_python_out=examples/clients/python \
  modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

This generates:
- `kafka_sidecar_pb2.py` - Message definitions
- `kafka_sidecar_pb2_grpc.py` - Service stub

## Usage Examples

### Simple Producer/Consumer

**client.py:**
```python
import grpc
from kafka_sidecar_pb2 import *
from kafka_sidecar_pb2_grpc import KafkaSidecarStub

def main():
    # Create gRPC channel (localhost only in sidecar mode)
    channel = grpc.insecure_channel('127.0.0.1:7000')
    client = KafkaSidecarStub(channel)

    try:
        # Produce messages (simple - no keys or headers needed)
        print("Producing messages...")
        response = client.Produce(ProduceRequest(
            topic='orders',
            messages=[
                ProducerMessage(
                    value='{"orderId":"001","amount":99.99}'
                ),
                ProducerMessage(
                    value='{"orderId":"002","amount":149.99}'
                )
            ]
        ))
        print(f'Produced: {response.success} success, {response.failed} failed')

        # Consume messages (streaming)
        print("\nConsuming messages...")
        for message in client.Consume(ConsumeRequest(
            topics=['orders'],
            group_id='python-consumer-group',
            timeout=5000,
            max_messages=100
        )):
            print(f'Consumed: topic={message.topic}, partition={message.partition}, '
                  f'offset={message.offset}, key={message.key}, value={message.value}')

        # Commit offsets
        print("\nCommitting offsets...")
        commit_response = client.Commit(CommitRequest(
            group_id='python-consumer-group',
            topics=['orders']
        ))
        print(f'Commit status: {commit_response.status}')

    finally:
        channel.close()

if __name__ == '__main__':
    main()
```

### Health Check

```python
def check_health(client):
    import time
    response = client.Health(HealthRequest(
        timestamp=int(time.time() * 1000)
    ))
    print(f'Health: {response.status}, uptime: {response.uptime}ms')
```

### Admin Operations

```python
def admin_examples(client):
    # List topics
    topics_response = client.ListTopics(ListTopicsRequest(
        include_internal=False
    ))
    print(f'Topics: {list(topics_response.topics)}')

    # Describe topic
    describe_response = client.DescribeTopic(DescribeTopicRequest(
        name='orders'
    ))
    print(f"Topic 'orders': {describe_response.partitions} partitions, "
          f"replication factor: {describe_response.replication_factor}")

    # List consumer groups
    groups_response = client.ListConsumerGroups(ListConsumerGroupsRequest())
    print(f'Consumer groups: {len(groups_response.groups)}')

    # Describe consumer group
    group_response = client.DescribeConsumerGroup(DescribeConsumerGroupRequest(
        group_id='python-consumer-group'
    ))
    print(f'Group state: {group_response.state}, members: {len(group_response.members)}')
```

### Async/Await (Python 3.7+)

**async_client.py:**
```python
import asyncio
import grpc
from kafka_sidecar_pb2 import *
from kafka_sidecar_pb2_grpc import KafkaSidecarStub

async def async_produce(client, topic, messages):
    """Async produce messages"""
    response = await client.Produce(ProduceRequest(
        topic=topic,
        messages=messages
    ))
    return response

async def async_consume(client, topics, group_id):
    """Async consume messages"""
    stream = client.Consume(ConsumeRequest(
        topics=topics,
        group_id=group_id,
        timeout=5000,
        max_messages=100
    ))

    async for message in stream:
        print(f'Consumed: {message.value}')
        yield message

async def main():
    async with grpc.aio.insecure_channel('127.0.0.1:7000') as channel:
        client = KafkaSidecarStub(channel)

        # Async produce
        response = await async_produce(client, 'orders', [
            ProducerMessage(value='{"orderId":"003","amount":199.99}')
        ])
        print(f'Produced: {response.success} success')

        # Async consume
        async for message in async_consume(client, ['orders'], 'async-group'):
            # Process message
            pass

if __name__ == '__main__':
    asyncio.run(main())
```

### Context Manager

```python
from contextlib import contextmanager

@contextmanager
def kafka_client(host='127.0.0.1', port=7000):
    """Context manager for gRPC client"""
    channel = grpc.insecure_channel(f'{host}:{port}')
    try:
        yield KafkaSidecarStub(channel)
    finally:
        channel.close()

# Usage
with kafka_client() as client:
    response = client.Produce(ProduceRequest(
        topic='orders',
        messages=[ProducerMessage(value='test')]
    ))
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

# Terminal 2: Run Python client
cd examples/clients/python
python client.py
```

## Optional Features

### Keys and Headers

The simplest message only needs a value:

```python
# Minimal - just a value
ProducerMessage(value='my message')
```

Add a key for partition routing:

```python
# With key (for consistent partitioning)
ProducerMessage(
    key='user-123',
    value='{"userId":"123","action":"purchase"}'
)
```

Add headers for metadata/tracing:

```python
# With headers (for tracing, metadata, etc.)
ProducerMessage(
    value='my message',
    headers={
        'trace-id': 'abc-123',
        'source': 'payment-service',
        'version': '2.0'
    }
)
```

All together:

```python
# Key + headers (full example)
ProducerMessage(
    key='order-001',
    value='{"orderId":"001","amount":99.99}',
    headers={
        'trace-id': 'xyz-789',
        'source': 'python-client'
    }
)
```

**When to use:**
- **No key**: For unordered events (logs, metrics)
- **With key**: For partition routing and ordering (user events, order updates)
- **Headers**: For tracing, metadata, routing hints (optional but useful for observability)

## Best Practices

### Error Handling

```python
import grpc

def safe_produce(client, topic, value):
    try:
        response = client.Produce(ProduceRequest(
            topic=topic,
            messages=[ProducerMessage(value=value)]
        ))

        if response.failed > 0:
            print(f'Some messages failed: {response.errors}')

    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.UNAVAILABLE:
            print('Sidecar not available')
        elif e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            print('Request timeout')
        elif e.code() == grpc.StatusCode.INVALID_ARGUMENT:
            print('Invalid request')
        else:
            print(f'gRPC error: {e.code()}')
    except Exception as e:
        print(f'Unexpected error: {e}')
```

### Streaming Consumer with Error Handling

```python
def consume_with_retry(client, topics, group_id, max_retries=3):
    for attempt in range(max_retries):
        try:
            for message in client.Consume(ConsumeRequest(
                topics=topics,
                group_id=group_id,
                timeout=5000,
                max_messages=100
            )):
                process_message(message)

                # Commit every 10 messages
                if message.offset % 10 == 0:
                    client.Commit(CommitRequest(
                        group_id=group_id,
                        topics=topics
                    ))
            break  # Success, exit retry loop

        except grpc.RpcError as e:
            if attempt < max_retries - 1:
                print(f'Attempt {attempt + 1} failed, retrying...')
                import time
                time.sleep(2 ** attempt)  # Exponential backoff
            else:
                print(f'All retries failed: {e}')
                raise

def process_message(message):
    print(f'Processing: {message.value}')
```

### Batch Producer

```python
class BatchProducer:
    def __init__(self, client, topic, batch_size=100):
        self.client = client
        self.topic = topic
        self.batch_size = batch_size
        self.buffer = []

    def send(self, value, key=None, headers=None):
        message = ProducerMessage(value=value)
        if key:
            message.key = key
        if headers:
            message.headers.update(headers)

        self.buffer.append(message)

        if len(self.buffer) >= self.batch_size:
            self.flush()

    def flush(self):
        if not self.buffer:
            return

        response = self.client.Produce(ProduceRequest(
            topic=self.topic,
            messages=self.buffer
        ))
        print(f'Flushed {response.success} messages')
        self.buffer.clear()

    def close(self):
        self.flush()

# Usage
producer = BatchProducer(client, 'orders', batch_size=50)
for i in range(150):
    producer.send(f'{{"orderId":"{i}","amount":99.99}}')
producer.close()
```

### Configuration from Environment

```python
import os

def create_client():
    host = os.getenv('KAFKA_SIDECAR_HOST', '127.0.0.1')
    port = int(os.getenv('KAFKA_SIDECAR_PORT', '7000'))

    channel = grpc.insecure_channel(f'{host}:{port}')
    return KafkaSidecarStub(channel)

client = create_client()
```

### Channel Options

```python
# With custom options
options = [
    ('grpc.keepalive_time_ms', 30000),
    ('grpc.keepalive_timeout_ms', 10000),
    ('grpc.keepalive_permit_without_calls', True),
    ('grpc.http2.max_pings_without_data', 0)
]

channel = grpc.insecure_channel('127.0.0.1:7000', options=options)
client = KafkaSidecarStub(channel)
```

## Testing

### Unit Tests

```python
import unittest
from unittest.mock import Mock, patch

class TestKafkaClient(unittest.TestCase):
    def setUp(self):
        self.mock_channel = Mock()
        self.client = KafkaSidecarStub(self.mock_channel)

    def test_produce_success(self):
        # Mock response
        mock_response = ProduceResponse(success=1, failed=0)
        self.client.Produce = Mock(return_value=mock_response)

        # Test
        response = self.client.Produce(ProduceRequest(
            topic='test',
            messages=[ProducerMessage(value='test')]
        ))

        self.assertEqual(response.success, 1)
        self.assertEqual(response.failed, 0)

if __name__ == '__main__':
    unittest.main()
```

## Troubleshooting

### Import Errors

If you get import errors:
```bash
# Make sure generated files are in your Python path
export PYTHONPATH="${PYTHONPATH}:$(pwd)"

# Or install as package
pip install -e .
```

### Connection Issues

```python
# Test connectivity
import socket

def check_connection(host='127.0.0.1', port=7000):
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2)
        result = sock.connect_ex((host, port))
        sock.close()
        return result == 0
    except Exception as e:
        return False

if not check_connection():
    print('Cannot connect to sidecar on 127.0.0.1:7000')
```

### Debug Logging

```python
import logging

# Enable gRPC debug logging
logging.basicConfig(level=logging.DEBUG)
grpc_logger = logging.getLogger('grpc')
grpc_logger.setLevel(logging.DEBUG)
```

## Dependencies

**requirements.txt:**
```
grpcio>=1.60.0
grpcio-tools>=1.60.0
protobuf>=4.25.0
```

Install:
```bash
pip install -r requirements.txt
```

## Next Steps

- See [deployment example](../../../deployment/kubernetes/sidecar-only/deployment.yaml)
- Read [gRPC service definition](../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto)
- Check [troubleshooting guide](../../../README.md#troubleshooting)
