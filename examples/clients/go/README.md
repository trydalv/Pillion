# Go Client Example

Complete Go example for using the Kafka gRPC Sidecar.

## Setup

### 1. Install Dependencies

```bash
go mod init kafka-sidecar-client

go get google.golang.org/grpc@latest
go get google.golang.org/protobuf@latest
```

### 2. Generate gRPC Stubs

```bash
# Install protoc-gen-go and protoc-gen-go-grpc
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# Generate stubs
protoc \
  --go_out=. \
  --go_opt=paths=source_relative \
  --go-grpc_out=. \
  --go-grpc_opt=paths=source_relative \
  ../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto
```

This generates:
- `kafka_sidecar.pb.go` - Message definitions
- `kafka_sidecar_grpc.pb.go` - Service client

## Usage Examples

### Simple Producer/Consumer

**main.go:**
```go
package main

import (
    "context"
    "fmt"
    "io"
    "log"

    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"

    pb "kafka-sidecar-client/kafka/sidecar"
)

func main() {
    // Create gRPC connection (localhost only in sidecar mode)
    conn, err := grpc.Dial("127.0.0.1:7000",
        grpc.WithTransportCredentials(insecure.NewCredentials()))
    if err != nil {
        log.Fatalf("Failed to connect: %v", err)
    }
    defer conn.Close()

    client := pb.NewKafkaSidecarClient(conn)
    ctx := context.Background()

    // Produce messages (simple - no keys or headers needed)
    fmt.Println("Producing messages...")
    produceResp, err := client.Produce(ctx, &pb.ProduceRequest{
        Topic: "orders",
        Messages: []*pb.ProducerMessage{
            {Value: `{"orderId":"001","amount":99.99}`},
            {Value: `{"orderId":"002","amount":149.99}`},
        },
    })
    if err != nil {
        log.Fatalf("Produce failed: %v", err)
    }
    fmt.Printf("Produced: %d success, %d failed\n", produceResp.Success, produceResp.Failed)

    // Consume messages (streaming)
    fmt.Println("\nConsuming messages...")
    stream, err := client.Consume(ctx, &pb.ConsumeRequest{
        Topics:      []string{"orders"},
        GroupId:     "go-consumer-group",
        Timeout:     5000,
        MaxMessages: 100,
    })
    if err != nil {
        log.Fatalf("Consume failed: %v", err)
    }

    for {
        message, err := stream.Recv()
        if err == io.EOF {
            break
        }
        if err != nil {
            log.Fatalf("Stream error: %v", err)
        }
        fmt.Printf("Consumed: topic=%s, partition=%d, offset=%d, key=%s, value=%s\n",
            message.Topic, message.Partition, message.Offset, message.Key, message.Value)
    }

    // Commit offsets
    fmt.Println("\nCommitting offsets...")
    commitResp, err := client.Commit(ctx, &pb.CommitRequest{
        GroupId: "go-consumer-group",
        Topics:  []string{"orders"},
    })
    if err != nil {
        log.Fatalf("Commit failed: %v", err)
    }
    fmt.Printf("Commit status: %s\n", commitResp.Status)
}
```

### Health Check

```go
func checkHealth(client pb.KafkaSidecarClient) error {
    ctx := context.Background()

    resp, err := client.Health(ctx, &pb.HealthRequest{
        Timestamp: time.Now().UnixMilli(),
    })
    if err != nil {
        return err
    }

    fmt.Printf("Health: %s, uptime: %dms\n", resp.Status, resp.Uptime)
    return nil
}
```

### Admin Operations

```go
func adminExamples(client pb.KafkaSidecarClient) error {
    ctx := context.Background()

    // List topics
    topicsResp, err := client.ListTopics(ctx, &pb.ListTopicsRequest{
        IncludeInternal: false,
    })
    if err != nil {
        return err
    }
    fmt.Printf("Topics: %v\n", topicsResp.Topics)

    // Describe topic
    describeResp, err := client.DescribeTopic(ctx, &pb.DescribeTopicRequest{
        Name: "orders",
    })
    if err != nil {
        return err
    }
    fmt.Printf("Topic 'orders': %d partitions, replication factor: %d\n",
        describeResp.Partitions, describeResp.ReplicationFactor)

    // List consumer groups
    groupsResp, err := client.ListConsumerGroups(ctx, &pb.ListConsumerGroupsRequest{})
    if err != nil {
        return err
    }
    fmt.Printf("Consumer groups: %d\n", len(groupsResp.Groups))

    // Describe consumer group
    groupResp, err := client.DescribeConsumerGroup(ctx, &pb.DescribeConsumerGroupRequest{
        GroupId: "go-consumer-group",
    })
    if err != nil {
        return err
    }
    fmt.Printf("Group state: %s, members: %d\n", groupResp.State, len(groupResp.Members))

    return nil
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

# Terminal 2: Run Go client
cd examples/clients/go
go run main.go
```

## Optional Features

### Keys and Headers

The simplest message only needs a value:

```go
// Minimal - just a value
&pb.ProducerMessage{
    Value: "my message",
}
```

Add a key for partition routing:

```go
// With key (for consistent partitioning)
&pb.ProducerMessage{
    Key:   "user-123",
    Value: `{"userId":"123","action":"purchase"}`,
}
```

Add headers for metadata/tracing:

```go
// With headers (for tracing, metadata, etc.)
&pb.ProducerMessage{
    Value: "my message",
    Headers: map[string]string{
        "trace-id": "abc-123",
        "source":   "payment-service",
        "version":  "2.0",
    },
}
```

All together:

```go
// Key + headers (full example)
&pb.ProducerMessage{
    Key:   "order-001",
    Value: `{"orderId":"001","amount":99.99}`,
    Headers: map[string]string{
        "trace-id": "xyz-789",
        "source":   "go-client",
    },
}
```

**When to use:**
- **No key**: For unordered events (logs, metrics)
- **With key**: For partition routing and ordering (user events, order updates)
- **Headers**: For tracing, metadata, routing hints (optional but useful for observability)

## Best Practices

### Connection Management

```go
type KafkaClient struct {
    conn   *grpc.ClientConn
    client pb.KafkaSidecarClient
}

func NewKafkaClient(host string, port int) (*KafkaClient, error) {
    addr := fmt.Sprintf("%s:%d", host, port)
    conn, err := grpc.Dial(addr,
        grpc.WithTransportCredentials(insecure.NewCredentials()),
        grpc.WithKeepaliveParams(keepalive.ClientParameters{
            Time:                30 * time.Second,
            Timeout:             10 * time.Second,
            PermitWithoutStream: true,
        }))
    if err != nil {
        return nil, fmt.Errorf("failed to connect: %w", err)
    }

    return &KafkaClient{
        conn:   conn,
        client: pb.NewKafkaSidecarClient(conn),
    }, nil
}

func (k *KafkaClient) Close() error {
    return k.conn.Close()
}

// Usage
client, err := NewKafkaClient("127.0.0.1", 7000)
if err != nil {
    log.Fatal(err)
}
defer client.Close()
```

### Error Handling

```go
import (
    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"
)

func safeProduce(client pb.KafkaSidecarClient, topic, value string) error {
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    resp, err := client.Produce(ctx, &pb.ProduceRequest{
        Topic: topic,
        Messages: []*pb.ProducerMessage{
            {Value: value},
        },
    })

    if err != nil {
        st, ok := status.FromError(err)
        if ok {
            switch st.Code() {
            case codes.Unavailable:
                return fmt.Errorf("sidecar not available: %w", err)
            case codes.DeadlineExceeded:
                return fmt.Errorf("request timeout: %w", err)
            case codes.InvalidArgument:
                return fmt.Errorf("invalid request: %w", err)
            default:
                return fmt.Errorf("grpc error: %w", err)
            }
        }
        return err
    }

    if resp.Failed > 0 {
        return fmt.Errorf("some messages failed: %v", resp.Errors)
    }

    return nil
}
```

### Streaming Consumer with Context

```go
func consumeWithContext(client pb.KafkaSidecarClient, topics []string, groupID string) error {
    // Use context for cancellation
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    // Handle signals for graceful shutdown
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

    go func() {
        <-sigChan
        fmt.Println("\nShutting down...")
        cancel()
    }()

    stream, err := client.Consume(ctx, &pb.ConsumeRequest{
        Topics:      topics,
        GroupId:     groupID,
        Timeout:     5000,
        MaxMessages: 100,
    })
    if err != nil {
        return err
    }

    messageCount := 0
    for {
        message, err := stream.Recv()
        if err == io.EOF {
            break
        }
        if err != nil {
            if ctx.Err() == context.Canceled {
                fmt.Println("Context canceled, stopping consumer")
                break
            }
            return err
        }

        processMessage(message)
        messageCount++

        // Commit every 10 messages
        if messageCount%10 == 0 {
            _, err := client.Commit(ctx, &pb.CommitRequest{
                GroupId: groupID,
                Topics:  topics,
            })
            if err != nil {
                log.Printf("Commit failed: %v", err)
            }
        }
    }

    return nil
}

func processMessage(msg *pb.KafkaMessage) {
    fmt.Printf("Processing: %s\n", msg.Value)
}
```

### Batch Producer

```go
type BatchProducer struct {
    client    pb.KafkaSidecarClient
    topic     string
    batchSize int
    buffer    []*pb.ProducerMessage
    mu        sync.Mutex
}

func NewBatchProducer(client pb.KafkaSidecarClient, topic string, batchSize int) *BatchProducer {
    return &BatchProducer{
        client:    client,
        topic:     topic,
        batchSize: batchSize,
        buffer:    make([]*pb.ProducerMessage, 0, batchSize),
    }
}

func (p *BatchProducer) Send(value string, key string, headers map[string]string) error {
    p.mu.Lock()
    defer p.mu.Unlock()

    message := &pb.ProducerMessage{Value: value}
    if key != "" {
        message.Key = key
    }
    if headers != nil {
        message.Headers = headers
    }

    p.buffer = append(p.buffer, message)

    if len(p.buffer) >= p.batchSize {
        return p.flushLocked()
    }

    return nil
}

func (p *BatchProducer) Flush() error {
    p.mu.Lock()
    defer p.mu.Unlock()
    return p.flushLocked()
}

func (p *BatchProducer) flushLocked() error {
    if len(p.buffer) == 0 {
        return nil
    }

    ctx := context.Background()
    resp, err := p.client.Produce(ctx, &pb.ProduceRequest{
        Topic:    p.topic,
        Messages: p.buffer,
    })
    if err != nil {
        return err
    }

    fmt.Printf("Flushed %d messages\n", resp.Success)
    p.buffer = p.buffer[:0] // Clear buffer

    return nil
}

// Usage
producer := NewBatchProducer(client.client, "orders", 50)
for i := 0; i < 150; i++ {
    producer.Send(fmt.Sprintf(`{"orderId":"%d","amount":99.99}`, i), "", nil)
}
producer.Flush()
```

### Configuration from Environment

```go
import "os"

func createClientFromEnv() (*KafkaClient, error) {
    host := os.Getenv("KAFKA_SIDECAR_HOST")
    if host == "" {
        host = "127.0.0.1"
    }

    port := 7000
    if portStr := os.Getenv("KAFKA_SIDECAR_PORT"); portStr != "" {
        if p, err := strconv.Atoi(portStr); err == nil {
            port = p
        }
    }

    return NewKafkaClient(host, port)
}
```

## Testing

### Unit Tests

```go
package main

import (
    "context"
    "testing"

    "google.golang.org/grpc"
    "google.golang.org/grpc/test/bufconn"

    pb "kafka-sidecar-client/kafka/sidecar"
)

func TestProduce(t *testing.T) {
    // Setup mock server
    lis := bufconn.Listen(1024 * 1024)
    s := grpc.NewServer()
    pb.RegisterKafkaSidecarServer(s, &mockServer{})
    go s.Serve(lis)
    defer s.Stop()

    // Create client
    conn, _ := grpc.DialContext(context.Background(), "bufnet",
        grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
            return lis.Dial()
        }),
        grpc.WithTransportCredentials(insecure.NewCredentials()))
    defer conn.Close()

    client := pb.NewKafkaSidecarClient(conn)

    // Test
    resp, err := client.Produce(context.Background(), &pb.ProduceRequest{
        Topic: "test",
        Messages: []*pb.ProducerMessage{
            {Value: "test"},
        },
    })

    if err != nil {
        t.Fatalf("Produce failed: %v", err)
    }
    if resp.Success != 1 {
        t.Errorf("Expected 1 success, got %d", resp.Success)
    }
}
```

## Project Structure

```
examples/clients/go/
├── go.mod
├── go.sum
├── main.go
├── kafka/
│   └── sidecar/
│       ├── kafka_sidecar.pb.go
│       └── kafka_sidecar_grpc.pb.go
└── README.md
```

## Dependencies

**go.mod:**
```go
module kafka-sidecar-client

go 1.21

require (
    google.golang.org/grpc v1.60.0
    google.golang.org/protobuf v1.32.0
)
```

## Troubleshooting

### Connection Refused

```go
// Test connectivity
func testConnection(host string, port int) error {
    addr := fmt.Sprintf("%s:%d", host, port)
    conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
    if err != nil {
        return fmt.Errorf("cannot connect to %s: %w", addr, err)
    }
    conn.Close()
    return nil
}

if err := testConnection("127.0.0.1", 7000); err != nil {
    log.Fatalf("Sidecar not reachable: %v", err)
}
```

### Debug Logging

```go
import (
    "google.golang.org/grpc/grpclog"
)

func init() {
    // Enable gRPC debug logging
    grpclog.SetLoggerV2(grpclog.NewLoggerV2(os.Stdout, os.Stderr, os.Stderr))
}
```

## Next Steps

- See [deployment example](../../../deployment/kubernetes/sidecar-only/deployment.yaml)
- Read [gRPC service definition](../../../modules/kafka-protocol/src/main/proto/kafka_sidecar.proto)
- Check [troubleshooting guide](../../../README.md#troubleshooting)
