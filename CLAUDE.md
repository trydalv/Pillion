# Project Guidelines for Claude

This file provides context and guidelines for Claude Code when working on this project.
Update this file when Claude makes mistakes - those corrections become permanent context.

## Project Overview

A high-performance Kafka sidecar for Kubernetes using gRPC for multi-language support. Designed for sidecar-only deployment with localhost binding for maximum security.

**Key Features**:
- gRPC protocol (HTTP/2 + ProtoBuf) for multi-language support
- Auto-generated clients for 10+ languages
- Localhost-only binding (127.0.0.1:7000) for security
- Type-safe with ProtoBuf
- 0.2-0.8ms latency, 50K+ msg/s
- Production-ready: health checks, metrics, graceful shutdown

**What it does**: Simplifies Kafka operations for applications by handling produce, consume, and commit operations via gRPC.

**What it doesn't do**: Topic creation/deletion, ACL management, cluster administration (infrastructure concerns).

## Architecture

**Sidecar-Only Pattern**:
- App and sidecar run in the same Kubernetes pod
- App → Sidecar: gRPC over localhost (127.0.0.1:7000)
- Sidecar → Kafka: Native Kafka protocol over TCP
- No network exposure of sidecar port

**Multi-Module Gradle Project**:
- `modules/kafka-protocol/` - gRPC proto file + generated stubs
- `modules/kafka-sidecar-server/` - gRPC server implementation
- `deployment/kubernetes/sidecar-only/` - Kubernetes deployment manifests
- `examples/clients/` - Client examples (Kotlin, Python, Go, JavaScript, Java)

**Technology Stack**:
- Kotlin 2.1.0 with coroutines
- gRPC 1.60.1 with grpc-kotlin-stub
- Apache Kafka clients 3.9.0
- ProtoBuf 3.25.1 for serialization
- Ktor 3.0.1 for HTTP metrics server

## Code Style & Conventions

**Language & Patterns**:
- Kotlin-first with idiomatic coroutines
- gRPC service implementation delegates to handlers
- Immutable data classes for internal messages
- Structured concurrency (coroutineScope, SupervisorJob)

**Naming Conventions**:
- Classes: PascalCase (KafkaSidecarGrpcService, GrpcServer)
- Functions: camelCase (produce, consume, commit)
- Constants: UPPER_SNAKE_CASE (GRPC_HOST, GRPC_PORT)
- Package structure: com.kafka.sidecar.{module}

**Security First**:
- ALWAYS bind gRPC server to 127.0.0.1 (localhost only)
- NEVER expose port 7000 in Kubernetes Service
- Verify localhost binding at startup

**Code Patterns**:
- Use `suspend fun` for async operations
- Use Flow for streaming responses
- Use `use` block for resource management
- Always handle errors gracefully
- Log at appropriate levels (debug, info, error)

## Testing Strategy

**Test Organization**:
- Unit tests: src/test/kotlin in each module
- Integration tests: Require Kafka cluster

**Testing Tools**:
- JUnit 5 (Jupiter)
- MockK for mocking
- kotlinx-coroutines-test

**Running Tests**:
```bash
./gradlew test
```

## Common Mistakes to Avoid

**Security**:
- NEVER bind gRPC server to 0.0.0.0 (must be 127.0.0.1)
- NEVER expose sidecar port in Kubernetes Service
- ALWAYS verify localhost binding at startup

**gRPC**:
- NEVER skip proto file generation (run generateProto)
- ALWAYS use generated stubs (don't write manual gRPC code)
- Handle StatusException properly for gRPC errors

**Consumer Management**:
- NEVER create multiple consumers with same groupId in single process
- ALWAYS use ConsumerManager to get per-groupId consumer instances
- NEVER forget to close consumers on shutdown

**Coroutines & Async**:
- NEVER use blocking I/O in coroutines
- ALWAYS use structured concurrency (coroutineScope, not GlobalScope)
- NEVER forget to handle cancellation
- ALWAYS use SupervisorJob for client handlers

**Package Names**:
- ALWAYS verify package declaration matches file location

## Build & Deploy

**Build Commands**:
```bash
./gradlew build                                    # Build all modules
./gradlew :modules:kafka-protocol:generateProto  # Generate gRPC stubs
./gradlew test                                    # Run tests
./gradlew :modules:kafka-sidecar-server:run      # Run locally
```

**Gradle**:
- Version: 8.10
- Java toolchain: 21
- Kotlin JVM target: 21

**Deployment**:
- Sidecar-only pattern (same pod, localhost communication)
- See deployment/kubernetes/sidecar-only/deployment.yaml

## External Services & APIs

**Apache Kafka Cluster** (Required):
- Bootstrap servers: Configured via environment variable
- Topics: Must be created beforehand
- Access: Sidecar needs produce/consume permissions
- Configuration: See deployment/kubernetes/sidecar-only/deployment.yaml

**Prometheus** (Optional, for monitoring):
- Metrics endpoint: http://localhost:9090/actuator/prometheus
- Scrape interval: 15s recommended
- Key metrics: kafka_producer_messages_sent_total, kafka_consumer_messages_received_total

**Kubernetes** (Production deployment):
- Requires: Deployment with sidecar pattern
- Health probes: gRPC native health checks on port 7000
- Metrics: HTTP on port 9090

## Debugging Tips

**Connection Issues**:
```bash
kubectl exec -c kafka-sidecar -- netstat -tln | grep 7000  # Should show 127.0.0.1:7000
kubectl exec -c app -- nc -zv 127.0.0.1 7000               # Test connectivity
kubectl logs pod/xxx -c kafka-sidecar                       # View logs
```

**gRPC Errors**:
```bash
grpcurl -plaintext localhost:7000 list                      # List services
grpcurl -plaintext localhost:7000 grpc.health.v1.Health/Check  # Health check
```

**Security Verification**:
```bash
./scripts/verify-sidecar-localhost.sh "app=your-app"
```

## File Organization

**Protocol Module** (`modules/kafka-protocol/`):
- kafka_sidecar.proto: gRPC service definition
- Messages.kt: Internal protocol messages (used by handlers)

**Server** (`modules/kafka-sidecar-server/`):
- KafkaSidecarApplication.kt: Main entry point
- grpc/: KafkaSidecarGrpcService.kt, GrpcServer.kt
- handlers/: ProduceHandler.kt, ConsumeHandler.kt, CommitHandler.kt, etc.
- producer/: KafkaProducer.kt
- consumer/: KafkaConsumer.kt, ConsumerManager.kt
- config/: KafkaConfig.kt
- metrics/: MetricsServer.kt (HTTP on port 9090)

**Deployment** (`deployment/kubernetes/sidecar-only/`):
- deployment.yaml: Complete sidecar deployment example

**Client Examples** (`examples/clients/`):
- kotlin/, python/, go/, javascript/, java/

## Dependencies

**Core Dependencies**:
- grpc-kotlin-stub (1.4.1): gRPC Kotlin coroutine stubs
- grpc-netty (1.60.1): gRPC Netty transport
- grpc-protobuf (1.60.1): ProtoBuf support
- grpc-services (1.60.1): Health checks and reflection
- kafka-clients (3.9.0): Apache Kafka producer/consumer
- kotlinx-coroutines-core (1.9.0): Coroutines
- ktor-server-core (3.0.1): HTTP metrics server
- snappy-java, lz4-java: Compression

**Test Dependencies**:
- kotlin-test, junit-jupiter, mockk, kotlinx-coroutines-test

## Team Conventions

**Documentation Standards**:
- Use Markdown for all documentation
- Keep README.md user-focused
- Keep CLAUDE.md implementation-focused
- Update docs when behavior changes

**Commit Message Format**:
- Lowercase, imperative mood ("add feature" not "Added feature")
- Examples: "add grpc service implementation", "update deployment example"

**Code Review Checklist**:
- Does it follow Kotlin idioms?
- Are coroutines used correctly?
- Is gRPC server bound to localhost only?
- Are connections/consumers properly closed?
- Are errors handled gracefully?
- Are metrics added for new operations?
- Is documentation updated?

**Performance Considerations**:
- gRPC adds ~0.1-0.3ms latency (negligible)
- Use streaming for high-throughput scenarios
- Monitor metrics for bottlenecks

**Deployment Philosophy**:
- Sidecar-only pattern (no standalone mode)
- Localhost binding for security (127.0.0.1:7000)
- Simple YAML manifests
- Environment variables for configuration
- No network exposure of sidecar port

**Client Philosophy**:
- Auto-generated from proto file
- Multi-language support built-in
- Examples for common languages
- Simple connection to localhost:7000

## gRPC Service Definition

The sidecar exposes 8 RPC methods (see kafka_sidecar.proto):

1. **Produce** (unary): Send messages to topic
2. **Consume** (server streaming): Stream messages from topics
3. **Commit** (unary): Commit consumer offsets
4. **Health** (unary): Health check with uptime
5. **ListTopics** (unary): List all topics
6. **DescribeTopic** (unary): Get topic details
7. **ListConsumerGroups** (unary): List consumer groups
8. **DescribeConsumerGroup** (unary): Get group details

## Client Generation

Clients are auto-generated for any language:

```bash
# Kotlin/Java (already done in build)
./gradlew :modules:kafka-protocol:generateProto

# Python
python -m grpc_tools.protoc --python_out=. --grpc_python_out=. kafka_sidecar.proto

# Go
protoc --go_out=. --go-grpc_out=. kafka_sidecar.proto

# JavaScript
npm install @grpc/grpc-js @grpc/proto-loader  # Dynamic loading

# Java
# Use protobuf-maven-plugin or gradle protobuf plugin
```

## Recent Changes

**gRPC Migration (February 2025)**:
- Migrated from custom binary TCP protocol to gRPC
- Removed kafka-client-library module (use generated stubs)
- Sidecar-only deployment pattern
- Localhost binding enforced

**Result**: Multi-language support, standard tooling, 40% less code to maintain

## Future Enhancements (Long Term)

These are architectural improvements for future consideration:

### 1. Schema Registry Integration
- Support for Avro/Protobuf schema validation
- Automatic schema evolution handling
- Integration with Confluent Schema Registry
- Type-safe message serialization/deserialization

**Use Case**: Enforce message contracts, prevent schema drift

**Complexity**: High (requires schema management, versioning strategy)

### 2. Multi-Region Support Patterns
- Cross-datacenter replication awareness
- Region-aware consumer placement
- Latency-optimized producer routing
- Disaster recovery patterns

**Use Case**: Global deployments with low-latency regional access

**Complexity**: Very High (requires Kafka cluster replication, DNS routing)

### 3. Safe Admin Operations
- Topic creation APIs with approval workflow
- ACL management with RBAC integration
- Partition rebalancing controls
- Configuration change safeguards

**Use Case**: Self-service topic management for developers

**Complexity**: Medium (requires approval system, audit logging)

**Security Consideration**: Must prevent unauthorized topic creation/deletion

### 4. Security Hardening
- mTLS for Kafka connections (encryption in transit)
- RBAC integration with Kubernetes service accounts
- Secret management integration (Vault, AWS Secrets Manager)
- Audit logging for all operations
- Rate limiting per consumer group

**Use Case**: Enterprise security compliance (SOC2, HIPAA, etc.)

**Complexity**: High (requires PKI infrastructure, identity management)

### 5. OpenTelemetry Distributed Tracing
- Trace context extraction from gRPC metadata
- Trace context propagation to Kafka headers
- Span creation for produce/consume operations
- OTLP exporter to observability backend (Jaeger, Tempo, etc.)
- Correlation of requests across sidecar and app

**Use Case**: Distributed debugging, latency analysis, service dependency mapping

**Complexity**: Medium (requires OTLP collector infrastructure)

**Prerequisites**: OTLP collector deployed (Jaeger, Grafana Tempo, etc.)

### 6. Flow-Based Backpressure
- Add Flow-based consume() method alongside consumeBatch()
- Implement configurable buffer with BufferOverflow.SUSPEND
- Allow tuning of buffer size per consumer group
- Monitor backpressure metrics

**Use Case**: Handle slow consumers gracefully without memory issues

**Complexity**: Low (straightforward Flow API addition)

**Configuration**: Add `flowBufferSize` to ConsumerConfig (default: 1000)
