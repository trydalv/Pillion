# Project Guidelines for Claude

This file provides context and guidelines for Claude Code when working on this project.
Update this file when Claude makes mistakes - those corrections become permanent context.

## Project Overview

A high-performance Kafka sidecar for Kubernetes using a custom binary TCP protocol with ProtoBuf serialization. Designed for Kotlin/Java/Spring Boot applications running in Kubernetes with the sidecar pattern.

**Key Features**:
- Custom binary protocol over TCP (port 7000) for high performance
- ProtoBuf serialization (30-50% smaller than JSON, 2-5x faster)
- Type-safe Kotlin client library with coroutines
- 500us-1ms latency, 50K+ msg/s with pipelining, 100K+ with batching
- HTTP metrics server on port 9090 (Prometheus)
- Production-ready: graceful shutdown, connection pooling, per-groupId consumer management

**What it does**: Simplifies Kafka operations for applications by handling produce, consume, and commit operations via a simple TCP API.

**What it doesn't do**: Topic creation/deletion, ACL management, cluster administration (infrastructure concerns handled by CI/CD).

## Architecture

**Multi-Module Gradle Project**:
- `kafka-protocol/` - Shared ProtoBuf protocol definitions (MessageType, Messages, Framing, Serialization)
- `kafka-client-library/` - Type-safe Kotlin/Java client library (KafkaSidecarClient, ConnectionPool, TcpConnection)
- `kafka-sidecar-server/` - TCP server implementation (TcpServer, ClientHandler, RequestRouter, handlers)
- `kafka-sidecar-spring-boot-starter/` - Spring Boot auto-configuration starter
- `examples/kotlin-standalone/` - Standalone Kotlin example
- `examples/spring-boot-example/` - Full Spring Boot REST API example
- `deployment/` - Docker, Kubernetes manifests, deployment scripts
- `docs/` - Comprehensive documentation (CLAUDE.md has full implementation details)

**Key Architectural Patterns**:
- **Sidecar Pattern**: Runs alongside application in same Kubernetes pod
- **Request Pipelining**: Multiple concurrent requests per TCP connection for high throughput
- **Connection Pooling**: Semaphore-based pool with no busy-wait
- **Per-GroupId Consumers**: One Kafka consumer per unique consumer group ID to prevent conflicts
- **Async I/O**: Ktor ByteReadChannel/ByteWriteChannel throughout, zero blocking operations
- **Protocol Versioning**: Version field in messages for backward-compatible evolution

**Technology Stack**:
- Kotlin 2.1.0 with coroutines
- Ktor 3.0.1 for TCP server
- Apache Kafka clients 3.9.0
- ProtoBuf for serialization
- Micrometer 1.12.0 for metrics
- Spring Boot 3.4.1 (examples only)

## Code Style & Conventions

**Language & Patterns**:
- Kotlin-first with idiomatic coroutines (suspend functions, Flow)
- Immutable data classes for protocol messages (@Serializable)
- Extension functions for clean APIs
- Explicit nullability (String? vs String)
- Structured concurrency (coroutineScope, SupervisorJob)

**Naming Conventions**:
- Classes: PascalCase (KafkaSidecarClient, TcpServer)
- Functions: camelCase (produce, consumeFlow)
- Constants: UPPER_SNAKE_CASE (MAX_FRAME_SIZE)
- Package structure: com.kafka.sidecar.{module}

**No Emojis Policy**: CRITICAL - This repository does NOT use emojis in any documentation, code comments, commit messages, or logs. This ensures professional tone, accessibility, and tool compatibility.

**Code Patterns**:
- Use `suspend fun` for async operations, not blocking APIs
- Use Flow for streaming, not callbacks
- Use `use` block for resource management (AutoCloseable)
- Always handle errors gracefully with try/catch in network code
- Log at appropriate levels (debug for details, info for important events, error for failures)

**Kotlin-Specific**:
- Prefer `val` over `var`
- Use scope functions judiciously (let, apply, also, run, with)
- Prefer sealed classes for state/result types
- Use inline classes for type-safe wrappers (value classes)

## Testing Strategy

**Test Organization**:
- Unit tests: src/test/kotlin in each module
- Integration tests: Kubernetes Jobs (test-job.yaml, test-job-2.yaml)
- E2E tests: scripts/test-e2e.sh

**Testing Tools**:
- JUnit 5 (Jupiter) for test framework
- MockK for mocking (Kotlin-friendly)
- kotlinx-coroutines-test for testing suspending functions
- Kubernetes Jobs for in-cluster testing

**Running Tests**:
- Unit tests: `./gradlew test`
- All tests: `make test`
- E2E test (single client): `./scripts/test-e2e.sh`
- E2E test (multi-client): `DEPLOY_BOTH=true ./scripts/test-e2e.sh`

**Multi-Client Testing**:
- Use different topics (orders-1, orders-2) to prevent consumer group conflicts
- Use different consumer groups per test client
- Test concurrent connections to validate thread safety and isolation
- See docs/ARCHITECTURE.md section "Multi-Client Architecture & Testing" for details

## Common Mistakes to Avoid

**Protocol & Serialization**:
- NEVER mix ProtoBuf versions between client and server (version mismatch causes deserialization errors)
- NEVER skip framing (length prefix) when reading/writing TCP messages
- NEVER exceed MAX_FRAME_SIZE (10MB) to prevent memory exhaustion

**Consumer Management**:
- NEVER create multiple consumers with same groupId in single process (Kafka throws errors)
- ALWAYS use ConsumerManager to get per-groupId consumer instances
- NEVER forget to close consumers on shutdown (resource leak)

**Coroutines & Async**:
- NEVER use blocking I/O in coroutines (use readFully/writeFully from Ktor)
- ALWAYS use structured concurrency (coroutineScope, not GlobalScope)
- NEVER forget to handle cancellation (check isActive in loops)
- ALWAYS use SupervisorJob for client handlers to prevent one failure affecting others

**Connection Management**:
- NEVER busy-wait for connections (use Semaphore for pool)
- ALWAYS release connections back to pool (use try/finally or use block)
- NEVER create connections without timeout (use withTimeout)

**Package Names**:
- Previous mistake: KafkaConsumer.kt and KafkaConfig.kt had wrong package declarations
- ALWAYS verify package declaration matches file location

**Library Updates**:
- Micrometer 1.13+ has Kotlin 2.x compatibility issues with prometheus registry (stay on 1.12.x)
- Ktor 3.x has breaking API changes (EmbeddedServer type, IOException import from io.ktor.utils.io.errors)

## Build & Deploy

**Build Commands**:
- Build all: `./gradlew build` or `make build`
- Test all: `./gradlew test` or `make test`
- Clean: `./gradlew clean` or `make clean`
- Build module: `./gradlew :kafka-sidecar-server:build`
- Run standalone example: `./gradlew :examples:kotlin-standalone:run` or `make run-standalone`
- Run Spring Boot example: `./gradlew :examples:spring-boot-example:bootRun` or `make run-example`

**Docker Commands**:
- Build image: `make docker-build` (builds with docker-compose)
- Start sidecar locally: `make sidecar-up` (requires .env with KAFKA_BOOTSTRAP_SERVERS)
- Stop sidecar: `make sidecar-down`
- View logs: `make sidecar-logs`
- Check health: `make health`
- View metrics: `make metrics`

**Kubernetes Commands**:
- Deploy sidecar: `./scripts/deploy-sidecar.sh` or `make k8s-deploy`
- Deploy test client: `./scripts/deploy-test-client.sh`
- Deploy both test clients: `DEPLOY_BOTH=true ./scripts/deploy-test-client.sh`
- View logs: `make k8s-logs`
- Clean up: `make k8s-clean`

**Environment Variables** (for local development):
- KAFKA_BOOTSTRAP_SERVERS: Kafka broker addresses (required)
- TCP_PORT: Sidecar TCP port (default: 7000)
- METRICS_PORT: HTTP metrics port (default: 9090)

**Gradle**:
- Version: 8.10
- Java toolchain: 21
- Kotlin JVM target: 21

## External Services & APIs

**Apache Kafka Cluster** (Required):
- Bootstrap servers: Configured via KAFKA_BOOTSTRAP_SERVERS env var
- Topics: Must be created beforehand (infrastructure concern, not sidecar responsibility)
- Access: Sidecar needs produce/consume permissions (not admin)
- Configuration: See kafka-sidecar-server/src/main/resources/application.yml
- Testing: Use docker-compose.yml for local Kafka instance

**Prometheus** (Optional, for monitoring):
- Metrics endpoint: http://localhost:9090/actuator/prometheus
- Scrape interval: 15s recommended
- Key metrics: kafka_producer_messages_sent_total, kafka_consumer_messages_received_total, tcp_*

**Kubernetes** (Production deployment):
- Requires: ConfigMap for Kafka config, Deployment for sidecar+app, Service for cross-pod access
- Health probes: /health, /ready, /alive on port 9090
- Resource requests/limits: See deployment/kubernetes/base/deployment.yaml

## Debugging Tips

**Connection Issues**:
- Check sidecar is listening: `kubectl exec -c kafka-sidecar -- netstat -tln | grep 7000`
- Test connectivity: `kubectl exec -c app -- telnet localhost 7000`
- View sidecar logs: `kubectl logs pod/xxx -c kafka-sidecar`

**Protocol Errors**:
- "Invalid frame length": Version mismatch between client and server libraries
- Deserialization errors: ProtoBuf schema mismatch (ensure matching versions)
- Connection reset: Check if sidecar crashed (view logs)

**Performance Issues**:
- High latency: Check connection pool size, JVM GC pauses, Kafka broker latency
- Low throughput: Enable request pipelining, increase connection pool, use client-side batching
- Memory leaks: Check for unreleased connections, unclosed consumers

**Metrics & Monitoring**:
- Port-forward metrics: `kubectl port-forward pod/xxx 9090:9090`
- Curl metrics: `curl http://localhost:9090/actuator/prometheus`
- Check health: `curl http://localhost:9090/health`

**Common Log Patterns**:
- "Consumer group ... rebalancing": Normal when consumers start/stop
- "Connection refused": Sidecar not started or wrong port
- "Frame too large": Message exceeds MAX_FRAME_SIZE (10MB)

## File Organization

**Protocol Module** (`kafka-protocol/`):
- MessageType.kt: Enum for request/response types (0x01-0xFF)
- Messages.kt: All @Serializable data classes (ProduceRequest, ConsumeResponse, etc.)
- Framing.kt: Length-prefixed TCP framing logic
- Serialization.kt: ProtoBuf serialization wrappers

**Client Library** (`kafka-client-library/`):
- KafkaSidecarClient.kt: Main public API for applications
- TcpConnection.kt: Low-level TCP socket management
- ConnectionPool.kt: Semaphore-based connection pooling
- BatchingProducer.kt: Client-side batching for high throughput

**Server** (`kafka-sidecar-server/`):
- KafkaSidecarApplication.kt: Main entry point, wires everything together
- tcp/: TcpServer.kt, ClientHandler.kt, RequestRouter.kt
- handlers/: ProduceHandler.kt, ConsumeHandler.kt, CommitHandler.kt
- producer/: KafkaProducer.kt (reused from REST version)
- consumer/: KafkaConsumer.kt, ConsumerManager.kt
- config/: KafkaConfig.kt (type-safe configuration)
- metrics/: MetricsServer.kt (HTTP server on port 9090)

**Deployment** (`deployment/`):
- docker/Dockerfile: Multi-stage build for sidecar server
- kubernetes/base/: Production manifests (ConfigMap, Deployment, Service)
- kubernetes/test/: Test manifests (test-job.yaml, test-job-2.yaml)
- scripts/: deploy-sidecar.sh, deploy-test-client.sh, test-e2e.sh

**Documentation** (`docs/`):
- CLAUDE.md: Full implementation guide (1300+ lines, read this for deep details)
- QUICKSTART.md: 5-minute tutorial
- TOPICS.md: Topic management workflow
- TROUBLESHOOTING.md: Common errors and fixes
- MONITORING.md: Production monitoring guide

## Dependencies

**Core Dependencies** (and why):
- kotlin-stdlib (2.1.0): Kotlin language features
- kotlinx-coroutines-core (1.9.0): Async/await, Flow, structured concurrency
- kotlinx-serialization-protobuf (1.7.3): ProtoBuf serialization (fast, compact)
- ktor-network (3.0.1): High-performance TCP server and client (async I/O)
- kafka-clients (3.9.0): Apache Kafka producer/consumer APIs
- micrometer-core (1.12.0): Metrics abstraction (Prometheus compatible)
- kotlin-logging-jvm (7.0.0): Structured logging with Kotlin-friendly API

**Supporting Libraries**:
- snappy-java (1.1.10.7): Snappy compression for Kafka messages
- lz4-java (1.8.0): LZ4 compression for Kafka messages
- hoplite-core (2.8.2): Type-safe configuration loading (YAML)
- logback-classic (1.5.12): SLF4J logging implementation
- opentelemetry-api (1.44.1): Distributed tracing support

**Test Dependencies**:
- kotlin-test (2.1.0): Kotlin test assertions
- junit-jupiter (5.11.4): JUnit 5 test framework
- mockk (1.13.14): Mocking library for Kotlin
- kotlinx-coroutines-test (1.9.0): Test utilities for coroutines

**Version Constraints**:
- Micrometer: Stay on 1.12.x (1.13+ has Kotlin 2.x compatibility issues)
- Java: 21 (required for JVM target)

## Team Conventions

**Documentation Standards**:
- No emojis anywhere (code, docs, commits, logs)
- Use Markdown for all documentation
- Keep README.md user-focused, CLAUDE.md implementation-focused
- Update docs when behavior changes

**Commit Message Format**:
- Lowercase, imperative mood ("add feature" not "Added feature")
- No emojis
- Examples: "cleanup and dual tests", "e2e k8 added", "added testclient and kubernetes deployment"

**Code Review Checklist**:
- Does it follow Kotlin idioms?
- Are coroutines used correctly (no blocking I/O)?
- Are connections/consumers properly closed?
- Are errors handled gracefully?
- Are metrics added for new operations?
- Is documentation updated?

**Performance Considerations**:
- Prefer ProtoBuf over JSON for all network messages
- Use connection pooling for client
- Enable request pipelining for high throughput scenarios
- Use client-side batching for high-volume producers
- Monitor metrics for bottlenecks

**Deployment Philosophy**:
- Sidecar deploys infrastructure (kafka-sidecar-test deployment/service)
- Applications deploy separately (test-job.yaml, test-job-2.yaml)
- Use environment variables for configuration (12-factor app)
- Always use ConfigMaps for Kafka configuration (never hardcode)

**Testing Philosophy**:
- Unit tests for business logic
- Integration tests in Kubernetes (production-like environment)
- Multi-client tests to validate concurrency and isolation
- Use different topics and consumer groups to prevent conflicts in tests
