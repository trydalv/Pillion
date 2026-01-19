# Project File Inventory

This document provides a comprehensive inventory of all files and directories in the kafka-sidecar-kotlin-native-tcp project, describing their purpose and origin.

**Legend**:
- 🟢 **CUSTOM** - Created specifically for this project
- 🔵 **IMPORTED** - Standard tooling/framework files (Gradle, Docker, etc.)
- 📁 **DIRECTORY** - Folder/directory

---

## Root Directory

### Configuration Files

| File | Type | Description |
|------|------|-------------|
| **build.gradle.kts** | 🔵 IMPORTED | Root Gradle build configuration. Defines Kotlin version (2.1.0), JVM target (21), and applies common settings to all subprojects. Updated January 2025. |
| **settings.gradle.kts** | 🔵 IMPORTED | Gradle settings file. Defines project name and includes all modules (kafka-protocol, kafka-client-library, kafka-sidecar-server, examples). |
| **gradlew** | 🔵 IMPORTED | Gradle wrapper script for Unix/Linux/macOS. Ensures consistent Gradle version across environments. |
| **gradlew.bat** | 🔵 IMPORTED | Gradle wrapper script for Windows. |
| **Makefile** | 🔵 IMPORTED | Build automation shortcuts. Provides convenient targets for common tasks (build, run, docker). |
| **README.md** | 🟢 CUSTOM | Main project documentation. Overview, quick start, features, and usage examples. |

### Documentation Directory (docs/)

| File | Type | Description |
|------|------|-------------|
| **docs/CLAUDE.md** | 🟢 CUSTOM | Comprehensive implementation guide. Protocol specification, architecture, deployment, performance characteristics, and design rationale. **This is the authoritative technical specification.** |
| **docs/DEPLOYMENT.md** | 🟢 CUSTOM | Kubernetes deployment guide. Covers architecture, setup steps, configuration, testing procedures, monitoring, troubleshooting, and production considerations. |
| **docs/FILES.md** | 🟢 CUSTOM | This file. Complete project file inventory and descriptions. |
| **docs/README.md** | 🟢 CUSTOM | Examples and usage documentation (copy of root README.md). |

### Deployment Directory (deployment/)

| Path | Type | Description |
|------|------|-------------|
| **deployment/docker/** | 📁 | Docker image build files. |
| **deployment/docker/Dockerfile** | 🔵 IMPORTED | Multi-stage Docker build configuration. Builds server JAR using Gradle 8.10/JDK 21 and creates minimal runtime image with JRE 21 Alpine. Includes health checks and JVM tuning. |
| **deployment/kubernetes/base/** | 📁 | Production Kubernetes manifests. |
| **deployment/kubernetes/base/configmap.yaml** | 🟢 CUSTOM | Kafka configuration for production deployment. Includes producer/consumer settings, bootstrap servers, and rack awareness. |
| **deployment/kubernetes/base/deployment.yaml** | 🟢 CUSTOM | Production sidecar deployment manifest. Defines container specs, resource limits, health probes, and volume mounts. |
| **deployment/kubernetes/base/service.yaml** | 🟢 CUSTOM | Kubernetes service for sidecar. Exposes ports 7000 (TCP protocol) and 9092 (metrics). |
| **deployment/kubernetes/test/** | 📁 | Test deployment manifests. |
| **deployment/kubernetes/test/test-deployment.yaml** | 🟢 CUSTOM | All-in-one test deployment. Includes ConfigMap, Deployment with sidecar + test-client containers, and Service. Used for integration testing. |
| **deployment/scripts/** | 📁 | Deployment automation scripts. |
| **deployment/scripts/build-and-deploy.sh** | 🟢 CUSTOM | Automated build and deploy script. Builds Docker image, loads into local K8s cluster (minikube/kind/rancher), creates namespace, deploys manifests, and waits for readiness. |
| **deployment/scripts/test.sh** | 🟢 CUSTOM | Test script for running integration tests. |

### Gradle Wrapper Directory

| Path | Type | Description |
|------|------|-------------|
| **gradle/** | 📁 | Contains Gradle wrapper files for consistent build environment. |
| **gradle/wrapper/** | 📁 | Gradle wrapper distribution files. |
| **gradle/wrapper/gradle-wrapper.jar** | 🔵 IMPORTED | Gradle wrapper executable JAR. Downloads and runs specified Gradle version. |
| **gradle/wrapper/gradle-wrapper.properties** | 🔵 IMPORTED | Gradle wrapper configuration. Specifies Gradle version (8.10) and distribution URL. |

### IDE Configuration

| Path | Type | Description |
|------|------|-------------|
| **.claude/** | 📁 | Claude AI IDE configuration directory. |
| **.claude/settings.local.json** | 🔵 IMPORTED | Local Claude AI settings (IDE integration). |
| **.idea/** | 📁 | IntelliJ IDEA configuration directory (in .gitignore). |

---

## Module 1: kafka-protocol

**Purpose**: Shared protocol definitions for TCP communication between client and server using ProtoBuf serialization.

**Location**: `kafka-protocol/`

### Build Configuration

| File | Type | Description |
|------|------|-------------|
| **build.gradle.kts** | 🔵 IMPORTED | Module build configuration. Dependencies: kotlinx-serialization-protobuf (1.7.3), compression libraries (snappy-java 1.1.10.7, lz4-java 1.8.0). Updated January 2025. |

### Source Files

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **src/main/kotlin/com/kafka/sidecar/protocol/** | 📁 | - | Protocol package root. |
| **MessageType.kt** | 🟢 CUSTOM | 50 | Enum defining all message type bytes for the TCP protocol. Includes core operations (PRODUCE, CONSUME, COMMIT), read-only admin operations (LIST_TOPICS, DESCRIBE_TOPIC), and error responses. Request types use 0x0X, responses use 0x1X, admin uses 0x2X/0x3X patterns. |
| **Messages.kt** | 🟢 CUSTOM | 314 | All @Serializable data classes for protocol messages. Includes request/response pairs for produce, consume, commit, health, and read-only admin operations. Contains validation logic (batch size limits, message size limits, timeout constraints). |
| **Framing.kt** | 🟢 CUSTOM | 79 | Length-prefixed TCP framing utilities. Implements 4-byte big-endian length prefix protocol. Max frame size: 10MB to prevent memory exhaustion attacks. |
| **Serialization.kt** | 🟢 CUSTOM | 72 | ProtoBuf serialization wrapper. Uses kotlinx.serialization with ProtoBuf format. Includes compression support (Snappy, LZ4, Gzip). |

**Key Design Decisions**:
- ProtoBuf over JSON for 30-50% size reduction and 2-5x faster serialization
- Length-prefixed framing prevents TCP message boundary issues
- Strong typing with @Serializable ensures compile-time safety
- Topic creation/deletion intentionally excluded (0x20, 0x23, 0x30, 0x33 reserved but not implemented)

---

## Module 2: kafka-client-library

**Purpose**: Type-safe Kotlin/Java client library for applications to communicate with the sidecar.

**Location**: `kafka-client-library/`

### Build Configuration

| File | Type | Description |
|------|------|-------------|
| **build.gradle.kts** | 🔵 IMPORTED | Module build configuration. Dependencies: kafka-protocol (project), Ktor network client (3.0.1), coroutines (1.9.0), micrometer metrics (1.12.0). Updated January 2025. |

### Source Files

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **src/main/kotlin/com/kafka/sidecar/client/** | 📁 | - | Client library package root. |
| **KafkaSidecarClient.kt** | 🟢 CUSTOM | 292 | Main client API. Provides suspend functions for produce, consume, commit, and read-only admin operations (listTopics, describeTopic, listConsumerGroups, describeConsumerGroup). Includes Flow-based streaming consume API. Uses connection pool for efficient resource management. |
| **TcpConnection.kt** | 🟢 CUSTOM | ~150 | TCP socket connection management. Wraps Ktor network socket with async I/O (ByteReadChannel/ByteWriteChannel). Handles message framing, serialization/deserialization, and request/response correlation by requestId. |
| **ConnectionPool.kt** | 🟢 CUSTOM | 139 | Connection pooling with semaphore-based waiting. Reuses TCP connections to avoid overhead. Uses Semaphore for proper async waiting (no busy-wait). Includes health checks to discard stale connections. Default: 10 connections max. |
| **BatchingProducer.kt** | 🟢 CUSTOM | 193 | Optional client-side batching producer. Aggregates messages by topic with time/size-based flush windows. Achieves 100K+ msg/s by reducing round-trips. Configurable maxBatchSize (default: 100) and maxBatchTime (default: 100ms). |

**Key Design Decisions**:
- Connection pooling essential for performance (prevents exhaustion at scale)
- Semaphore-based waiting eliminates CPU waste from busy-wait loops
- BatchingProducer is optional (users can use direct produce() for simplicity)
- Flow-based consume API integrates naturally with Kotlin coroutines
- Topic mutation methods (createTopic, deleteTopic) intentionally excluded

---

## Module 3: kafka-sidecar-server

**Purpose**: TCP server that accepts client connections and executes Kafka operations.

**Location**: `kafka-sidecar-server/`

### Build Configuration

| File | Type | Description |
|------|------|-------------|
| **build.gradle.kts** | 🔵 IMPORTED | Server build configuration. Dependencies: Ktor server (3.0.1), Kafka clients (3.9.0), Prometheus metrics (Micrometer 1.12.0), configuration (Hoplite 2.8.2), Resilience4j circuit breaker (2.2.0). Note: Micrometer kept at 1.12.0 due to Kotlin 2.x compatibility issues with newer versions. Updated January 2025. |

### Application Entry Point

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **src/main/kotlin/com/kafka/sidecar/server/** | 📁 | - | Server package root. |
| **KafkaSidecarApplication.kt** | 🟢 CUSTOM | 99 | Main application entry point. Loads configuration (application.yml), creates handlers and admin handlers, wires up request router, starts TCP server (port 7000) and metrics server (port 9090). Registers shutdown hook for graceful cleanup. |

### Configuration

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **config/** | 📁 | - | Configuration package. |
| **config/KafkaConfig.kt** | 🟢 CUSTOM | 144 | Type-safe Kafka configuration using @Serializable data classes. Defines ProducerConfig (acks, idempotence, linger, batch size), ConsumerConfig (auto-commit disabled, isolation level), RackConfig (rack awareness). Includes enums for compression types, ack levels, offset reset policies. |
| **src/main/resources/application.yml** | 🟢 CUSTOM | ~50 | Server configuration file. Specifies TCP port (7000), metrics port (9090), Kafka bootstrap servers, producer/consumer settings, rack awareness configuration. |

### TCP Server Layer

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **tcp/** | 📁 | - | TCP server implementation. |
| **tcp/TcpServer.kt** | 🟢 CUSTOM | 160 | TCP server using Ktor network sockets. Listens on port 7000, spawns ClientHandler coroutine per connection. Supports graceful shutdown with configurable grace period (default: 30s). Tracks active connections for shutdown coordination. Uses SelectorManager for async I/O. |
| **tcp/ClientHandler.kt** | 🟢 CUSTOM | 198 | Per-connection handler with request pipelining. Separates read loop (accepts requests), write loop (sends responses), and processing (concurrent request handling). Uses bounded response channel (capacity: 100) for backpressure. Includes per-request timeout (default: 30s). Enables 50K+ msg/s throughput via concurrent processing. |
| **tcp/RequestRouter.kt** | 🟢 CUSTOM | 160 | Routes messages to handlers by MessageType. Deserializes request payloads, invokes appropriate handler, serializes responses. Includes error handling with ErrorResponse. Routes: produce, consume, commit, health, listTopics, describeTopic, listConsumerGroups, describeConsumerGroup. |

**Key Design Decisions**:
- Request pipelining critical for high throughput (concurrent request processing)
- Bounded response channel prevents memory exhaustion if client is slow
- Graceful shutdown ensures no dropped messages during deployment
- Request timeout prevents hung connections from resource leaks

### Business Logic Handlers

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **handlers/** | 📁 | - | Request handlers package. |
| **handlers/ProduceHandler.kt** | 🟢 CUSTOM | 53 | Handles PRODUCE_REQUEST. Converts protocol messages to producer messages, calls KafkaProducer.sendBatch(), returns success/failed counts with error details. |
| **handlers/ConsumeHandler.kt** | 🟢 CUSTOM | 64 | Handles CONSUME_REQUEST. Uses ConsumerManager to get/create consumer for groupId, calls consumer.consumeBatch(), converts to protocol messages. Returns empty list on error (non-fatal). |
| **handlers/CommitHandler.kt** | 🟢 CUSTOM | ~50 | Handles COMMIT_REQUEST. Uses ConsumerManager to get consumer for groupId, commits offsets (all or specific). Returns status with optional error message. |
| **handlers/TopicAdminHandler.kt** | 🟢 CUSTOM | 111 | Handles read-only topic admin operations. Uses Kafka AdminClient for listTopics() and describeTopic(). Returns topic metadata (partitions, replication factor, configs, partition leader/replicas/ISR). Topic creation/deletion intentionally not implemented. |
| **handlers/ConsumerGroupAdminHandler.kt** | 🟢 CUSTOM | 119 | Handles read-only consumer group admin operations. Uses Kafka AdminClient for listConsumerGroups() and describeConsumerGroup(). Returns group state, members, partition assignments, coordinator info. Useful for debugging consumer lag. |

### Kafka Abstractions

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **producer/** | 📁 | - | Kafka producer package. |
| **producer/KafkaProducer.kt** | 🟢 CUSTOM | 223 | Coroutines-based Kafka producer wrapper. Provides sendBatch() with async futures. Handles serialization, compression (LZ4), idempotence, retries. Includes metrics tracking (messages sent per topic). Uses Dispatchers.IO for blocking Kafka operations. |
| **consumer/** | 📁 | - | Kafka consumer package. |
| **consumer/KafkaConsumer.kt** | 🟢 CUSTOM | 256 | Coroutines-based Kafka consumer wrapper. Provides consumeBatch() and Flow-based consume(). Handles deserialization, manual offset commits. Includes lag calculation, seek operations. Uses Dispatchers.IO for blocking Kafka operations. |
| **consumer/ConsumerManager.kt** | 🟢 CUSTOM | 190 | Manages one Kafka consumer per groupId. Prevents consumer group conflicts (Kafka requirement). Includes background cleanup task for idle consumers (default: 15min idle timeout, 5min cleanup interval). Thread-safe with mutex for consumer creation. Critical for multi-tenant sidecar usage. |
| **serialization/** | 📁 | - | Kafka serialization package. |
| **serialization/KafkaSerializer.kt** | 🟢 CUSTOM | 94 | Kafka serializers/deserializers for String and ByteArray. Wraps Kafka's Serializer/Deserializer interface. Used by KafkaProducer/KafkaConsumer for key/value serialization. |

**Key Design Decisions**:
- ConsumerManager essential to prevent multiple consumers with same groupId (Kafka violation)
- Coroutines integration via Dispatchers.IO for blocking Kafka client calls
- Metrics tracked per topic for observability
- Manual offset commits give applications full control over delivery semantics

### Metrics and Observability

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **metrics/** | 📁 | - | Metrics server package. |
| **metrics/MetricsServer.kt** | 🟢 CUSTOM | 95 | HTTP metrics server on port 9090 (separate from TCP protocol port). Exposes Prometheus scrape endpoint (/actuator/prometheus, /metrics), health checks (/health, /ready, /alive). Uses Ktor embedded Netty server. Required for Kubernetes integration (readiness/liveness probes). Spring Boot Actuator compatible paths. |

**Key Design Decisions**:
- Separate HTTP port for metrics (9090) keeps concerns separated
- Prometheus format is de-facto standard for Kubernetes monitoring
- Health endpoints enable proper Kubernetes pod lifecycle management
- Spring Boot Actuator compatibility for familiar paths

### Unused Directories

| Path | Type | Description |
|------|------|-------------|
| **admin/** | 📁 | Empty directory. May be for future admin operations (currently handlers/ contains admin handlers). |
| **resilience/** | 📁 | Empty directory. Reserved for future circuit breaker/resilience patterns. |

### Kubernetes Deployment

| Path | Type | Description |
|------|------|-------------|
| **deployments/** | 📁 | Kubernetes manifests. |
| **deployments/deployment-sidecar.yaml** | 🟢 CUSTOM | Kubernetes Deployment manifest. Defines sidecar pattern with app container + kafka-sidecar container. Includes TCP port (7000), metrics port (9090), environment variables, readiness/liveness probes. No volume mounts needed (TCP, not Unix socket). |
| **deployments/service.yaml** | 🟢 CUSTOM | Kubernetes Service manifest. Exposes TCP port (7000) and metrics port (9090). Enables cross-pod access via service DNS. ClusterIP type for internal cluster communication. |
| **deployments/configmap.yaml** | 🟢 CUSTOM | Kubernetes ConfigMap for application.yml. Allows externalized configuration without rebuilding image. Contains Kafka bootstrap servers, producer/consumer configs, rack awareness settings. |

---

## Module 4: examples

**Purpose**: Example applications demonstrating how to use the kafka-sidecar-client-library.

**Location**: `examples/`

### Examples Overview

| File | Type | Description |
|------|------|-------------|
| **README.md** | 🟢 CUSTOM | Examples documentation. Describes each example app and how to run them. |

### Example 1: complete-spring-boot-example

**Purpose**: Full-featured Spring Boot REST API using the sidecar client.

**Location**: `examples/complete-spring-boot-example/`

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **build.gradle.kts** | 🔵 IMPORTED | Spring Boot application build config. Dependencies: kafka-client-library (project), Spring Boot Web/Actuator (3.4.1), Jackson Kotlin module, coroutines (1.9.0). JVM target: 21. Updated January 2025. |
| **README.md** | 🟢 CUSTOM | - | Spring Boot example documentation. |
| **src/main/kotlin/com/example/kafkademo/** | 📁 | - | Demo application package root. |
| **KafkaDemoApplication.kt** | 🟢 CUSTOM | 44 | Spring Boot application entry point. Configures KafkaSidecarClient bean from application.yml properties (host, port, maxConnections). Uses Spring @ConfigurationProperties for type-safe config binding. |
| **src/main/resources/application.yml** | 🟢 CUSTOM | ~30 | Spring Boot application configuration. Kafka sidecar connection settings (host: localhost, port: 7000), Spring Boot server port (8080), logging configuration. |
| **controller/** | 📁 | - | REST controllers package. |
| **controller/OrderController.kt** | 🟢 CUSTOM | ~80 | REST API endpoints for orders. POST /api/orders/produce (send to Kafka), GET /api/orders/consume (poll from Kafka), POST /api/orders/commit (commit offsets). Demonstrates async operations with suspend functions. |
| **service/** | 📁 | - | Business logic services. |
| **service/OrderService.kt** | 🟢 CUSTOM | ~100 | Business logic for order processing. Wraps KafkaSidecarClient, adds logging, error handling, domain-specific logic. Demonstrates proper layering (controller → service → client). |
| **model/** | 📁 | - | Domain models package. |
| **model/Models.kt** | 🟢 CUSTOM | ~50 | Data classes for API requests/responses. Order, OrderRequest, OrderResponse, ConsumeRequest, CommitRequest. Uses kotlinx.serialization for JSON. |

**Key Patterns Demonstrated**:
- Spring Boot dependency injection with KafkaSidecarClient
- Type-safe configuration with @ConfigurationProperties
- Proper layering (REST → Service → Client)
- Async/await with Kotlin coroutines in Spring Boot
- Error handling and logging best practices

### Example 2: kotlin-standalone

**Purpose**: Minimal standalone Kotlin application without Spring Boot.

**Location**: `examples/kotlin-standalone/`

| Path | Type | Lines | Description |
|------|------|-------|-------------|
| **build.gradle.kts** | 🔵 IMPORTED | Standalone application build config. Dependencies: kafka-client-library (project), coroutines, logging (logback). Application plugin for runnable JAR. |
| **README.md** | 🟢 CUSTOM | - | Standalone example documentation. |
| **src/main/kotlin/com/example/standalone/** | 📁 | - | Standalone app package. |
| **KafkaStandaloneApp.kt** | 🟢 CUSTOM | ~150 | Simple Kotlin main() function demonstrating sidecar usage. Shows produce, consume, commit, admin operations (listTopics, describeTopic). Uses runBlocking for demo purposes. Demonstrates minimal setup without framework. |
| **src/main/resources/logback.xml** | 🔵 IMPORTED | Logback logging configuration. Console appender with pattern layout. Standard logging setup for standalone apps. |

**Key Patterns Demonstrated**:
- Direct client instantiation without DI framework
- runBlocking for synchronous demo flow
- Admin operations for topic discovery
- Simple, framework-free usage

---

## Build Output Directories

| Path | Type | Description |
|------|------|-------------|
| **build/** | 📁 | Root build output directory (excluded from Git). |
| **kafka-protocol/build/** | 📁 | Protocol module build artifacts. Contains compiled classes, JARs. |
| **kafka-client-library/build/** | 📁 | Client library build artifacts. Contains compiled classes, JARs. |
| **kafka-sidecar-server/build/** | 📁 | Server build artifacts. Contains compiled classes, distribution ZIPs/TARs, startup scripts. |
| **examples/build/** | 📁 | Examples build output. |
| **examples/complete-spring-boot-example/build/** | 📁 | Spring Boot example build output. Contains Boot JAR. |
| **examples/kotlin-standalone/build/** | 📁 | Standalone example build output. Contains distribution. |

---

## Project Statistics

### File Counts by Type

| Category | Count | Description |
|----------|-------|-------------|
| **Kotlin Source Files** | 28 | Custom business logic and framework code |
| **Build Files** | 7 | Gradle build configuration |
| **Configuration Files** | 4 | YAML config, Dockerfile, Makefile |
| **Documentation** | 5 | README, CLAUDE.md, FILES.md, example docs |
| **Kubernetes Manifests** | 3 | Deployment, Service, ConfigMap |
| **Total Custom Files** | ~35 | Created specifically for this project |
| **Total Imported Files** | ~10 | Standard tooling (Gradle wrapper, Docker) |

### Lines of Code by Module

| Module | Kotlin LOC | Description |
|--------|-----------|-------------|
| **kafka-protocol** | ~500 | Protocol definitions, framing, serialization |
| **kafka-client-library** | ~750 | Client API, connection management, batching |
| **kafka-sidecar-server** | ~1,500 | Server, handlers, Kafka wrappers, metrics |
| **examples** | ~350 | Demo applications |
| **Total** | ~3,100 | Approximate total Kotlin LOC |

---

## Key Insights

### Custom vs Imported Ratio
- **Custom Code**: ~75% (Kotlin sources, configs, docs, manifests)
- **Imported Files**: ~25% (Gradle wrapper, standard tooling)

### Complexity Distribution
- **Protocol Layer**: Simple (4 files, ~500 LOC) - Core message definitions
- **Client Library**: Moderate (4 files, ~750 LOC) - Connection management adds complexity
- **Server**: Higher (15 files, ~1,500 LOC) - TCP server, handlers, Kafka abstractions, metrics
- **Examples**: Simple (5 files, ~350 LOC) - Straightforward usage demonstrations

### Architecture Highlights
- **Clear module boundaries**: Protocol shared by client and server
- **Separation of concerns**: TCP layer, business handlers, Kafka abstractions isolated
- **Minimal dependencies**: Only essential libraries (Ktor, Kafka clients, Prometheus)
- **Production-ready**: Metrics, health checks, graceful shutdown, connection pooling
- **Developer-friendly**: Examples for Spring Boot and standalone usage

---

## Intentionally Missing

The following files/features are **intentionally NOT included** per design principles:

### Topic Mutation Operations
- ❌ **CreateTopicHandler** - Infrastructure's responsibility via CI/CD
- ❌ **DeleteTopicHandler** - Infrastructure's responsibility via CI/CD
- ❌ **AlterTopicConfigHandler** - Platform team manages configurations

### Complex Features
- ❌ **Schema Registry integration** - May be added later
- ❌ **Transactional producer** - May be added later
- ❌ **Authentication/Authorization** - Handled at network/platform level
- ❌ **Multi-cluster routing** - Single cluster focus
- ❌ **Data transformation** - Apps should transform their own data

These exclusions keep the sidecar **focused, simple, and safe** for developer use.
