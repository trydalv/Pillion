plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
    application
}

dependencies {
    // Internal modules
    implementation(project(":modules:kafka-protocol"))

    // gRPC server
    implementation("io.grpc:grpc-kotlin-stub:1.4.1")
    implementation("io.grpc:grpc-netty:1.60.1")
    implementation("io.grpc:grpc-protobuf:1.60.1")
    implementation("io.grpc:grpc-services:1.60.1") // For health checks and reflection

    // Ktor for metrics HTTP server (still needed)
    implementation("io.ktor:ktor-server-core:3.0.1")
    implementation("io.ktor:ktor-server-netty:3.0.1")

    // Kafka client
    implementation("org.apache.kafka:kafka-clients:3.9.0")

    // Coroutines
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-jdk8:1.9.0")

    // Serialization
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.7.3")

    // Metrics - using native implementation with Prometheus text format

    // Logging - using java.util.logging (JUL) native Java logging

    // Resilience4j for circuit breaker
    implementation("io.github.resilience4j:resilience4j-kotlin:2.2.0")
    implementation("io.github.resilience4j:resilience4j-circuitbreaker:2.2.0")
    implementation("io.github.resilience4j:resilience4j-micrometer:2.2.0")

    // Compression support
    implementation("org.xerial.snappy:snappy-java:1.1.10.7")
    implementation("org.lz4:lz4-java:1.8.0")

    // Testing
    testImplementation("org.jetbrains.kotlin:kotlin-test")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.9.0")
    testImplementation("io.mockk:mockk:1.13.14")
}

application {
    mainClass.set("com.kafka.sidecar.server.KafkaSidecarApplicationKt")
}

tasks.named<JavaExec>("run") {
    standardInput = System.`in`
}
