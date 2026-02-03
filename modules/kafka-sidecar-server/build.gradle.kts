plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
    application
}

dependencies {
    // Internal modules
    implementation(project(":modules:kafka-protocol"))

    // Ktor for TCP server
    implementation("io.ktor:ktor-network:3.0.1")
    implementation("io.ktor:ktor-server-core:3.0.1")
    implementation("io.ktor:ktor-server-netty:3.0.1")

    // Kafka client
    implementation("org.apache.kafka:kafka-clients:3.9.0")

    // Coroutines
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-jdk8:1.9.0")

    // Serialization
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.7.3")

    // Metrics (HTTP server for Prometheus)
    // Note: Staying on 1.12.x due to Kotlin 2.x compatibility issues with prometheus registry in 1.13+
    implementation("io.micrometer:micrometer-core:1.12.0")
    implementation("io.micrometer:micrometer-registry-prometheus:1.12.0")

    // Logging
    implementation("io.github.oshai:kotlin-logging-jvm:7.0.0")
    implementation("ch.qos.logback:logback-classic:1.5.12")

    // Configuration
    implementation("com.sksamuel.hoplite:hoplite-core:2.8.2")
    implementation("com.sksamuel.hoplite:hoplite-yaml:2.8.2")

    // OpenTelemetry for distributed tracing (optional - commented out for now)
    // implementation("io.opentelemetry:opentelemetry-api:1.34.0")
    // implementation("io.opentelemetry:opentelemetry-sdk:1.34.0")
    // implementation("io.opentelemetry:opentelemetry-exporter-otlp:1.34.0")
    // implementation("io.opentelemetry.instrumentation:opentelemetry-instrumentation-api:1.33.0")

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
