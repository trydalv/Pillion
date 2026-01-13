plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
    application
}

dependencies {
    // Internal modules
    implementation(project(":kafka-protocol"))

    // Ktor for TCP server
    implementation("io.ktor:ktor-network:2.3.7")
    implementation("io.ktor:ktor-server-core:2.3.7")
    implementation("io.ktor:ktor-server-netty:2.3.7")

    // Kafka client
    implementation("org.apache.kafka:kafka-clients:3.6.1")

    // Coroutines
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.7.3")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-jdk8:1.7.3")

    // Serialization
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.6.2")

    // Metrics (HTTP server for Prometheus)
    implementation("io.micrometer:micrometer-core:1.12.0")
    implementation("io.micrometer:micrometer-registry-prometheus:1.12.0")

    // Logging
    implementation("io.github.oshai:kotlin-logging-jvm:5.1.0")
    implementation("ch.qos.logback:logback-classic:1.4.14")

    // Configuration
    implementation("com.sksamuel.hoplite:hoplite-core:2.7.5")
    implementation("com.sksamuel.hoplite:hoplite-yaml:2.7.5")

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
    implementation("org.xerial.snappy:snappy-java:1.1.10.5")
    implementation("org.lz4:lz4-java:1.8.0")

    // Testing
    testImplementation("org.jetbrains.kotlin:kotlin-test")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.7.3")
    testImplementation("io.mockk:mockk:1.13.8")
}

application {
    mainClass.set("com.kafka.sidecar.server.KafkaSidecarApplicationKt")
}

tasks.named<JavaExec>("run") {
    standardInput = System.`in`
}
