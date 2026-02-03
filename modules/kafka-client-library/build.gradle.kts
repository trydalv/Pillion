plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
}

dependencies {
    // Internal modules
    api(project(":modules:kafka-protocol"))

    // Ktor for TCP client
    implementation("io.ktor:ktor-network:3.0.1")

    // Coroutines
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")

    // Logging
    implementation("io.github.oshai:kotlin-logging-jvm:7.0.0")

    // Metrics
    // Note: Staying on 1.12.x due to Kotlin 2.x compatibility issues with prometheus registry in 1.13+
    api("io.micrometer:micrometer-core:1.12.0")

    // OpenTelemetry for distributed tracing
    implementation("io.opentelemetry:opentelemetry-api:1.44.1")
    implementation("io.opentelemetry:opentelemetry-context:1.44.1")

    // Compression support
    implementation("org.xerial.snappy:snappy-java:1.1.10.7")
    implementation("org.lz4:lz4-java:1.8.0")

    // Testing
    testImplementation("org.jetbrains.kotlin:kotlin-test")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.9.0")
    testImplementation("io.mockk:mockk:1.13.14")
}
