plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
}

dependencies {
    // Internal modules
    api(project(":kafka-protocol"))

    // Ktor for TCP client
    implementation("io.ktor:ktor-network:2.3.7")

    // Coroutines
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.7.3")

    // Logging
    implementation("io.github.oshai:kotlin-logging-jvm:5.1.0")

    // Metrics
    api("io.micrometer:micrometer-core:1.12.0")

    // OpenTelemetry for distributed tracing
    implementation("io.opentelemetry:opentelemetry-api:1.34.0")
    implementation("io.opentelemetry:opentelemetry-context:1.34.0")

    // Compression support
    implementation("org.xerial.snappy:snappy-java:1.1.10.5")
    implementation("org.lz4:lz4-java:1.8.0")

    // Testing
    testImplementation("org.jetbrains.kotlin:kotlin-test")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.7.3")
    testImplementation("io.mockk:mockk:1.13.8")
}
