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

    // Logging - using java.util.logging (JUL) native Java logging

    // Metrics - client library doesn't need metrics dependencies

    // Compression support
    implementation("org.xerial.snappy:snappy-java:1.1.10.7")
    implementation("org.lz4:lz4-java:1.8.0")

    // Testing
    testImplementation("org.jetbrains.kotlin:kotlin-test")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.9.0")
    testImplementation("io.mockk:mockk:1.13.14")
}
