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

    // Testing
    testImplementation("org.jetbrains.kotlin:kotlin-test")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.7.3")
    testImplementation("io.mockk:mockk:1.13.8")
}
