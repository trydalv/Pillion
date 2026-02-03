plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
}

dependencies {
    // kotlinx.serialization with ProtoBuf
    api("org.jetbrains.kotlinx:kotlinx-serialization-protobuf:1.7.3")
    api("org.jetbrains.kotlinx:kotlinx-serialization-core:1.7.3")

    // Kotlin stdlib
    implementation("org.jetbrains.kotlin:kotlin-stdlib")

    // Compression support
    api("org.xerial.snappy:snappy-java:1.1.10.7")
    api("org.lz4:lz4-java:1.8.0")

    // Testing
    testImplementation("org.jetbrains.kotlin:kotlin-test")
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
}
