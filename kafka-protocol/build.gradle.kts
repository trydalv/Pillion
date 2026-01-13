plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
}

dependencies {
    // kotlinx.serialization with ProtoBuf
    api("org.jetbrains.kotlinx:kotlinx-serialization-protobuf:1.6.2")
    api("org.jetbrains.kotlinx:kotlinx-serialization-core:1.6.2")

    // Kotlin stdlib
    implementation("org.jetbrains.kotlin:kotlin-stdlib")

    // Testing
    testImplementation("org.jetbrains.kotlin:kotlin-test")
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.1")
}
