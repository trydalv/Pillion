import com.google.protobuf.gradle.*

plugins {
    kotlin("jvm")
    kotlin("plugin.serialization")
    id("com.google.protobuf")
}

dependencies {
    // gRPC and Protobuf
    api("io.grpc:grpc-kotlin-stub:1.4.1")
    api("io.grpc:grpc-protobuf:1.60.1")
    api("io.grpc:grpc-stub:1.60.1")
    api("com.google.protobuf:protobuf-kotlin:3.25.1")
    api("com.google.protobuf:protobuf-java:3.25.1")

    // gRPC runtime (Netty for production)
    runtimeOnly("io.grpc:grpc-netty:1.60.1")

    // Coroutines for gRPC Kotlin
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")

    // Keep kotlinx.serialization for backward compatibility during migration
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
    testImplementation("io.grpc:grpc-testing:1.60.1")
}

// Configure Protobuf plugin
protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:3.25.1"
    }
    plugins {
        create("grpc") {
            artifact = "io.grpc:protoc-gen-grpc-java:1.60.1"
        }
        create("grpckt") {
            artifact = "io.grpc:protoc-gen-grpc-kotlin:1.4.1:jdk8@jar"
        }
    }
    generateProtoTasks {
        all().forEach { task ->
            task.plugins {
                create("grpc")
                create("grpckt")
            }
            task.builtins {
                create("kotlin")
            }
        }
    }
}

// Ensure generated sources are added to source sets
sourceSets {
    main {
        java {
            srcDirs("build/generated/source/proto/main/grpc")
            srcDirs("build/generated/source/proto/main/grpckt")
            srcDirs("build/generated/source/proto/main/java")
            srcDirs("build/generated/source/proto/main/kotlin")
        }
    }
}
