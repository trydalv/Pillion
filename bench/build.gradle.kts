plugins {
    kotlin("jvm") version "2.1.20"
    application
    id("com.google.protobuf") version "0.9.4"
}

repositories { mavenCentral() }

dependencies {
    implementation("org.apache.kafka:kafka-clients:4.3.2")
    implementation("org.apache.avro:avro:1.12.2")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.22.4")
    implementation("io.grpc:grpc-netty-shaded:1.86.0")
    implementation("io.grpc:grpc-protobuf:1.86.0")
    implementation("io.grpc:grpc-stub:1.86.0")
    implementation("com.google.protobuf:protobuf-java:3.25.9")
    compileOnly("javax.annotation:javax.annotation-api:1.3.2")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.17")
}

protobuf {
    protoc { artifact = "com.google.protobuf:protoc:3.25.9" }
    plugins {
        create("grpc") { artifact = "io.grpc:protoc-gen-grpc-java:1.86.0" }
    }
    generateProtoTasks {
        all().forEach { it.plugins { create("grpc") } }
    }
}

tasks.named("compileKotlin") { dependsOn("generateProto") }
application { mainClass.set("bench.MainKt") }
