plugins {
    kotlin("jvm") version "2.1.20"
    `java-library`
    `maven-publish`
    id("com.google.protobuf") version "0.9.4"
}
group = "com.github.trydalv"
version = "0.1.0-SNAPSHOT"
kotlin { jvmToolchain(21) }
java { withSourcesJar() }
sourceSets.named("main") { (extensions.getByName("proto") as SourceDirectorySet).srcDir("../../proto") }

repositories { mavenCentral() }

dependencies {
    api("org.apache.avro:avro:1.12.0")
    testImplementation(kotlin("test-junit5"))
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine:5.11.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.11.4")
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.1")
    implementation("io.grpc:grpc-kotlin-stub:1.4.1")
    implementation("io.grpc:grpc-netty-shaded:1.71.0")
    implementation("io.grpc:grpc-protobuf:1.71.0")
    implementation("io.grpc:grpc-stub:1.71.0")
    implementation("com.google.protobuf:protobuf-kotlin:3.25.6")
    compileOnly("javax.annotation:javax.annotation-api:1.3.2")

}

protobuf {
    protoc { artifact = "com.google.protobuf:protoc:3.25.6" }
    plugins {
        create("grpc") { artifact = "io.grpc:protoc-gen-grpc-java:1.71.0" }
        create("grpckt") { artifact = "io.grpc:protoc-gen-grpc-kotlin:1.4.1:jdk8@jar" }
    }
    generateProtoTasks {
        all().forEach {
            it.builtins { create("kotlin") }
            it.plugins {
                create("grpc")
                create("grpckt")
            }
        }
    }
}

kotlin.sourceSets.named("main") {
    kotlin.srcDir("build/generated/source/proto/main/grpckt")
    kotlin.srcDir("build/generated/source/proto/main/kotlin")
}
tasks.named("compileKotlin") { dependsOn("generateProto") }
tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
tasks.named("sourcesJar") { dependsOn("generateProto") }
publishing {
    publications {
        create<MavenPublication>("sdk") { from(components["java"]) }
    }
}
