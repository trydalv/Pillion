plugins {
    kotlin("jvm")
    kotlin("plugin.spring") version "2.1.0"
}

group = "com.kafka.sidecar"
version = "1.0.0"

dependencies {
    // Client library
    api(project(":modules:kafka-client-library"))

    // Spring Boot
    api("org.springframework.boot:spring-boot-starter:3.4.1")
    api("org.springframework.boot:spring-boot-autoconfigure:3.4.1")
    annotationProcessor("org.springframework.boot:spring-boot-configuration-processor:3.4.1")

    // Kotlin
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    implementation("org.jetbrains.kotlin:kotlin-stdlib")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")

    // Logging
    implementation("io.github.oshai:kotlin-logging-jvm:7.0.0")

    // Testing
    testImplementation("org.springframework.boot:spring-boot-starter-test:3.4.1")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.9.0")
    testImplementation("io.mockk:mockk:1.13.14")
}

tasks.withType<org.jetbrains.kotlin.gradle.tasks.KotlinCompile> {
    kotlinOptions {
        freeCompilerArgs += "-Xjsr305=strict"
        jvmTarget = "21"
    }
}

tasks.withType<Test> {
    useJUnitPlatform()
}
