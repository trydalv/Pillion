plugins {
    kotlin("jvm") version "2.1.20"
    application
}
// The SDK of this repository, or with -PsdkVersion a released one from Maven Central.
val sdkVersion = providers.gradleProperty("sdkVersion").getOrElse("0.1.0-SNAPSHOT")
repositories {
    if (sdkVersion.endsWith("-SNAPSHOT")) mavenLocal()
    mavenCentral()
}
dependencies {
    implementation("io.github.trydalv:pillion-kotlin:$sdkVersion")
    implementation("org.apache.kafka:kafka-clients:4.3.2")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.17")
    testImplementation(kotlin("test-junit5"))
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine:5.11.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.11.4")
}
kotlin { jvmToolchain(21) }
application { mainClass.set("pilot.AppKt") }
tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
