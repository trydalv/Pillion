plugins {
    kotlin("jvm") version "2.1.20"
    application
}
repositories { mavenLocal(); mavenCentral() }
dependencies {
    implementation("com.github.trydalv:sidecar-kotlin:0.1.0-SNAPSHOT")
    implementation("org.apache.kafka:kafka-clients:3.9.1")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.17")
}
kotlin { jvmToolchain(21) }
application { mainClass.set("perf.WorkerKt") }
