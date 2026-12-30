plugins {
    kotlin("jvm") version "2.1.20"
    application
}
repositories { mavenLocal(); mavenCentral() }
dependencies {
    implementation("io.github.trydalv:pillion-kotlin:0.1.0-SNAPSHOT")
    implementation("org.apache.kafka:kafka-clients:4.3.2")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.17")
}
kotlin { jvmToolchain(21) }
application { mainClass.set("perf.WorkerKt") }
