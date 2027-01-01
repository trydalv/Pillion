plugins {
    kotlin("jvm") version "2.1.20"
    application
}
repositories { mavenCentral() }
dependencies { implementation("io.github.trydalv:pillion-kotlin:0.1.0-alpha.3") }
application {
    mainClass = "OrdersKt"
    // The Avro library mentions at each start that no logging is set up.
    applicationDefaultJvmArgs = listOf("-Dslf4j.internal.verbosity=ERROR")
}
