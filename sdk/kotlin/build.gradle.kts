buildscript { configurations.classpath { resolutionStrategy.activateDependencyLocking() } }
plugins {
    kotlin("jvm") version "2.1.20"
    `java-library`
    `maven-publish`
    signing
    id("com.google.protobuf") version "0.9.4"
}
group = "io.github.trydalv"
version = providers.gradleProperty("releaseVersion").getOrElse("0.1.0-SNAPSHOT")
kotlin { jvmToolchain(21) }
java {
    withSourcesJar()
    withJavadocJar()
}
// Maven Central requires this jar. The documentation is in the repository.
tasks.javadoc { enabled = false }
tasks.named<Jar>("javadocJar") {
    from(resources.text.fromString("Documentation: https://github.com/trydalv/Pillion/blob/main/sdk/README.md\n")) { rename { "README.md" } }
}
sourceSets.named("main") { (extensions.getByName("proto") as SourceDirectorySet).srcDir("../../proto") }

repositories { mavenCentral() }
// Versions are in gradle.lockfile and checksums in gradle/verification-metadata.xml.
// See docs/project/DEPENDENCIES.md#kotlin-build-locks before changing either.
// The skipped lists only serve editors and name library versions the build does not use.
configurations.matching { !it.name.endsWith("DependenciesMetadata") }.configureEach { resolutionStrategy.activateDependencyLocking() }

dependencies {
    api("org.apache.avro:avro:1.12.2")
    testImplementation(kotlin("test-junit5"))
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine:5.11.4")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.11.4")
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.1")
    implementation("io.grpc:grpc-kotlin-stub:1.4.1")
    implementation("io.grpc:grpc-netty-shaded:1.86.0")
    implementation("io.grpc:grpc-protobuf:1.86.0")
    implementation("io.grpc:grpc-stub:1.86.0")
    implementation("com.google.protobuf:protobuf-kotlin:3.25.9")
    // Avro 1.12.2 asks for 2.22.1, which has known vulnerabilities.
    implementation("com.fasterxml.jackson.core:jackson-databind:2.22.4")
    compileOnly("javax.annotation:javax.annotation-api:1.3.2")

}

protobuf {
    protoc { artifact = "com.google.protobuf:protoc:3.25.9" }
    plugins {
        create("grpc") { artifact = "io.grpc:protoc-gen-grpc-java:1.86.0" }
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
tasks.withType<Jar>().configureEach { from(files("../../LICENSE", "../../NOTICE")) { into("META-INF") } }
// Builds of the same commit must give identical files.
tasks.withType<AbstractArchiveTask>().configureEach {
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
    filePermissions { unix("644") }
    dirPermissions { unix("755") }
}
publishing {
    publications {
        create<MavenPublication>("sdk") {
            from(components["java"])
            pom {
                name = "Pillion Kotlin SDK"
                description = "Publish and consume Kafka events through the Pillion sidecar."
                url = "https://github.com/trydalv/Pillion"
                licenses {
                    license {
                        name = "Apache-2.0"
                        url = "https://www.apache.org/licenses/LICENSE-2.0.txt"
                    }
                }
                developers {
                    developer {
                        id = "trydalv"
                        name = "trydalv"
                        url = "https://github.com/trydalv"
                    }
                }
                scm {
                    connection = "scm:git:https://github.com/trydalv/Pillion.git"
                    developerConnection = "scm:git:ssh://git@github.com/trydalv/Pillion.git"
                    url = "https://github.com/trydalv/Pillion"
                }
            }
        }
    }
    repositories { maven { name = "bundle"; url = uri(layout.buildDirectory.dir("bundle")) } }
}
// Set ORG_GRADLE_PROJECT_signingKey and ORG_GRADLE_PROJECT_signingPassword for a release.
signing {
    val key = providers.gradleProperty("signingKey").orNull
    isRequired = false
    if (key != null) {
        useInMemoryPgpKeys(key, providers.gradleProperty("signingPassword").orNull)
        sign(publishing.publications)
    }
}
// The archive to upload to the Maven Central portal.
tasks.register<Zip>("centralBundle") {
    val signed = providers.gradleProperty("signingKey").isPresent
    val release = version.toString()
    doFirst { check(signed && !release.endsWith("-SNAPSHOT")) { "Set signingKey and releaseVersion" } }
    dependsOn("publishSdkPublicationToBundleRepository")
    from(layout.buildDirectory.dir("bundle")) { include("**/$release/*") }
    archiveFileName = "pillion-kotlin-$release-bundle.zip"
    destinationDirectory = layout.buildDirectory
}
