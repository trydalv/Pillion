rootProject.name = "kafka-sidecar-kotlin-native-tcp"

include(
    "modules:kafka-protocol",
    "modules:kafka-client-library",
    "modules:kafka-sidecar-server",
    "modules:kafka-sidecar-spring-boot-starter",
    "examples:kotlin-standalone",
    "examples:spring-boot-example"
)
