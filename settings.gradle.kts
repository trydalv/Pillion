rootProject.name = "kafka-sidecar-kotlin-native-tcp"

include(
    "kafka-protocol",
    "kafka-client-library",
    "kafka-sidecar-server",
    "examples:kotlin-standalone",
    "examples:complete-spring-boot-example"
)
