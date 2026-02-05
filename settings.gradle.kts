rootProject.name = "kafka-sidecar-kotlin-native-tcp"

include(
    "modules:kafka-protocol",
    "modules:kafka-client-library",
    "modules:kafka-sidecar-server",
    "examples:kotlin-standalone"
)
