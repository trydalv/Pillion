rootProject.name = "kafka-sidecar-grpc"

include(
    "modules:kafka-protocol",
    "modules:kafka-sidecar-server"
)

// Note: kafka-client-library module removed - clients should use gRPC-generated stubs
