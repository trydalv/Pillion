# Multi-stage build for Kafka Sidecar Kotlin Native TCP

# Stage 1: Build
FROM gradle:8.5-jdk21 AS build
WORKDIR /app

# Copy gradle files
COPY settings.gradle.kts build.gradle.kts ./
COPY kafka-protocol/build.gradle.kts ./kafka-protocol/
COPY kafka-client-library/build.gradle.kts ./kafka-client-library/
COPY kafka-sidecar-server/build.gradle.kts ./kafka-sidecar-server/

# Copy source code
COPY kafka-protocol/src ./kafka-protocol/src
COPY kafka-client-library/src ./kafka-client-library/src
COPY kafka-sidecar-server/src ./kafka-sidecar-server/src

# Build server
RUN gradle :kafka-sidecar-server:installDist --no-daemon

# Stage 2: Runtime
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

# Copy built application
COPY --from=build /app/kafka-sidecar-server/build/install/kafka-sidecar-server ./

# Expose ports
EXPOSE 7000  # Custom binary TCP protocol
EXPOSE 9090  # HTTP metrics endpoint for Prometheus

# Run application
ENTRYPOINT ["./bin/kafka-sidecar-server"]
