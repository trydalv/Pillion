# Multi-stage build for Kafka Sidecar Kotlin Native TCP

# Stage 1: Build the application
FROM gradle:8.10-jdk21-alpine AS build
WORKDIR /app

# Copy Gradle wrapper and build files
COPY gradlew ./
COPY gradle ./gradle
COPY settings.gradle.kts build.gradle.kts ./

# Copy module build files
COPY modules/kafka-protocol/build.gradle.kts ./modules/kafka-protocol/
COPY modules/kafka-client-library/build.gradle.kts ./modules/kafka-client-library/
COPY modules/kafka-sidecar-server/build.gradle.kts ./modules/kafka-sidecar-server/

# Copy source code
COPY modules/kafka-protocol/src ./modules/kafka-protocol/src
COPY modules/kafka-client-library/src ./modules/kafka-client-library/src
COPY modules/kafka-sidecar-server/src ./modules/kafka-sidecar-server/src

# Build the application
RUN ./gradlew :modules:kafka-sidecar-server:installDist --no-daemon

# Stage 2: Create runtime image
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

# Install curl for health checks
RUN apk add --no-cache curl

# Copy built application from build stage
COPY --from=build /app/modules/kafka-sidecar-server/build/install/kafka-sidecar-server ./

# Create config directory (will be mounted via ConfigMap)
RUN mkdir -p /app/config

# Expose ports
EXPOSE 7000 9092

# Set environment variables for JVM tuning
ENV JAVA_OPTS="-Xms256m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=100"

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=40s --retries=3 \
  CMD curl -f http://localhost:9092/health || exit 1

# Run the application
# The application will look for config in classpath and /app/config/application.yml
ENTRYPOINT ["sh", "-c", "exec ./bin/kafka-sidecar-server $JAVA_OPTS"]
