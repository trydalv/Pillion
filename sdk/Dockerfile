FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS engine
WORKDIR /src/engine
COPY contract/go/ /src/contract/go/
COPY engine/go.mod engine/go.sum ./
RUN go mod download
COPY engine/ ./
RUN CGO_ENABLED=0 go build -o /sidecar . && CGO_ENABLED=0 go build -o /verify ./cmd/verify-sdk

FROM gradle:8.13-jdk21@sha256:67b8c4bfd2b064e58a7307e2da1fc3881bc03ecc7a57cf61d8b570a02ebfaea2 AS jvm
USER root
WORKDIR /src/sdk/kotlin
COPY LICENSE NOTICE /src/
COPY proto/ /src/proto/
COPY sdk/kotlin/ ./
RUN gradle --no-daemon --console=plain test publishToMavenLocal -Dmaven.repo.local=/maven
WORKDIR /src/sdk/sample
COPY sdk/sample/ ./
RUN gradle --no-daemon --console=plain installDist -Dmaven.repo.local=/maven

# Opt-in worker comparison. The normal SDK build skips these targets.
FROM engine AS perf-engine
RUN CGO_ENABLED=0 go build -tags=pollbench -o /sidecar .

FROM jvm AS perf-build
WORKDIR /src/bench/perf
COPY bench/perf/*.gradle.kts ./
COPY bench/perf/src/ src/
RUN gradle --no-daemon --console=plain installDist -Dmaven.repo.local=/maven

FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b AS performance
WORKDIR /test
COPY --from=perf-engine /sidecar ./
COPY --from=perf-build /src/bench/perf/build/install/worker-bench/ ./
COPY contract/fixtures/ fixtures/
COPY engine/local.json bench/perf/run.sh ./
RUN sed -i 's/\r$//' run.sh
ENTRYPOINT ["sh","run.sh"]

# Load test with the regular build. The benchmark build is kept for comparisons.
FROM performance AS load
RUN mv sidecar sidecar-bench
COPY --from=engine /sidecar ./

# The test application of bench/pilot, without a sidecar. It uses the SDK of this
# repository, or with --build-arg SDK_VERSION a released one from Maven Central.
FROM jvm AS pilot-build
WORKDIR /src/bench/pilot
COPY bench/pilot/*.gradle.kts ./
COPY bench/pilot/src/ src/
ARG SDK_VERSION=0.1.0-SNAPSHOT
RUN gradle --no-daemon --console=plain test installDist -Dmaven.repo.local=/maven -PsdkVersion="$SDK_VERSION"

FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b AS pilot
WORKDIR /app
COPY --from=pilot-build /src/bench/pilot/build/install/pilot/lib/ lib/
COPY bench/pilot/schemas/ schemas/
USER 10001:10001
ENTRYPOINT ["java","-XX:MaxRAMPercentage=60","-cp","lib/*","pilot.AppKt"]

# Independent native Kafka producer and reader. Keep its classpath out of the
# sample distribution and out of the SDK's exported Maven repository.
FROM gradle:8.13-jdk21@sha256:67b8c4bfd2b064e58a7307e2da1fc3881bc03ecc7a57cf61d8b570a02ebfaea2 AS benchmark
USER root
RUN mkdir -p /home/gradle/project && chown gradle:gradle /home/gradle/project
USER gradle
WORKDIR /home/gradle/project
COPY --chown=gradle:gradle bench/*.gradle.kts ./
COPY --chown=gradle:gradle bench/src/ src/
RUN gradle --no-daemon --console=plain installDist

FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b
WORKDIR /test
COPY --from=benchmark /home/gradle/project/build/install/m1/lib/ /bench/lib/
COPY --from=engine /sidecar /verify ./
COPY --from=jvm /src/sdk/sample/build/install/transfer-sample/ ./
COPY --from=jvm /maven/io/github/trydalv/pillion-kotlin/ /artifact/
COPY contract/fixtures/ fixtures/
COPY sdk/fixtures/ fixtures/
COPY engine/local.json ./
COPY sdk/run.sh ./
RUN sed -i 's/\r$//' run.sh
ENTRYPOINT ["sh","run.sh"]
