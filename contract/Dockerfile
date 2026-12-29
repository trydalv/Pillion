# Build from the repository root. No brokers or cloud access at runtime.
FROM bufbuild/buf:1.50.0 AS compatibility
COPY contract/baseline/ /baseline/
COPY proto/ /schema/
WORKDIR /schema
RUN ["buf", "lint"]
RUN ["buf", "breaking", "--against", "/baseline"]
RUN ["buf", "build", "-o", "/v1.binpb"]

FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS go
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler \
 && go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6 \
 && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
WORKDIR /contract
COPY contract/go/ ./
COPY contract/fixtures/ /fixtures/
COPY proto/ /schema/
RUN module=github.com/trydalv/kafka-tcp-sidecar/contract \
 && protoc -I/schema --go_out=. --go_opt=module=$module \
    --go-grpc_out=. --go-grpc_opt=module=$module sidecar/v1/events.proto \
 && go mod tidy && go test -race ./... && CGO_ENABLED=0 go build -o /probe ./cmd/probe

FROM gradle:8.13-jdk21 AS jvm
USER root
RUN mkdir -p /home/gradle/project && chown gradle:gradle /home/gradle/project
USER gradle
WORKDIR /home/gradle/project
COPY --chown=gradle:gradle contract/jvm/ ./
COPY --chown=gradle:gradle proto/sidecar/ src/main/proto/sidecar/
RUN gradle --no-daemon installDist

FROM eclipse-temurin:21-jre AS test
WORKDIR /test
COPY --from=compatibility /v1.binpb ./
COPY --from=go /probe ./
COPY --from=jvm /home/gradle/project/build/install/interop/ ./
COPY contract/fixtures/ fixtures/
USER 10001
ARG TEST_RUN
RUN echo "$TEST_RUN"; ./probe & pid=$!; \
    trap 'kill "$pid" 2>/dev/null || true' EXIT; \
    bin/interop > /tmp/result.txt; code=$?; cat /tmp/result.txt; test "$code" = 0 && grep -qx M2_INTEROP_OK /tmp/result.txt

FROM scratch AS artifacts
COPY --from=test /tmp/result.txt /result.txt
COPY --from=compatibility /v1.binpb /v1.binpb
COPY --from=go /contract/gen/ /go/gen/
COPY --from=go /contract/go.mod /contract/go.sum /go/
COPY --from=jvm /home/gradle/project/build/generated/source/proto/main/ /jvm/
