FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS go
WORKDIR /src
COPY fixture/ fixture/
RUN cd fixture && CGO_ENABLED=0 go build -o /fixture .
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler \
 && go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6 \
 && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
COPY loop/ loop/
COPY src/main/proto/loop.proto .
RUN protoc --go_out=loop --go_opt=module=sidecar.local/loop \
    --go-grpc_out=loop --go-grpc_opt=module=sidecar.local/loop loop.proto \
 && cd loop && CGO_ENABLED=1 go test -mod=mod . && CGO_ENABLED=1 go build -mod=mod -o /loop .

FROM gradle:8.13-jdk21@sha256:67b8c4bfd2b064e58a7307e2da1fc3881bc03ecc7a57cf61d8b570a02ebfaea2 AS jvm
USER root
RUN mkdir -p /home/gradle/project && chown gradle:gradle /home/gradle/project
USER gradle
WORKDIR /home/gradle/project
COPY --chown=gradle:gradle *.gradle.kts ./
COPY --chown=gradle:gradle src/ src/
RUN gradle --no-daemon installDist

FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b
WORKDIR /app
COPY --from=jvm /home/gradle/project/build/install/m1/ ./
COPY --from=go /fixture /loop ./
COPY event.avsc run.sh ./
RUN mkdir /ledger && chown 10001:0 /ledger && touch /ledger/.init
USER 10001
ENTRYPOINT ["sh", "run.sh"]
