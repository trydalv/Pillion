# Builds on the machine as it is and compiles for the platform of the image.
FROM --platform=$BUILDPLATFORM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS builder
WORKDIR /src/engine
COPY contract/go/ /src/contract/go/
COPY engine/go.mod engine/go.sum ./
RUN go mod download
COPY engine/ ./
COPY deployment/confluent/notices.sh /src/
RUN go vet ./... && go test -race -count=1 -v ./...
ARG VERSION=dev
ARG TARGETARCH
ENV CGO_ENABLED=0 GOARCH=$TARGETARCH
RUN go build -trimpath -ldflags "-X main.version=$VERSION" -o /sidecar .
RUN sed -i 's/\r$//' /src/notices.sh && sh /src/notices.sh > /THIRD-PARTY-NOTICES

FROM scratch
ARG VERSION=dev
LABEL org.opencontainers.image.source="https://github.com/trydalv/Pillion" org.opencontainers.image.licenses="Apache-2.0" org.opencontainers.image.version="$VERSION"
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /sidecar /sidecar
COPY LICENSE NOTICE /
COPY --from=builder /THIRD-PARTY-NOTICES /THIRD-PARTY-NOTICES
USER 10001:10001
ENTRYPOINT ["/sidecar"]
CMD ["-require-cloud", "/etc/sidecar/sidecar.json"]
