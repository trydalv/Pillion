FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS builder
WORKDIR /src/engine
COPY contract/go/ /src/contract/go/
COPY engine/go.mod engine/go.sum ./
RUN go mod download
COPY engine/ ./
COPY deployment/confluent/notices.sh /src/
RUN go vet ./... && go test -race -count=1 -v ./... && CGO_ENABLED=0 go build -trimpath -o /sidecar .
RUN sed -i 's/\r$//' /src/notices.sh && CGO_ENABLED=0 sh /src/notices.sh > /THIRD-PARTY-NOTICES

FROM scratch
LABEL org.opencontainers.image.source="https://github.com/trydalv/Pillion" org.opencontainers.image.licenses="Apache-2.0"
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /sidecar /sidecar
COPY LICENSE /LICENSE
COPY --from=builder /THIRD-PARTY-NOTICES /THIRD-PARTY-NOTICES
USER 10001:10001
ENTRYPOINT ["/sidecar"]
CMD ["-require-cloud", "/etc/sidecar/sidecar.json"]
