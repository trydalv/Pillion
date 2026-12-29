FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e
WORKDIR /src/engine
COPY contract/go/ /src/contract/go/
COPY engine/go.mod engine/go.sum ./
RUN go mod download
COPY engine/ ./
RUN go vet ./... && go build -o /sidecar . && go test -race -run '^$' ./...
CMD ["sh","-ec","go test -race -count=1 -timeout=150s -v ./..."]
