FROM golang:1.25.0-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party/proxy-wasm-go-sdk/go.mod ./third_party/proxy-wasm-go-sdk/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /usage-worker ./cmd/usage-worker
FROM debian:bookworm-slim
COPY --from=build /usage-worker /usr/local/bin/usage-worker
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/usage-worker"]
