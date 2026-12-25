# Keep the Go version in sync with .go-version.
FROM --platform=$BUILDPLATFORM golang:1.24.6-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags='-s -w' -o /out/cdc ./cmd/cdc

# Static distroless includes CA certificates and has no shell.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/cdc /usr/local/bin/cdc
USER 65532:65532
# Exec form makes cdc PID 1, so it receives container signals directly.
ENTRYPOINT ["/usr/local/bin/cdc"]
CMD ["run", "--config", "/etc/cdconnector/config.yaml"]
