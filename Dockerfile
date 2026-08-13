# syntax=docker/dockerfile:1

ARG GO_VERSION=1.26

FROM golang:${GO_VERSION}-alpine AS base
RUN apk add --no-cache ca-certificates
WORKDIR /app

# dev: no COPY of source or go.mod — source arrives via bind mount, modules/build
# output arrive via the host-shared GOMODCACHE/GOCACHE bind mounts (see compose).
# One image serves both services; compose picks the air config per service.
FROM base AS dev
RUN go install github.com/air-verse/air@latest
RUN mkdir -p /home/dev/go/pkg/mod /home/dev/.cache/go-build \
    && chmod -R 0777 /home/dev
ENV HOME=/home/dev \
    GOMODCACHE=/home/dev/go/pkg/mod \
    GOCACHE=/home/dev/.cache/go-build
EXPOSE 8080 8081
CMD ["air", "-c", ".air.api.toml"]

# test/builder: fully self-contained, no host mount — speed comes from BuildKit
# cache mounts on the module-download/test/build steps instead of a shared layer.
FROM base AS test
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go test ./... -v
CMD ["echo", "tests already ran during build"]

# builder produces both binaries in one pass: they share the module graph, so
# splitting them into two stages would only duplicate the download and compile
# of the common packages.
FROM base AS builder
ARG VERSION=dev
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath \
      -ldflags="-s -w -X github.com/oooiik/payload-service/internal/observability.Version=${VERSION}" \
      -o /out/ ./cmd/api ./cmd/worker

FROM gcr.io/distroless/static-debian12:nonroot AS prod-api
COPY --from=builder /out/api /api
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/api"]

FROM gcr.io/distroless/static-debian12:nonroot AS prod-worker
COPY --from=builder /out/worker /worker
USER nonroot:nonroot
EXPOSE 8081
ENTRYPOINT ["/worker"]
