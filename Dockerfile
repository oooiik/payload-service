# syntax=docker/dockerfile:1

# Global build args: only those declared before the first FROM can be used in
# a FROM line (inside a stage an ARG is stage-scoped and a later FROM sees it
# as empty).
ARG GO_VERSION=1.26
ARG MIGRATE_VERSION=v4.19.1
ARG WIREMOCK_VERSION=3.13.1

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

# Migration image: the golang-migrate CLI with this repo's SQL baked in. The
# Helm pre-install/pre-upgrade hook runs it as a Job, where mounting the SQL
# from a ConfigMap is not an option — the chart lives in deploy/helm and
# Helm's .Files never reach outside the chart directory (docs/adr/0021).
# Same files, same image tag, same schema as `make migrate-up` in Compose.
FROM migrate/migrate:${MIGRATE_VERSION} AS prod-migrate
COPY migrations/*.sql /migrations/
# Numeric, so a runAsNonRoot pod can start without resolving a user name.
USER 65532:65532
# No default CMD: the DSN is a secret and exec-form CMD does not expand
# variables, so the caller (the Helm Job) always passes the full argument list.
ENTRYPOINT ["migrate"]

# Mock of the external processing service with its stubs baked in, for the
# same reason as prod-migrate: the mappings live under deploy/, outside the
# chart. Compose keeps bind-mounting them instead, so a stub edit still takes
# effect on `make up` without a rebuild.
FROM wiremock/wiremock:${WIREMOCK_VERSION} AS prod-wiremock
COPY deploy/wiremock/mappings /home/wiremock/mappings
