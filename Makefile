-include .env
export

# a plain shell never exports UID/GID (bash's UID is even read-only), so
# docker compose can't see them unless something computes and exports them first
UID  := $(shell id -u)
GID  := $(shell id -g)

# `?=`/an included-but-blank .env value both count as "already defined" to
# make, so use ifeq to treat blank the same as unset and fall back
ifeq ($(strip $(GOMODCACHE_HOST)),)
GOMODCACHE_HOST := $(HOME)/go/pkg/mod
endif
ifeq ($(strip $(GOCACHE_HOST)),)
GOCACHE_HOST := $(HOME)/.cache/go-build
endif

# every compose invocation from make resolves GOMODCACHE_HOST/GOCACHE_HOST to a
# real host path (just above), so it always wants the bind-mount side of
# compose's GO_CACHE_MOUNT_TYPE toggle, never the zero-config named-volume default.
GO_CACHE_MOUNT_TYPE := bind

COMPOSE_PROJECT_NAME ?= payload-service
VERSION              ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS              := -X github.com/oooiik/payload-service/internal/observability.Version=$(VERSION)

COMPOSE       := docker compose
COMPOSE_TOOLS := docker compose --profile tools
COMPOSE_OBS   := docker compose --profile observability

# Адрес коллектора, который получают api и worker под `make up-obs`.
# В .env он пустой намеренно: без поднятого коллектора экспортёр писал бы
# ошибку доставки каждые несколько секунд (docs/adr/0017).
OTEL_COLLECTOR_ENDPOINT ?= http://otel-collector:4317

.PHONY: help build run-api run-worker lint test test-integration test-e2e coverage \
        up up-obs down logs dev migrate-up migrate-down smoke docker-build helm-lint \
        openapi-validate cache-dirs

help: ## показать список целей
	@grep -hE '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# --- сборка и запуск на хосте ---

build: ## собрать оба бинаря в ./bin
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/api ./cmd/api
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/worker ./cmd/worker

run-api: ## запустить api на хосте
	go run -ldflags "$(LDFLAGS)" ./cmd/api

run-worker: ## запустить worker на хосте
	go run -ldflags "$(LDFLAGS)" ./cmd/worker

# --- тесты ---

test: ## unit-тесты
	go test ./... -race

test-integration: ## integration-тесты на реальных контейнерах (нужен docker)
	go test ./... -race -tags integration -count=1

# Пока в test/e2e нет ни одного теста, `go test` по этому шаблону завершается
# ошибкой «matched no packages». Цель ведёт себя как остальные незаполненные
# (smoke, helm-lint) — сообщает, в какой фазе появится, — и начинает реально
# запускать тесты сама, как только первый из них будет добавлен.
test-e2e: ## e2e-тесты через docker compose (появятся в фазе 10)
	@if [ -z "$$(find test/e2e -name '*_test.go' -print -quit 2>/dev/null)" ]; then \
		echo "test-e2e: появится в фазе 10 (test/e2e, тег e2e)"; \
	else \
		go test ./test/e2e/... -tags e2e -count=1 -timeout 15m; \
	fi

coverage: ## покрытие по internal/
	go test ./internal/... -coverprofile=coverage.out
	go tool cover -func=coverage.out | tail -1

# --- линтер (через docker, версия образа в .env) ---

lint: cache-dirs ## golangci-lint в контейнере
	$(COMPOSE_TOOLS) run --rm lint golangci-lint run

# --- окружение ---

cache-dirs:
	# create the host cache dirs as the invoking user first — otherwise Docker
	# auto-creates missing bind-mount sources as root on first `up`, and the
	# container's non-root uid can never write into them afterward
	@mkdir -p "$(GOMODCACHE_HOST)" "$(GOCACHE_HOST)"

dev: cache-dirs ## поднять api и worker с live-reload (air)
	$(COMPOSE) up --build api worker

up: cache-dirs ## поднять стек приложения в фоне
	$(COMPOSE) up -d --build

# Стек наблюдаемости поднимается отдельной целью: шесть контейнеров заметно
# нагружают машину, а повседневной разработке они не нужны (docs/adr/0017).
# Переменная-цель переопределяет пустое значение из .env, поэтому api и worker
# пересоздаются уже с адресом коллектора.
up-obs: OTEL_EXPORTER_OTLP_ENDPOINT := $(OTEL_COLLECTOR_ENDPOINT)
up-obs: cache-dirs ## поднять стек вместе с наблюдаемостью (Grafana, Jaeger, Prometheus, Loki)
	$(COMPOSE_OBS) up -d --build
	@echo
	@echo "  Grafana     http://localhost:$(or $(HOST_GRAFANA_PORT),3000)"
	@echo "  Jaeger      http://localhost:$(or $(HOST_JAEGER_PORT),16686)"
	@echo "  Prometheus  http://localhost:$(or $(HOST_PROMETHEUS_PORT),9090)"
	@echo "  Loki        http://localhost:$(or $(HOST_LOKI_PORT),3100)"
	@echo "  Alloy       http://localhost:$(or $(HOST_ALLOY_PORT),12345)"

down: ## остановить стек (включая наблюдаемость)
	$(COMPOSE_OBS) down

logs: ## логи всех сервисов
	$(COMPOSE) logs -f --tail=100

docker-build: ## собрать production-образы api и worker
	docker build --target prod-api   --build-arg VERSION=$(VERSION) -t $(COMPOSE_PROJECT_NAME)-api:$(VERSION) .
	docker build --target prod-worker --build-arg VERSION=$(VERSION) -t $(COMPOSE_PROJECT_NAME)-worker:$(VERSION) .

# --- миграции (через docker, версия образа в .env) ---

migrate-up: ## применить миграции
	$(COMPOSE_TOOLS) run --rm migrate -path=/migrations -database "$(POSTGRES_DSN)" up

migrate-down: ## откатить последнюю миграцию
	$(COMPOSE_TOOLS) run --rm migrate -path=/migrations -database "$(POSTGRES_DSN)" down 1

# --- цели, наполняемые в следующих фазах ---

smoke: ## smoke-тест поднятого стека (фаза 8)
	@echo "smoke: появится в фазе 8 (deploy/scripts/smoke.sh)"

helm-lint: ## проверка helm chart (фаза 9)
	@echo "helm-lint: появится в фазе 9 (deploy/helm/payload-service)"

openapi-validate: ## валидация docs/openapi.yaml (фаза 11)
	@echo "openapi-validate: появится в фазе 11 (docs/openapi.yaml)"
