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

# Prod-контур: тот же базовый файл плюс overlay, который подменяет api и
# worker на распределяемые образы в двух репликах за nginx и добавляет стек
# наблюдаемости (docs/adr/0018, docs/adr/0019, docs/adr/0020).
# `down` тоже идёт через него, чтобы снимать контейнеры любого контура.
COMPOSE_PROD := docker compose -f docker-compose.yml -f docker-compose.prod.yml

# Helm chart фазы 9. Имя релиза совпадает с именем чарта намеренно: иначе
# Helm склеивает их в payload-payload-service.
HELM_CHART   := deploy/helm/payload-service
HELM_RELEASE ?= payload-service

.PHONY: help build run-api run-worker lint test test-integration test-e2e coverage \
        up up-prod prod-urls down logs logs-prod dev \
        migrate-up migrate-down smoke docker-build \
        helm-lint helm-deps helm-template openapi-validate cache-dirs

help: ## показать список целей
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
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

# Стек поднимают сами тесты: пакет test/e2e собирает контур из
# docker-compose.yml + docker-compose.e2e.yml под своим именем проекта и на
# своих портах, поэтому цель работает и на чистой машине, и рядом с уже
# поднятым `make up` (docs/adr/0022). cache-dirs — по той же причине, что и у
# `up`: контур собирает dev-образ с хостовыми Go-кэшами.
test-e2e: cache-dirs ## e2e-тесты: 10 сценариев раздела 12 на своём compose-контуре
	go test ./test/e2e/... -tags e2e -count=1 -timeout 30m -v

# Порог 70% — из раздела 12 System Design. Тег integration и -coverpkg здесь
# обязательны: без них в профиль не попадают ни тесты на реальных контейнерах,
# ни код, который вызывается только из них.
COVERAGE_MIN ?= 70

coverage: ## покрытие по internal/ с проверкой порога (нужен docker)
	go test ./... -tags integration -count=1 \
		-coverpkg=./internal/... -coverprofile=coverage.out
	@go tool cover -func=coverage.out | tail -1
	@total=$$(go tool cover -func=coverage.out | tail -1 | awk '{print $$3}' | tr -d '%'); \
	awk -v total="$$total" -v min="$(COVERAGE_MIN)" 'BEGIN { \
		if (total + 0 < min + 0) { printf "coverage %.1f%% ниже порога %s%%\n", total, min; exit 1 } \
		printf "coverage %.1f%% — порог %s%% пройден\n", total, min }'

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

# Dev-контур: только приложение и его инфраструктура, семь контейнеров.
# Наблюдаемости здесь нет намеренно — она в prod-контуре (docs/adr/0020).
up: cache-dirs ## поднять dev-контур в фоне (api и worker под air, без наблюдаемости)
	$(COMPOSE) up -d --build

# Prod-контур: distroless-образы, по две реплики api и worker, единственный
# вход — nginx на тех же портах, что публикует dev-контур, плюс весь стек
# наблюдаемости. Оба контура делят инфраструктуру и имя проекта, поэтому
# `up-prod` пересоздаёт api и worker, если до этого был поднят `up`
# (docs/adr/0018, docs/adr/0020).
up-prod: ## поднять prod-контур: 2 реплики api и worker за nginx + наблюдаемость
	$(COMPOSE_PROD) up -d --build
	@$(MAKE) --no-print-directory prod-urls

prod-urls:
	@echo
	@echo "  API (nginx)      http://localhost:$(or $(HOST_API_PORT),8080)"
	@echo "  worker /metrics  http://localhost:$(or $(HOST_WORKER_PORT),8081)/metrics"
	@echo "  реплики          api=$(or $(API_REPLICAS),2) worker=$(or $(WORKER_REPLICAS),2)"
	@echo
	@echo "  Grafana     http://localhost:$(or $(HOST_GRAFANA_PORT),3000)"
	@echo "  Jaeger      http://localhost:$(or $(HOST_JAEGER_PORT),16686)"
	@echo "  Prometheus  http://localhost:$(or $(HOST_PROMETHEUS_PORT),9090)"
	@echo "  Loki        http://localhost:$(or $(HOST_LOKI_PORT),3100)"
	@echo "  Alloy       http://localhost:$(or $(HOST_ALLOY_PORT),12345)"

down: ## остановить стек (любой контур)
	$(COMPOSE_PROD) down

logs: ## логи всех сервисов
	$(COMPOSE) logs -f --tail=100

logs-prod: ## логи prod-контура (все реплики и nginx)
	$(COMPOSE_PROD) logs -f --tail=100

docker-build: ## собрать production-образы api, worker, migrate и wiremock
	docker build --target prod-api   --build-arg VERSION=$(VERSION) -t $(COMPOSE_PROJECT_NAME)-api:$(VERSION) .
	docker build --target prod-worker --build-arg VERSION=$(VERSION) -t $(COMPOSE_PROJECT_NAME)-worker:$(VERSION) .
	# Образы для Helm: миграции и мок обработчика несут свои данные внутри —
	# в k8s bind-mount'ов из compose нет (docs/adr/0021).
	# Версии базовых образов берутся из .env — те же, что использует compose,
	# иначе мок и мигратор в k8s разъехались бы с локальным стендом.
	docker build --target prod-migrate  --build-arg MIGRATE_VERSION=$(MIGRATE_VERSION) \
		-t $(COMPOSE_PROJECT_NAME)-migrate:$(VERSION) .
	docker build --target prod-wiremock --build-arg WIREMOCK_VERSION=$(WIREMOCK_VERSION) \
		-t $(COMPOSE_PROJECT_NAME)-wiremock:$(VERSION) .

# --- миграции (через docker, версия образа в .env) ---

migrate-up: ## применить миграции
	$(COMPOSE_TOOLS) run --rm migrate -path=/migrations -database "$(POSTGRES_DSN)" up

migrate-down: ## откатить последнюю миграцию
	$(COMPOSE_TOOLS) run --rm migrate -path=/migrations -database "$(POSTGRES_DSN)" down 1

# --- проверка поднятого стенда ---

# Один и тот же скрипт проверяет оба контура: порты у них совпадают, разница
# только в том, стоит ли за ними nginx.
smoke: ## smoke-тест поднятого стенда: upload → succeeded → /metrics
	bash deploy/scripts/smoke.sh

# --- цели, наполняемые в следующих фазах ---

helm-lint: helm-deps ## проверить helm chart на dev- и prod-значениях
	helm lint $(HELM_CHART)
	helm lint $(HELM_CHART) -f $(HELM_CHART)/values-prod.yaml

helm-deps: ## скачать subchart'ы (postgresql, minio, nats) в charts/
	# build ставит ровно то, что записано в Chart.lock; update меняет сам lock
	# и потому нужен только когда lock'а ещё нет или зависимости менялись.
	@helm dependency build $(HELM_CHART) || helm dependency update $(HELM_CHART)

helm-template: helm-deps ## отрендерить манифесты обоих контуров в stdout
	helm template $(HELM_RELEASE) $(HELM_CHART)
	helm template $(HELM_RELEASE) $(HELM_CHART) -f $(HELM_CHART)/values-prod.yaml

openapi-validate: ## валидация docs/openapi.yaml (фаза 11)
	@echo "openapi-validate: появится в фазе 11 (docs/openapi.yaml)"
