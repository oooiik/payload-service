# TODO — план реализации Payload Processing Service

> Спецификация: `SYSTEM_DESIGN.md`. Правила работы: `CLAUDE.md`.
> Выполнять **строго по фазам**. После каждой фазы: `make lint && make test`,
> затем отдельный коммит. Не переходить к следующей фазе, пока текущая не зелёная.

---

## Фаза 0. Каркас проекта

- [x] `go mod init github.com/<owner>/payload-service`, Go 1.23+
- [x] Создать структуру каталогов по разделу 14 System Design
      (Dockerfile и compose оставлены в корне — см. `docs/adr/0010-*`)
- [x] `.gitignore`, `.env.example`, `.golangci.yml` (enable: govet, staticcheck, errcheck, gosec, revive, ineffassign, bodyclose, contextcheck)
- [x] `Makefile` с целями: `build`, `run-api`, `run-worker`, `lint`, `test`, `test-integration`, `test-e2e`, `up`, `down`, `logs`, `migrate-up`, `migrate-down`, `smoke`, `docker-build`, `helm-lint`, `openapi-validate`
- [x] `internal/config` — парсинг env (`caarlos0/env` или ручной), валидация обязательных полей, fail-fast, unit-тесты
- [x] `internal/observability/logger.go` — `log/slog` JSON handler, поля `service`, `version`, автоинъекция `trace_id`/`span_id` из контекста

**Готово когда:** `make build` собирает оба бинаря, `make lint` чистый.

> ✅ **ФАЗА ЗАВЕРШЕНА** (13.08.2026). `make build` → `bin/api` + `bin/worker`;
> `make lint` → 0 issues; `make test -race` → зелёный; `make dev` поднимает оба
> сервиса, `/healthz` на `:8080` и `:8081` отвечают 200, в логах JSON с полями
> `service` / `version` / `trace_id`.
> Отклонение от раздела 14 System Design (Dockerfile и compose в корне)
> зафиксировано в `docs/adr/0010-dockerfile-and-compose-in-repo-root.md`.

---

## Фаза 1. Доменный слой и БД

- [x] `internal/domain`: типы `Job`, `JobStatus`, `PayloadType`, машина переходов `CanTransition(from, to) bool`
- [x] Доменные ошибки: `ErrNotFound`, `ErrValidation`, `ErrPayloadTooLarge`, `ErrUnsupportedMedia`, `ErrRetryable`, `ErrNonRetryable`, `ErrDuplicateIdempotencyKey`
      (плюс `ErrInvalidTransition` — её возвращает репозиторий при проигранной гонке)
- [x] Миграции `migrations/000001_init.*.sql` — enum-типы, таблица `jobs`, индексы, CHECK-констрейнт (SQL из раздела 5.1)
- [x] Миграции `migrations/000002_job_events.*.sql`
- [x] `internal/repository/postgres` — GORM-модели, `JobRepository` с методами: `Create`, `GetByID`, `GetByIdempotencyKey`, `List(filter, cursor, limit)`, `UpdateStatus`, `MarkProcessing`, `MarkSucceeded`, `MarkFailed`, `MarkDeadLetter`, `AppendEvent`
      (плюс `MarkQueued`, `MarkQueuedForRetry` под `POST /jobs/{id}/retry` и `ListEvents`)
- [x] `UpdateStatus` использует optimistic-проверку текущего статуса (`WHERE status = ?`) — защита от гонок между воркерами
- [x] Настройка connection pool из конфига
- [x] Integration-тесты репозитория на **testcontainers-go** (реальный PostgreSQL)

**Готово когда:** миграции применяются и откатываются, integration-тесты репозитория зелёные.

> ✅ **ФАЗА ЗАВЕРШЕНА** (13.08.2026). `make test` и `make test-integration` зелёные
> (3 прогона подряд без флейков), `make lint` → 0 issues, покрытие `internal/` — 81.2%.
> Миграции применяются и откатываются циклом up → down → up на живом PostgreSQL 16.
> `migrations/embed.go` применяет те же `*.sql` из Go — для тестов и как основа
> для миграционного job'а; `make migrate-up` через CLI остаётся без изменений.
> Переходы статусов защищены дважды: `SELECT ... FOR UPDATE` + `CanTransition`
> в Go и `WHERE status IN (...)` в SQL; запись в `job_events` — в той же транзакции.
> `.golangci.yml` теперь линтит и файлы под тегами `integration` / `e2e`.

---

## Фаза 2. Объектное хранилище

- [x] `internal/objectstore` — интерфейс `Store` (`Put`, `Presign`, `Stat`, `Delete`, `EnsureBucket`)
      (плюс `Ping` под будущий `/readyz` и `RedactPresigned` под инвариант №10)
- [x] Реализация на `minio-go/v7`
- [x] `Put` — **потоковая** запись из `io.Reader` без буферизации всего файла в памяти
      (`S3_PART_SIZE` + `NumThreads: 1` задают потолок памяти на один аплоад)
- [x] Подсчёт SHA-256 на лету через `io.TeeReader` во время загрузки
- [x] Генерация `object_key` на сервере: `payloads/YYYY/MM/DD/{uuid}{ext}` — исходное имя файла в путь не попадает
      (расширение выводится из detected MIME, имя файла в сигнатуре отсутствует)
- [x] `EnsureBucket` на старте (idempotent)
- [x] Integration-тесты на testcontainers (MinIO)
- [x] `S3_PUBLIC_ENDPOINT` — presigned URL подписывается на публичный хост,
      иначе `302` из `GET /jobs/{id}/download` не открывается вне docker-сети

**Готово когда:** файл на 100 MB загружается со стабильным потреблением памяти (проверить в тесте).

> ✅ **ФАЗА ЗАВЕРШЕНА** (13.08.2026). `make lint` → 0 issues, `make test` и
> `make test-integration` зелёные (3 прогона подряд без флейков), покрытие
> `internal/` — 78.4%. Загрузка 100 MiB при `S3_PART_SIZE=5 MiB` даёт прирост
> пика кучи 12 MiB — потоковость подтверждена замером, а не на слово.
> Новые переменные окружения сверх раздела 13: `S3_PUBLIC_ENDPOINT`
> (хост для presigned URL), `S3_PART_SIZE` (потолок памяти на аплоад) и
> `S3_REGION` — без явного региона `Presign` делает сетевой
> `GetBucketLocation` по тому самому публичному адресу, которого может не
> быть видно из пода.

---

## Фаза 3. Очередь NATS JetStream

- [x] `internal/queue/nats` — `EnsureStreams()`: создание `PAYLOADS` (WorkQueue, File) и `PAYLOADS_DLQ` по параметрам из раздела 7.1
      (операция идемпотентна, как `EnsureBucket`; вызывают её оба сервиса на
      старте — сами вызовы появятся вместе со сборкой зависимостей в
      `cmd/api/main.go` (фаза 4) и `cmd/worker/main.go` (фаза 6))
- [x] `Publisher.Publish(ctx, msg)` — субъект `payloads.process.{type}`, заголовок `Nats-Msg-Id = job_id` (дедупликация), инъекция `traceparent` через `propagation.TraceContext`
      (для retry ключ — `job_id:{attempt}`, см. `docs/adr/0011-*`)
- [x] `Publisher.PublishDLQ(ctx, msg)` — стрим `PAYLOADS_DLQ`, тело: исходное сообщение + причина + число попыток + `trace_id`
- [x] `Consumer` — pull-подписка, durable, `MaxAckPending`, конкурентная обработка (`WORKER_CONCURRENCY` горутин)
      (`Consume()` + семафор; `WORKER_FETCH_BATCH` → `PullMaxMessages`)
- [x] Извлечение trace-контекста из заголовков сообщения на стороне консьюмера
- [x] Helper'ы: `Ack`, `NakWithDelay(backoff[attempt])`, `Term`, `InProgress` (heartbeat каждые `NATS_HEARTBEAT_INTERVAL`)
- [x] Reconnect-хендлеры с логированием, `MaxReconnects: -1`
- [x] Graceful shutdown консьюмера: `Drain()` → дождаться in-flight → отмена по дедлайну
- [x] Integration-тесты на testcontainers (NATS): publish → consume → ack; проверка redelivery после NAK

**Готово когда:** тест подтверждает сквозную передачу trace_id через сообщение.

> ✅ **ФАЗА ЗАВЕРШЕНА** (13.08.2026). `make lint` → 0 issues, `make test` и
> `make test-integration` зелёные (3 прогона подряд без флейков), покрытие
> `internal/` — 78.9%. `TestTraceContextSurvivesTheQueue` подтверждает критерий
> фазы: `trace_id` и `span_id`, поставленные при публикации, приходят воркеру
> из заголовков сообщения — трейс между api и worker не рвётся.
>
> Ключевая находка фазы, зафиксированная тестом на живом сервере: **при
> непустом `BackOff` JetStream перезаписывает `ack_wait` первым элементом
> таблицы**. На значениях раздела 7.1 фактическое ack-окно — 5s, а не 120s.
> Отсюда `NATS_HEARTBEAT_INTERVAL=2s` (было 30s), валидация heartbeat против
> `EffectiveAckWait()` и требование к фазе 6: **heartbeat запускать на каждой
> задаче, а не только на видео**.
>
> Новые переменные окружения сверх раздела 13 (`NATS_SUBJECT_PREFIX`,
> `NATS_STREAM_REPLICAS`, `NATS_STREAM_MAX_AGE`, `NATS_DLQ_MAX_AGE`,
> `NATS_DEDUP_WINDOW`, `NATS_MAX_ACK_PENDING`, `NATS_BACKOFF`,
> `NATS_HEARTBEAT_INTERVAL`, `NATS_CONNECT_TIMEOUT`, `NATS_RECONNECT_WAIT`)
> и схема ключа дедупликации обоснованы в
> `docs/adr/0011-nats-parameters-and-dedup-key.md`.

---

## Фаза 4. REST API

- [x] `internal/httpapi/router.go` — Gin, регистрация middleware в порядке: recovery → request_id → otelgin → logging → metrics → maxbody → ratelimit → cors
      (`errors` вставлен между metrics и cors: logging и metrics должны видеть
      итоговый статус, а maxbody и ratelimit висят на группе `/api/v1`, чтобы
      probes и `/metrics` не троттлились клиентским трафиком; сразу после
      otelgin добавлен `CaptureTrace` — otelgin откатывает контекст запроса
      при раскрутке паники, и ответ 500 уходил бы без `trace_id`)
- [x] `middleware/maxbody.go` — `http.MaxBytesReader` с лимитом `MAX_UPLOAD_BYTES`
      (плюс ранний отказ по `Content-Length` и `TranslateBodyError` — без неё
      обрыв по лимиту внутри аплоада приходил бы клиенту как 500)
- [x] `middleware/ratelimit.go` — token bucket per IP, отдельный лимит для `POST /jobs`, заголовки `Retry-After` / `X-RateLimit-*`
      (+ вытеснение простаивающих бакетов по `RATE_LIMIT_IDLE_TTL`)
- [x] `middleware/errors.go` — единый обработчик, формат **RFC 9457 Problem Details**, `trace_id` в теле и в `X-Trace-Id`
- [x] `handler/jobs.go: Create` — поддержка **обоих** content-type:
  - [x] `application/json` → только текст
  - [x] `multipart/form-data` → через `Request.MultipartReader()` (**потоково**, не `c.FormFile`)
- [x] Валидация: размер, whitelist MIME, детекция типа по magic bytes (`http.DetectContentType` по первым 512 байтам) со сверкой с заявленным content-type
      (правило сверки — по группе whitelist, таблица в `docs/adr/0012-*`)
- [x] Обработка `Idempotency-Key`: при конфликте UNIQUE — вернуть существующую задачу с `200` вместо `202`
- [x] `internal/service/job_service.go` — оркестрация: validate → upload в S3 → insert в БД → publish в NATS
- [x] **Компенсация:** если publish упал после insert — пометить задачу `failed` с понятной ошибкой; если insert упал после upload — удалить объект из S3
      (переход `queued → failed` добавлен в машину состояний — `docs/adr/0013-*`)
- [x] `handler/jobs.go`: `GetByID`, `List` (курсорная пагинация по `created_at,id`; фильтры `status`, `type`), `Download` (302 на presigned URL), `Retry`
- [x] `handler/health.go` — `/healthz`; `/readyz` с параллельной проверкой PG + MinIO + NATS, таймаут 2s, детализация по зависимостям
- [x] `/metrics` — Prometheus handler
- [x] Graceful shutdown: SIGTERM → readyz=503 → пауза `SHUTDOWN_DELAY` → `Server.Shutdown`
- [x] `cmd/api/main.go` — сборка зависимостей, старт, обработка сигналов
- [x] Unit-тесты хендлеров (`httptest`) на все коды ответов: 202, 200, 400, 404, 413, 415, 422, 429
- [x] `docker-compose.yml` — postgres, minio + createbuckets, nats и прогон миграций
      (перенесено из фазы 8: без них критерий фазы нечем проверить)

**Готово когда:** `curl` создаёт задачу и получает её по ID; все коды ошибок покрыты тестами.

> ✅ **ФАЗА ЗАВЕРШЕНА** (13.08.2026). `make lint` → 0 issues, `make test -race`
> и `make test-integration` зелёные. `make up` поднимает postgres, minio, nats,
> прогоняет миграции и стартует api; на живом стенде проверено:
> `POST /api/v1/jobs` (JSON → 202, повтор с тем же `Idempotency-Key` → 200 и
> тот же `job_id`), multipart с текстом **после** файла, `GET /jobs/{id}`
> (+`Retry-After: 2` для незавершённой), `GET /jobs` с курсором и фильтрами,
> `GET /jobs/{id}/download` → 302 на presigned URL, по которому файл
> скачивается с хоста побайтово идентичным, `POST /jobs/{id}/retry` → 409 для
> задачи в `queued`. Коды ошибок вживую: 400, 409, 413, 415, 422, 429 — все
> в формате Problem Details с `trace_id` в теле и в `X-Trace-Id`.
> Graceful shutdown проверен на бинаре: SIGTERM → `/readyz` 503 при живом
> `/healthz` → пауза → `Server.Shutdown`.
>
> Телеметрия подключена частично и осознанно: `otelgin` + HTTP RED-метрики +
> `TracerProvider` **без экспортёра**. Без установленного провайдера `trace_id`
> в ответах был бы пустым, то есть инвариант №5 нарушен уже сейчас; OTLP,
> бизнес-метрики и инструментация GORM/`otelhttp` остаются фазе 7.
>
> Тринадцать новых переменных окружения сверх раздела 13 (`SHUTDOWN_DELAY`,
> `READYZ_TIMEOUT`, `POLL_RETRY_AFTER`, `PROBLEM_BASE_URL`, `CORS_*`,
> `RATE_LIMIT_CREATE_*`, `RATE_LIMIT_IDLE_TTL`, `LIST_*_LIMIT`) и правило
> детекции MIME обоснованы в
> `docs/adr/0012-http-layer-configuration-and-mime-detection.md`;
> переход `queued → failed` — в `docs/adr/0013-queued-to-failed-transition.md`.

---

## Фаза 5. Мок внешнего сервиса (WireMock)

- [x] `deploy/wiremock/mappings/` — маппинги по разделу 8:
  - [x] `process-text.json`, `process-image.json`, `process-document.json`, `process-video.json` — матчинг по `matchesJsonPath` на поле `type`, `delayDistribution` типа `lognormal`, `response-template` transformer
        (параметры `median`/`sigma` подобраны под диапазоны 8.2 — таблица в `docs/adr/0014-*`)
  - [x] `scenario-fail.json` (priority 1) — заголовок `X-Mock-Scenario: fail` → 503
  - [x] `scenario-timeout.json` (priority 1) — `timeout` → 200 с `fixedDelay: 60000`
  - [x] `scenario-slow.json` (priority 1) — `slow` → 200 с `fixedDelay: 15000`
  - [x] `scenario-reject.json` (priority 1) — `reject` → 422 (non-retryable)
- [x] `internal/processor` — HTTP-реализация на `otelhttp`
      (интерфейс `Processor` объявит потребитель — `internal/worker` в фазе 6, как
      `JobRepository` в `internal/service`; обоснование — `docs/adr/0014-*`)
- [x] Таймаут `PROCESSOR_TIMEOUT`, ограничение размера тела ответа, connection pooling
      (`PROCESSOR_MAX_RESPONSE_BYTES` и `PROCESSOR_MAX_IDLE_CONNS_PER_HOST` — новые переменные)
- [x] Классификатор ошибок: 5xx / timeout / network / 429 → `ErrRetryable`; 4xx (кроме 429) → `ErrNonRetryable`
      (плюс невалидный JSON и тело сверх лимита → `ErrNonRetryable`, отмена контекста → `ErrRetryable`)
- [x] Инъекция `X-Mock-Scenario` на основе `MOCK_*_RATE` (при всех rate=0 поведение полностью детерминированное)
      (один бросок, кумулятивные интервалы; `MOCK_REJECT_RATE` — новая переменная, дефолт 0)
- [x] Mock-реализация `Processor` для unit-тестов воркера
      (`internal/processor/processortest` — отдельный пакет, не линкуется в прод-бинарь)
- [x] Сервис `wiremock` в `docker-compose.yml` — перенесено из фазы 8: без него
      критерий фазы нечем проверить

**Готово когда:** `curl -X POST wiremock:8080/process -d '{"type":"image"}'` возвращает ожидаемый JSON с задержкой.

> ✅ **ФАЗА ЗАВЕРШЕНА** (14.08.2026). `make lint` → 0 issues, `make test -race` и
> `make test-integration` зелёные (3 прогона подряд без флейков), покрытие
> `internal/` — 83.6% (`-coverpkg=./internal/...` с тегом `integration`).
> `make up` поднимает стек вместе с моком; на нём проверены все четыре типа
> payload (`text` 0.31 s, `image` 0.44 s, `document` 1.70 s, `video` 4.54 s —
> внутри диапазонов 8.2) и все четыре сценария: `fail` → 503, `reject` → 422,
> `slow` → 200 за 15.0 s, `timeout` → 200 за 60.0 s.
>
> Находка фазы: **testcontainers копирует каталог в родителя указанного пути**,
> сохраняя его собственное имя, поэтому `ContainerFilePath` должен быть уже
> `/home/wiremock/mappings`, а не `/home/wiremock`. При ошибке WireMock
> стартует без единого стаба и отвечает 404 на всё. Интеграционный тест
> на реальном контейнере (`wiremock_integration_test.go`) ловит и это, и любую
> опечатку в JSON — до фазы 10 маппинги иначе никем не проверяются.
>
> Три новые переменные сверх раздела 13 (`MOCK_REJECT_RATE`,
> `PROCESSOR_MAX_RESPONSE_BYTES`, `PROCESSOR_MAX_IDLE_CONNS_PER_HOST`), схема
> розыгрыша сценариев одним броском, таблица классификации ошибок и отсутствие
> интерфейса `Processor` в пакете реализации обоснованы в
> `docs/adr/0014-processor-client-and-mock-scenarios.md`.

---

## Фаза 6. Воркер

- [x] `internal/worker/handler.go` — обработка одного сообщения:
  1. [x] извлечь trace-контекст из заголовков, открыть span `job.process`
  2. [x] загрузить задачу из БД; **если статус уже `succeeded` — Ack и выход** (идемпотентность при at-least-once)
        (то же для `failed` / `dead_letter` — терминальная задача не переобрабатывается)
  3. [x] `MarkProcessing`, `attempts++`, записать `job_event`
        (перезабор из `processing` — задача, брошенная упавшим воркером, см. `docs/adr/0015-*`)
  4. [x] получить presigned URL (для файловых payload)
        (перед этим `Stat`: отсутствующий объект → `ErrNonRetryable`, как требует раздел 4.2)
  5. [x] вызвать `Processor.Process` с heartbeat `Delivery.Heartbeat()` — **на каждой
     задаче**, не только на видео: фактическое ack-окно 5s, см. `docs/adr/0011-*`
  6. [x] успех → `MarkSucceeded` + result в JSONB → Ack
- [x] Ветка ошибок:
  - [x] `ErrRetryable` и `attempt < max_deliver` → `MarkQueued` + `NakWithDelay(backoff[attempt])`
  - [x] `ErrRetryable` и `attempt >= max_deliver` → `MarkDeadLetter` + publish в `PAYLOADS_DLQ` + `Term`
  - [x] `ErrNonRetryable` → `MarkFailed` + `Term` (**без** retry)
  - [x] отмена контекста по дедлайну остановки → `MarkQueued` + `Nak` без задержки
        (это не отказ процессора, а наша остановка — `docs/adr/0015-*`)
- [x] Backoff-таблица из конфига: `5s, 15s, 60s, 300s`
- [x] Panic recovery внутри обработчика — паника одного сообщения не роняет воркер
- [x] Отдельный HTTP-сервер на `:8081` только для `/healthz`, `/readyz`, `/metrics`
      (`httpapi.NewProbeRouter` переиспользует `handler.Health` — одна и та же
      логика readiness в обоих бинарях; бизнес-метрики остаются фазе 7)
- [x] Graceful shutdown: остановить fetch, дообработать текущие (до 45s), `Drain()`
      (`WORKER_DRAIN_TIMEOUT` — новая переменная, `docs/adr/0015-*`)
- [x] `cmd/worker/main.go`
- [x] Unit-тесты на все ветки retry/DLQ/non-retryable с mock-процессором

**Готово когда:** при `MOCK_FAILURE_RATE=1.0` задача проходит ровно 5 попыток и уходит в `dead_letter`.

> ✅ **ФАЗА ЗАВЕРШЕНА** (14.08.2026). `make lint` → 0 issues, `make test -race`
> зелёный (3 прогона подряд без флейков), покрытие `internal/` — 84.5%
> (`-coverpkg=./internal/...` с тегом `integration`).
>
> Критерий фазы проверен на живом стенде, а не в тесте: воркер с
> `MOCK_FAILURE_RATE=1.0` провёл задачу через попытки 1→5 с задержками ровно
> `5s → 15s → 60s → 300s` (из лога `retry_in`), затем `dead_letter` с причиной
> в `last_error`; `PAYLOADS` опустел (Term), в `PAYLOADS_DLQ` — ровно одно
> сообщение. Отдельно проверено на стенде: heartbeat держит доставку живой на
> задаче в 15.0 s при фактическом ack-окне 5 s (attempt остался 1) и
> graceful shutdown на собранном бинаре — SIGTERM → `readyz` 503 → пауза 5 s →
> дообработка задачи в полёте (15.0 s) → «consumer stopped, all in-flight
> messages finished» → «worker stopped».
>
> Решения фазы, вынесенные в `docs/adr/0015-worker-execution-model.md`:
> переход `processing → processing` (без него недостижим e2e-сценарий №9
> раздела 12 — задача, брошенная упавшим воркером, висит вечно),
> интерфейс `worker.Delivery` + адаптер над `natsqueue.Delivery`,
> `WORKER_DRAIN_TIMEOUT=45s` (новая переменная сверх раздела 13),
> `Stat` перед `Presign`, `Term` при неудачной публикации в DLQ и
> `Nak` без задержки при отмене по дедлайну остановки.
>
> Замеченное, но не тронутое: в dev-стенде `air` убивает воркер через
> `kill_delay = "2s"`, поэтому под `make dev` / `make up` полный graceful
> shutdown не доигрывается (в прод-образе `air` нет). Лечится поднятием
> `kill_delay` в `.air.worker.toml` ценой более медленного live-reload.

---

## Фаза 7. Наблюдаемость

- [x] `internal/observability/otel.go` — инициализация TracerProvider и MeterProvider, OTLP gRPC экспортёр, resource-атрибуты (`service.name`, `service.version`, `deployment.environment`), graceful shutdown провайдеров
      (тип `Telemetry` владеет обоими провайдерами и registry; метрики уходят
      не по OTLP, а скрейпом с `/metrics` — `docs/adr/0016-*`)
- [x] Подключить инструментацию: `otelgin`, GORM otel-плагин, `otelhttp` для процессора и MinIO
      (GORM — `uptrace/opentelemetry-go-extra/otelgorm`; плюс собственные спаны
      `validate.payload`, `objectstore.*`, `queue.publish`)
- [x] `internal/observability/metrics.go` — регистрация **всех** метрик из раздела 9.3 (HTTP RED, бизнес, инфраструктурные)
      (на OTel Meter API; имена и лейблы сверяются с 9.3 тестом
      `TestExposedMetricNamesMatchTheDesign` на реальном скрейпе)
- [x] Экспорт `queue_pending_messages` — периодический опрос `ConsumerInfo().NumPending` (раз в 15s)
      (`worker.DepthWatcher`, интервал — `QUEUE_DEPTH_INTERVAL`)
- [x] Инъекция `trace_id` / `span_id` в каждую лог-запись через slog handler
      (сделано ещё в фазе 0; здесь проверено сквозь весь путь)
- [x] `deploy/observability/otel-collector-config.yaml` — receivers: otlp; exporters: otlp/jaeger, prometheus; processors: batch, memory_limiter
- [x] `prometheus.yml` — scrape api, worker, otel-collector
- [x] `loki-config.yaml` — конфигурация Loki (single binary, filesystem storage для dev)
- [x] `deploy/observability/alloy/config.alloy` — **Grafana Alloy** как сборщик логов
  > ⚠️ **Не использовать Promtail** — он достиг end-of-life 2 марта 2026,
  > обновления и патчи безопасности для него больше не выходят.
  > Grafana Alloy (`grafana/alloy:latest`) — официальная замена.
    - [x] `discovery.docker` + `discovery.relabel` — обнаружение контейнеров, лейблы `service`, `container`
          (плюс `keep` по имени compose-проекта: сокет показывает все контейнеры машины)
    - [x] `loki.source.docker` — чтение логов контейнеров
    - [x] `loki.process` со `stage.json` — распарсить JSON-лог, вынести `trace_id`, `level`, `service` в лейблы
          (`service` берётся из самого лога — `payload-api`, а не имя compose-сервиса `api`:
          так он совпадает с `service.name` в Jaeger и лейблом `service` в Prometheus)
    - [x] `loki.write` → Loki endpoint
    - [x] **Не** выносить `job_id` в лейблы Loki (высокая кардинальность убивает индекс)
    - [x] Alloy UI на `:12345` — удобно для отладки конвейера
- [x] Grafana provisioning: datasources (Prometheus, Loki, Jaeger) + `derivedFields` в Loki для перехода в Jaeger по `trace_id`
      (плюс обратный переход `tracesToLogsV2` из Jaeger в Loki)
- [x] 4 дашборда в JSON (раздел 9.5): API Overview, Processing Pipeline, External Processor, Runtime & Infra

**Готово когда:** один запрос виден как **сквозной трейс** в Jaeger (api → NATS → worker → wiremock), и по его `trace_id` находятся логи в Loki.

> ✅ **ФАЗА ЗАВЕРШЕНА** (14.08.2026). `make lint` → 0 issues, `make test -race`
> зелёный. Критерий фазы проверен на живом стенде: запрос
> `POST /api/v1/jobs` с `trace_id=3244d631…` дал в Jaeger **один трейс из 12
> спанов** — `POST /api/v1/jobs` → `gorm.Create` → `queue.publish` →
> `job.process` (worker) → четыре `gorm.*` → `HTTP POST` в WireMock; по тому же
> `trace_id` в Loki находятся обе стороны: `job accepted` от `payload-api` и
> `job processed` от `payload-worker`.
>
> Все 16 метрик раздела 9.3 подтверждены данными на стенде, включая
> `queue_redelivered_total=2` и `dlq_messages_total=1` (воркер с
> `MOCK_FAILURE_RATE=1.0` и укороченным backoff). Все 24 панели четырёх
> дашбордов возвращают серии — проверено прогоном каждого PromQL через
> Prometheus API.
>
> Повторно проверено **на чистой машине** (`down -v` → `make up-obs`): задача
> при штатном `MOCK_FAILURE_RATE=0.10` дважды получила 503 и прошла с третьей
> попытки — в Jaeger это **один трейс из 30 спанов** с тремя `job.process`
> (трейс переживает повторные доставки, потому что едет в заголовках
> сообщения), а в Loki по тому же `trace_id` лежат и `INFO job processed`, и
> оба `WARN job failed, scheduling a retry`.
>
> Решения фазы: **метрики идут скрейпом с `/metrics`, а не по OTLP через
> коллектор** (`docs/adr/0016-metrics-pipeline-and-instrumentation.md`), и
> **стек наблюдаемости живёт в compose-профиле `observability`**, поднимается
> `make up-obs` (`docs/adr/0017-observability-stack-in-compose.md`).
> Расхождение имён, которым грозит prometheus-экспортёр OTel, снято опциями
> `WithTranslationStrategy(UnderscoreEscapingWithoutSuffixes)`,
> `WithoutScopeInfo()`, `WithoutTargetInfo()` — имена в коде совпадают с 9.3
> буквально.
>
> Найдено и исправлено по ходу живой проверки (в конфигах, не в коде):
> Loki падал на правах свежего volume (добавлен одноразовый `loki-init`);
> Alloy собирал логи посторонних docker-проектов; коллектор не выставлял свою
> телеметрию на `:8888` без явного `service.telemetry.metrics.readers`;
> в дашборде Runtime & Infra `go_gc_duration_seconds` запрашивался как
> гистограмма, хотя это summary; `${__value.raw}` в provisioning Grafana
> раскрывался как переменная окружения и обнулял ссылку «лог → трейс».
>
> Новые переменные сверх раздела 13: `QUEUE_DEPTH_INTERVAL=15s`, версии
> образов стека и `HOST_*` порты Grafana / Jaeger / Prometheus / Loki / Alloy /
> коллектора. `OTEL_EXPORTER_OTLP_ENDPOINT` в `.env` **пустой**: без
> коллектора экспортёр только сорил бы ошибками, адрес подставляет compose.
>
> ⚠️ **Обновлено фазой 8:** стек наблюдаемости переехал из профиля
> `observability` базового файла в **prod-контур**
> (`docs/adr/0020-observability-in-prod-contour.md`). Целей `make up-obs` и
> `make up-prod-obs` больше нет: наблюдаемость поднимается вместе с
> `make up-prod`, а `make up` — это чистый dev-контур без Jaeger, Grafana,
> Prometheus и Loki. Всё, что проверено выше, воспроизводится на prod-контуре.

---

## Фаза 8. Docker и Compose

- [x] `deploy/docker/Dockerfile.api` и `Dockerfile.worker` — multi-stage, `CGO_ENABLED=0`, distroless nonroot, версия через `-ldflags -X`
      (один корневой `Dockerfile` со стадиями `prod-api` / `prod-worker` —
      `docs/adr/0010-*`; размер образа 40 MB против целевых 25 MB —
      `docs/adr/0019-*`)
- [x] `.dockerignore`
      (дополнен в фазе 8: `deploy/`, `Dockerfile`, compose-файлы, `Makefile`,
      `.air.*.toml` в контекст сборки больше не попадают)
- [x] `deploy/compose/docker-compose.yml` — весь стек: api (2 реплики + nginx), worker (2 реплики), postgres, minio + createbuckets, nats (JetStream), wiremock, otel-collector, jaeger, prometheus, loki, promtail, grafana
      (postgres, minio + createbuckets и nats добавлены в фазе 4, wiremock —
      в фазе 5, Alloy вместо promtail. Раскладка — два файла: базовый
      `docker-compose.yml` держит dev-контур и инфраструктуру, а реплики за
      nginx **и весь стек наблюдаемости** живут в overlay
      `docker-compose.prod.yml` — `make up-prod`, `docs/adr/0018-*`,
      `docs/adr/0020-*`)
- [x] `healthcheck` для всех зависимостей + `depends_on: condition: service_healthy`
      (для postgres / minio / nats — сделано в фазе 4)
- [x] Отдельный сервис `migrate` — прогон миграций до старта api/worker
      (`migrate-up`, сделано в фазе 4)
- [x] `make up` / `make down` / `make logs`
      (в фазе 8 добавлены `up-prod` и `logs-prod`, `down` снимает любой
      контур; целей `up-obs` / `up-prod-obs` больше нет — наблюдаемость
      входит в `up-prod`, `docs/adr/0020-*`)
- [x] `make smoke` — скрипт: загрузить sample-файл, дождаться `succeeded`, проверить `/metrics`
      (`deploy/scripts/smoke.sh` — bash + curl, без jq; файл генерирует сам,
      фикстуры остаются фазе 10)

**Готово когда:** `make up && make smoke` проходит на чистой машине с нуля.

> ✅ **ФАЗА ЗАВЕРШЕНА** (14.08.2026). `make lint` → 0 issues, `make test -race`
> зелёный. Критерий фазы проверен с нуля (`down -v`) **для обоих контуров**:
> `make up && make smoke` и `make up-prod && make smoke` — задача проходит путь
> до `succeeded` за 2 s, `jobs_created_total` есть в `/metrics` api,
> `jobs_completed_total` — в `/metrics` воркера.
>
> Prod-контур (`docker-compose.prod.yml`, `make up-prod`) поднимает api и
> worker из distroless-стадий по две реплики, единственный вход — nginx.
> Проверено на живом стенде:
> - балансировка идёт на обе реплики (`upstream_addr` в JSON-логе nginx:
>   `…12:8080` и `…14:8080`; служебный порт воркера — `…13:8081` и `…15:8081`);
> - обе реплики воркера берут задачи из очереди (6 задач → 4 и 1 обработаны,
>   одна ушла в retry);
> - `413` на sparse-файле 513 MiB приходит **после 1.3 MB отданных байт** —
>   ранний отказ по `Content-Length`, nginx тело не буферизует; `415` — тоже
>   Problem Details с `trace_id`;
> - `client_ip` в логах api за прокси — адрес хоста, а не nginx
>   (`X-Forwarded-For` + `TRUSTED_PROXIES_PROD`);
> - graceful shutdown **доигрывается до конца** («shutdown signal received,
>   draining» → «api stopped»; у воркера — «consumer stopped, all in-flight
>   messages finished» → «worker stopped»). Это закрывает замечание фазы 6:
>   в dev-контуре его обрывал `air` с `kill_delay = "2s"`;
> - наблюдаемость репликацию переживает: **один трейс из 13 спанов**
>   (`payload-api` → `payload-worker`), по его `trace_id` в Loki находятся логи
>   обеих сторон, логи nginx лежат там же под `service=payload-nginx`, а
>   Prometheus скрейпит **все четыре** реплики.
>
> Стек наблюдаемости по ходу фазы **переехал из профиля `observability`
> базового файла в prod-контур**: `make up` — чистый dev-контур (7
> контейнеров, без Jaeger / Grafana / Prometheus / Loki), `make up-prod` — 13
> контейнеров вместе со всей телеметрией. Целей `up-obs` и `up-prod-obs`
> больше нет, профиля `observability` тоже; адрес коллектора задаётся
> `environment` в overlay, а переменная-цель Makefile удалена
> (`docs/adr/0020-observability-in-prod-contour.md`, частично заменяет
> `docs/adr/0017-*`).
>
> Решения фазы: overlay-файл вместо реплик в базовом compose, `resolver` +
> переменная в `proxy_pass` (иначе nginx навсегда прибивается к одной реплике),
> второй `server`-блок под `/metrics` воркера, `client_max_body_size 0` и
> DNS-SD в Prometheus — всё в `docs/adr/0018-prod-compose-overlay-and-nginx.md`;
> размер образа 40 MB против целевых 25 MB раздела 10.1 — в
> `docs/adr/0019-image-size-over-the-target.md`.
>
> Новые переменные сверх раздела 13: `NGINX_VERSION`, `API_REPLICAS`,
> `WORKER_REPLICAS`, `TRUSTED_PROXIES_PROD` (+ переменные самого smoke-скрипта:
> `SMOKE_API_URL`, `SMOKE_WORKER_URL`, `SMOKE_TIMEOUT`, `SMOKE_READY_TIMEOUT`,
> `SMOKE_POLL_INTERVAL`, `SMOKE_METRIC_TRIES`).
>
> Мелочь, пойманная по ходу: правка bind-mounted конфига через переписывание
> файла меняет inode, поэтому `POST /-/reload` Prometheus'а возвращает 200, но
> продолжает работать со старыми целями — конфиг подхватывается только
> пересозданием контейнера.

---

## Фаза 9. Helm chart

- [x] `deploy/helm/payload-service/Chart.yaml` + зависимости (postgresql, minio, nats)
      (все три под `condition: *.enabled`: включены в dev, выключены в prod;
      nats — официальный чарт nats-io, bitnami-образы переведены на
      `bitnamilegacy/*` — `docs/adr/0021-*`)
- [x] `values.yaml` (dev) и `values-prod.yaml`
- [x] Deployments для api и worker: probes, resources, securityContext (`runAsNonRoot`, `readOnlyRootFilesystem`, `drop: [ALL]`), `RollingUpdate maxUnavailable: 0`, `terminationGracePeriodSeconds: 60`, `topologySpreadConstraints`
      (плюс `startupProbe`, `emptyDir` на `/tmp` под read-only корень и
      `checksum/config` — иначе правка ConfigMap не доезжает до процессов)
- [x] Service, Ingress, ConfigMap, Secret
      (Secret — с поддержкой `secrets.existingSecret`: в prod чарт не хранит
      ни одного пароля; ingress с `proxy-body-size: 0`, иначе аплоад режет
      контроллер вместо нашего 413)
- [x] HPA для api (2–10) и worker (2–20) по CPU 70% / Memory 80% + `behavior` (быстрый scaleUp, медленный scaleDown)
- [x] PodDisruptionBudget `minAvailable: 1`
- [x] `migration-job.yaml` — Helm hook `pre-install,pre-upgrade` с `hook-delete-policy`
      (переключатель `migration.hook`: в prod — хук, в dev — обычный Job с
      initContainer, иначе установка с subchart'ом БД встаёт насмерть;
      SQL запечён в образ `prod-migrate` — `docs/adr/0021-*`)
- [x] `ServiceMonitor` для Prometheus Operator
      (выключен в dev: без CRD оператора установка падает)
- [x] `NetworkPolicy` (опционально)
      (шаблон есть, по умолчанию выключен)
- [x] `helm lint` и `helm template` — без ошибок
- [ ] Проверить установку в kind/minikube — **не выполнялось**: ни kind, ни
      minikube в окружении нет, ставить их не стали. Проверка ограничена
      `make helm-lint` и `make helm-template` на обоих values-файлах

**Готово когда:** `helm install` поднимает рабочий сервис, `kubectl scale` увеличивает throughput.

> ⚠️ **ФАЗА ЗАВЕРШЕНА ЧАСТИЧНО** (14.08.2026). Чарт написан целиком,
> `make lint` → 0 issues, `make test -race` зелёный, `make helm-lint` и
> `make helm-template` чисты на **обоих** values-файлах. Критерий фазы
> (`helm install` в живом кластере, `kubectl scale`) **не проверялся** —
> кластера в окружении нет, и по решению по ходу работы его не поднимали.
>
> Что даёт `helm template` на значениях по умолчанию: 42 манифеста —
> api и worker (по 2 реплики, HPA 2–10 и 2–20, PDB, ServiceAccount без
> токена), ConfigMap со всеми переменными раздела 13, Secret, Ingress,
> миграционный Job и мок WireMock, плюс subchart'ы PostgreSQL 16.4, MinIO и
> NATS с JetStream. На `values-prod.yaml` — 14 манифестов без
> инфраструктуры, с `existingSecret`, ServiceMonitor'ами и TLS.
>
> Решения фазы, вынесенные в
> `docs/adr/0021-helm-chart-layout-and-dependencies.md`:
> - **subchart'ы под условием**, выключены в prod;
> - **образы Bitnami переведены на `bitnamilegacy/*`**: свежие чарты тянут
>   `tag: latest` (PostgreSQL 18 вместо требуемых 16), а образы прежних
>   версий из публичного `bitnami/*` удалены — проверено
>   `docker manifest inspect`;
> - **данные едут в образах, а не в ConfigMap**: `.Files` чарта не выходит
>   за его каталог, поэтому появились стадии `prod-migrate` (migrate + SQL)
>   и `prod-wiremock` (мок + маппинги); `.dockerignore` пропускает в
>   контекст только `deploy/wiremock/mappings`;
> - **`migration.hook`** — два режима Job'а, потому что хуки идут раньше
>   subchart'ов, Secret'а и ServiceAccount'а релиза.
>
> Поймано по ходу проверки рендером: `charts/*.tgz` в `.helmignore` прятал
> от Helm скачанные зависимости; Job в хук-режиме ссылался на Secret и
> ServiceAccount, которых на тот момент ещё не существует; веб-консоль MinIO
> тянет собственный образ, который тоже пришлось переключить на legacy;
> адрес subchart'а нужно вычислять его же правилом именования (`minio-app`
> как имя релиза давало бы `minio-app-minio` вместо `minio-app`).
>
> `make docker-build` теперь собирает четыре образа: api и worker (40 MB),
> migrate (65 MB), wiremock (279 MB). Новые цели Makefile: `helm-deps`,
> `helm-template`; `helm-lint` наполнен. Архивы subchart'ов не коммитятся —
> их восстанавливает `make helm-deps` по `Chart.lock`.

---

## Фаза 10. Тесты

- [x] Integration-тесты (testcontainers): репозиторий, objectstore, queue — тег `//go:build integration`
      (написаны по ходу фаз 1–6; сверх списка — миграции, воркер ↔ JetStream и маппинги WireMock)
- [x] E2E-тесты через docker-compose — тег `//go:build e2e`, **все 10 сценариев** из раздела 12
      (пакет `test/e2e` сам поднимает свой контур из `docker-compose.yml` +
      нового `docker-compose.e2e.yml` — `docs/adr/0022-*`)
- [x] Тестовые фикстуры: sample.txt, sample.jpg, sample.pdf, sample.mp4 (небольшие, ≤ 2 MB)
      (`test/fixtures/`, самая крупная — 451 KiB; все четыре проверяются
      e2e-тестами, включая четвёртый тип payload — document)
- [x] Проверка покрытия ≥ 70% по `internal/`: `make coverage`
      (цель считает покрытие с тегом `integration` и `-coverpkg=./internal/...`
      и сама валит прогон ниже порога `COVERAGE_MIN`)
- [x] Убедиться, что тесты стабильны (прогнать `make test` 3 раза подряд, без флейков)

**Готово когда:** `make test && make test-integration && make test-e2e` — всё зелёное.

> ✅ **ФАЗА ЗАВЕРШЕНА** (14.08.2026). Критерий фазы выполнен целиком:
> `make lint` → 0 issues, `make test -race` (3 прогона подряд с `-count=1`),
> `make test-integration` и `make test-e2e` — всё зелёное.
>
> **E2E: все 10 сценариев раздела 12 закрыты тестами один к одному** и
> прогнаны **дважды подряд без единого флейка** (75.7 s и 73.7 s на весь
> пакет). Контур тесты поднимают сами и сносят за собой (`down -v`) —
> после прогона в `docker ps -a` не остаётся ни одного контейнера
> `payload-service-e2e`:
>
> | № | Сценарий | Чем подтверждён |
> |---|---|---|
> | 1 | текст → `succeeded` | `attempts=1`, в результате `sentiment` и `language` |
> | 2 | изображение → `succeeded` + `labels` | плюс `sha256` длиной 64 и скачивание по `302`: размер файла совпадает побайтово |
> | 3 | видео → `succeeded` после долгой обработки | 6.1 s при ack-окне 2 s и `attempts=1` — это проверка heartbeat'а, а не скорости |
> | 4 | файл сверх лимита → `413` | Problem Details, `trace_id` в теле **и** в `X-Trace-Id` |
> | 5 | недопустимый MIME → `422` / `415` | JPEG, заявленный как `video/mp4` → 422; байты вне whitelist → 415 |
> | 6 | `MOCK_FAILURE_RATE=1.0` → `dead_letter` | ровно 5 попыток за 33.0 s, сообщение найдено в `PAYLOADS_DLQ` с причиной и `trace_id` |
> | 7 | `reject` → `failed` без retry | `attempts=1`, в `last_error` — 422, в DLQ пусто |
> | 8 | повтор с тем же `Idempotency-Key` | второй ответ `200`, тот же `job_id`, обработка ровно одна |
> | 9 | воркер убит в середине задачи | `kill -s KILL` на видео в `processing` → переотправка → `succeeded`, `attempts > 1` |
> | 10 | метрики и трейс | `jobs_created_total` у api, `jobs_completed_total` у воркера; трейс, начатый клиентским `traceparent`, содержит в Jaeger спаны **обоих** сервисов |
>
> **Покрытие — 85.1%** при пороге 70% (`make coverage`: тег `integration`
> плюс `-coverpkg=./internal/...`; цель сама валит прогон ниже
> `COVERAGE_MIN`). Integration-тесты идут на реальных контейнерах во всех
> 14 пакетах — PostgreSQL, MinIO, NATS, WireMock и прогон миграций
> вверх-вниз, без единого мока инфраструктуры.
>
> Решения фазы вынесены в
> `docs/adr/0022-e2e-contour-and-scenario-control.md`: контуром владеют
> сами тесты (свой compose-проект `payload-service-e2e` и сдвинутые порты —
> прогон не мешает поднятому `make up`), сбойные режимы включаются
> пересозданием воркера, а не тестовым флагом в прод-коде, и тайминги
> контура укорочены списком (backoff `2s,3s,5s,8s` вместо продового —
> иначе один сценарий занимал бы 6.5 минуты).
>
> Замеченное: `make test-e2e` требует Docker и потому в `make test` не
> входит; на прогретых образах контур поднимается за 9 s, на холодной
> машине — до нескольких минут (сборка dev-образа и компиляция обоих
> бинарей внутри контейнера).

---

## Фаза 11. Документация (на русском языке)

- [x] `docs/openapi.yaml` — OpenAPI 3.1: все эндпоинты, оба варианта `POST /jobs` (JSON и multipart), схемы, примеры, Problem Details, все коды ошибок. Провалидировать (`make openapi-validate`)
      (валидатор — `redocly/cli` в контейнере, профиль `tools`; правила в
      корневом `redocly.yaml`; примеры ошибок и `result` сверены с ответами
      живого стенда, а не выдуманы)
- [x] `SYSTEM_DESIGN.md` — актуализирован по факту реализации
      (**остаётся в корне** — `docs/adr/0023`; расхождения помечены врезками
      «Изменено в фазе N» со ссылкой на ADR)
- [x] `docs/adr/0001..0009-*.md` — все ADR из раздела 15 в формате Контекст → Решение → Альтернативы → Последствия
      (плюс `docs/adr/README.md` — индекс всех 23 ADR)
- [x] `docs/diagrams/` — Mermaid: компонентная схема, sequence happy path, sequence retry/DLQ, машина состояний
- [x] `README.md` — на русском:
  - [x] что делает сервис (2 абзаца) + компонентная схема
  - [x] быстрый старт: `make up` → `make smoke` (≤ 5 минут с нуля)
  - [x] примеры `curl` для всех эндпоинтов, включая загрузку файла
  - [x] таблица URL (WireMock — :8082, а не :8081: этот порт занят probes воркера)
  - [x] «Что смотреть проверяющему»: конкретные шаги — как увидеть сквозной трейс, как воспроизвести DLQ, как убедиться в масштабируемости
  - [x] таблица всех переменных окружения
  - [x] раздел про масштабирование и деплой в k8s
  - [x] честный раздел «Ограничения и что дальше» (auth, KEDA, распределённый rate limit, антивирус)
- [ ] Скриншоты дашбордов и трейса в `docs/screenshots/` — **сознательно
      пропущено** по решению по ходу работы: вместо картинок README даёт
      воспроизводимые шаги (адреса, запросы, ожидаемый вывод)

**Готово когда:** человек, впервые открывший репозиторий, запускает и проверяет всё по README без вопросов.

> ✅ **ФАЗА ЗАВЕРШЕНА** (14.08.2026). `make openapi-validate` → «Your API
> description is valid», 0 ошибок и 0 предупреждений.
>
> **Документация проверена исполнением, а не вычиткой.** Каждая команда и
> каждый пример из README прогнаны на живом стенде, и это выявило три ошибки
> в тексте, который выглядел правдоподобно:
>
> 1. **Инструкция по воспроизведению DLQ не работала.** `MOCK_FAILURE_RATE=1.0`
>    при нетронутых `MOCK_TIMEOUT_RATE=0.05` и `MOCK_SLOW_RATE=0.10` даёт сумму
>    1.15 — воркер не стартует (валидация конфига, fail-fast). А короткий
>    `NATS_BACKOFF=2s,...` требует уменьшить и `NATS_HEARTBEAT_INTERVAL` до
>    500ms, иначе конфигурация тоже отвергается. Инструкция исправлена и
>    доведена до `dead_letter` за 28 s: `attempts=5`, задержки `2s → 3s → 5s
>    → 8s` из лога, ровно одно сообщение в `PAYLOADS_DLQ`.
> 2. **`API_REPLICAS=3 make up-prod` не масштабирует.** Makefile подключает
>    `.env` через `-include`, и его значения перекрывают переменную окружения.
>    Работает `make up-prod API_REPLICAS=3 WORKER_REPLICAS=3` — проверено:
>    поднялись api-3 и worker-3, 12 задач разошлись по репликам воркера
>    **4 / 4 / 4**, запросы по репликам api — 3 / 8 / 1.
> 3. **Поле в JSON-логе nginx называется `upstream`,** а не `upstream_addr`
>    (`upstream_addr` — имя переменной nginx, а не ключа лога).
>
> Прогнаны вживую и совпали с документацией: `make up` + `make smoke`
> (задача до `succeeded` за 2 s), создание задачи текстом и файлом,
> идемпотентность, `GET /jobs/{id}` с `Retry-After`, список с фильтрами и
> курсором, `302` на presigned URL (скачанный файл побайтово идентичен
> исходному), `retry` → `409`. Все коды ошибок сняты с живого сервиса и
> вставлены в `docs/openapi.yaml` дословно: 400, 404, 409, 413 (по
> `Content-Length`, до чтения тела), 415 (и на content-type запроса, и на
> файл вне whitelist), 422, 429 с `Retry-After` и `X-RateLimit-*`.
>
> Попутно уточнено: `X-RateLimit-Limit` отдаёт **ёмкость бакета (burst)**, а
> не RPS — описание в спецификации приведено в соответствие с кодом.
>
> Новые файлы: `docs/openapi.yaml`, `redocly.yaml`, `docs/adr/0001..0009`,
> `docs/adr/0023`, `docs/adr/README.md`, четыре схемы в `docs/diagrams/`,
> `README.md`. Новая переменная `REDOCLY_VERSION` и сервис `openapi` в
> профиле `tools` compose.

---

## Фаза 12. Финальная проверка

- [ ] `golangci-lint run` — 0 замечаний
- [ ] `go vet ./...`, `gosec ./...` — чисто
- [ ] Все пункты «Критериев приёмки» (раздел 16 System Design) отмечены
- [ ] `git log` — осмысленные коммиты по фазам (Conventional Commits)
- [ ] Проверить, что в репозитории **нет** реальных секретов; `.env` в `.gitignore`, есть `.env.example`
- [ ] Свежий клон репозитория → `make up && make smoke` работает

---

## Порядок исполнения

Фазы 0 → 1 → 2 → 3 строго последовательны (зависимости).
Фазы 4 и 5 можно делать параллельно. Фаза 6 требует 3, 4, 5.
Фаза 7 пронизывает 4 и 6 — но выделена отдельно, чтобы сначала заработала
бизнес-логика, а затем на неё аккуратно легла телеметрия.
Фазы 8–12 — финальные, строго последовательно.
