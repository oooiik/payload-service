# System Design — Payload Processing Service

**Версия:** 1.1
**Статус:** Реализован; документ актуализирован по факту (14.08.2026)
**Язык реализации:** Go 1.23+

> **О версии 1.1.** Документ приведён в соответствие с работающим кодом.
> Места, где реализация разошлась с первоначальным замыслом, помечены
> врезками «**Изменено в фазе N**» со ссылкой на ADR, в котором решение
> обосновано. Полный перечень ADR — раздел 15; контракт API в машиночитаемом
> виде — `docs/openapi.yaml`; порядок запуска — `README.md`.

---

## 1. Постановка задачи

Разработать масштабируемый backend-сервис с REST API, который принимает payload двух видов:

- **текстовая информация** (JSON);
- **файлы** — документы, изображения, видео (multipart upload).

Сервис ставит payload в очередь, воркер передаёт его во **внешний сервис обработки**
(в рамках задачи заменён на мок). Клиент получает результат через polling.

Ключевые нефункциональные требования:

| Требование | Решение |
|---|---|
| Горизонтальное масштабирование | Stateless-компоненты, k8s HPA, независимое масштабирование API и воркеров |
| Наблюдаемость | OpenTelemetry (traces + metrics), Prometheus, Grafana, Jaeger, Loki |
| Устойчивость к сбоям | Retry с экспоненциальным backoff, DLQ, idempotency |
| Изоляция внешней зависимости | Мок на WireMock, взаимодействие только через HTTP-интерфейс |

---

## 2. Технологический стек

| Слой | Технология | Обоснование |
|---|---|---|
| HTTP framework | **Gin** | Зрелый, быстрый, богатая экосистема middleware |
| ORM / DB layer | **GORM** | Быстрая разработка, поддержка PostgreSQL, hooks |
| Метаданные | **PostgreSQL 16** | ACID, JSONB для результатов, уникальные индексы для idempotency |
| Миграции | **golang-migrate** | Явные версионированные SQL-миграции (не AutoMigrate) |
| Объектное хранилище | **MinIO** (S3-compatible) | Позволяет вынести файлы из БД, presigned URLs, легко заменить на AWS S3 |
| Очередь | **NATS JetStream** | Лёгкий, persistent, встроенные retry/backoff/max_deliver, низкие требования к ресурсам |
| Мок внешнего сервиса | **WireMock (standalone)** | Декларативные stub-маппинги, response templating, fault injection, задержки |
| Телеметрия | **OpenTelemetry SDK** | Единый стандарт для traces/metrics, vendor-neutral |
| Трейсы | **Jaeger** | UI для распределённых трейсов |
| Метрики | **Prometheus** | Pull-модель, ServiceMonitor в k8s |
| Логи | **Loki + Grafana Alloy** | Логи как стрим, корреляция с трейсами по trace_id |
| Дашборды | **Grafana** | Provisioning дашбордов из JSON |
| Деплой | **Helm chart** | Параметризация окружений, зависимости |
| Автомасштабирование | **HPA (CPU / Memory)** | Простая и предсказуемая политика |
| Локальный запуск | **Docker Compose** | Полный стек одной командой |
| Автоматизация | **Makefile** | CI/CD не требуется по условию |

> **Аутентификация не реализуется.** Вместо неё — rate limiting по IP.
> Точка расширения под API-key / JWT описана в разделе 11.

> **Изменено в фазе 7.** Сборщик логов — **Grafana Alloy**, а не Promtail:
> Promtail достиг end-of-life 2 марта 2026 года, обновления и патчи
> безопасности для него больше не выходят. Alloy — официальная замена от той
> же Grafana Labs, конфигурация — `deploy/observability/alloy/config.alloy`.

---

## 3. Архитектура

### 3.1 Компонентная диаграмма

```mermaid
graph TB
    Client([HTTP Client])

    subgraph "Application layer (stateless, scalable)"
        API["api<br/>Gin REST server<br/>N реплик"]
        Worker["worker<br/>JetStream consumer<br/>M реплик"]
    end

    subgraph "Data layer"
        PG[("PostgreSQL<br/>jobs, job_events")]
        MinIO[("MinIO<br/>bucket: payloads")]
        NATS["NATS JetStream<br/>stream: PAYLOADS<br/>stream: PAYLOADS_DLQ"]
    end

    subgraph "External (mocked)"
        Mock["WireMock<br/>Processing Service"]
    end

    subgraph "Observability"
        OTEL["OTel Collector"]
        Jaeger["Jaeger"]
        Prom["Prometheus"]
        Alloy["Grafana Alloy"]
        Loki["Loki"]
        Graf["Grafana"]
    end

    Client -->|"POST /api/v1/jobs"| API
    Client -->|"GET /api/v1/jobs/{id}"| API

    API -->|"stream upload"| MinIO
    API -->|"INSERT job"| PG
    API -->|"publish"| NATS

    NATS -->|"pull consume"| Worker
    Worker -->|"presigned GET / stat"| MinIO
    Worker -->|"POST /process"| Mock
    Worker -->|"UPDATE job + result"| PG
    Worker -->|"terminal failure"| NATS

    API -.->|"OTLP: трейсы"| OTEL
    Worker -.->|"OTLP: трейсы"| OTEL
    OTEL -.-> Jaeger
    Prom -.->|"scrape /metrics"| API
    Prom -.->|"scrape /metrics"| Worker
    Alloy -.->|"stdout JSON"| Loki
    Loki -.-> Graf
    Prom -.-> Graf
    Jaeger -.-> Graf
```

> **Изменено в фазе 7.** Метрики **не** идут через коллектор: Prometheus
> забирает их скрейпом прямо с `/metrics` каждого сервиса, а по OTLP уходят
> только трейсы (`docs/adr/0016`). Причина — pull-модель сохраняет
> per-instance-метки, честный `up` по каждой реплике и работает, даже когда
> коллектор недоступен.

### 3.2 Разделение ответственности

**`api`** — единственный компонент, доступный извне:
- валидация запроса (размер, MIME, лимиты);
- потоковая загрузка файла в MinIO;
- создание записи `job` в статусе `queued`;
- публикация сообщения в JetStream;
- чтение статуса/результата (polling);
- rate limiting, health-probes, `/metrics`.

**`worker`** — фоновый обработчик:
- pull-подписка на JetStream;
- получение presigned URL / метаданных файла;
- вызов внешнего сервиса обработки (мок);
- сохранение результата, управление retry и DLQ.

Оба компонента **stateless** → масштабируются независимо.
`api` масштабируется по входящему RPS, `worker` — по глубине очереди / CPU.

---

## 4. Поток обработки

### 4.1 Happy path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as api
    participant S as MinIO
    participant D as PostgreSQL
    participant Q as JetStream
    participant W as worker
    participant M as WireMock

    C->>A: POST /api/v1/jobs (multipart: file + text)
    A->>A: validate size / MIME / limits
    A->>S: PutObject (streaming, без буферизации в память)
    S-->>A: object_key, etag, size
    A->>D: INSERT job (status=queued)
    A->>Q: Publish payloads.process.{type} + traceparent
    A-->>C: 202 Accepted {job_id, status: queued}

    Q->>W: Deliver message
    W->>D: UPDATE status=processing, attempts++
    W->>S: PresignedGetObject(TTL=15m)
    W->>M: POST /process {job_id, type, download_url, text}
    M-->>W: 200 {result}
    W->>D: UPDATE status=succeeded, result=JSONB
    W->>Q: ACK

    loop polling
        C->>A: GET /api/v1/jobs/{id}
        A->>D: SELECT
        A-->>C: 200 {status: succeeded, result}
    end
```

### 4.2 Путь ошибки (retry → DLQ)

```mermaid
sequenceDiagram
    participant Q as JetStream
    participant W as worker
    participant M as WireMock
    participant D as PostgreSQL

    Q->>W: Deliver (attempt N)
    W->>M: POST /process
    M-->>W: 503 / timeout
    W->>D: UPDATE attempts=N, last_error, status=queued
    alt N < max_deliver (5)
        W->>Q: NAK with delay = backoff[N]
        Note over Q: backoff: 5s → 15s → 60s → 300s
    else N >= max_deliver
        W->>D: UPDATE status=dead_letter
        W->>Q: Publish → PAYLOADS_DLQ
        W->>Q: TERM (не переотправлять)
    end
```

**Классификация ошибок:**

| Тип | Примеры | Действие |
|---|---|---|
| Retryable | 5xx от мока, timeout, network error, 429 | NAK + backoff |
| Non-retryable | 400/422 от мока, файл не найден в MinIO, битые данные | сразу `failed`, TERM (без retry) |
| Fatal infra | БД недоступна | NAK, сообщение вернётся |

---

## 5. Модель данных

### 5.1 Таблица `jobs`

```sql
CREATE TYPE job_status AS ENUM (
    'queued', 'processing', 'succeeded', 'failed', 'dead_letter'
);
CREATE TYPE payload_type AS ENUM (
    'text', 'document', 'image', 'video'
);

CREATE TABLE jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key   TEXT UNIQUE,
    type              payload_type NOT NULL,
    status            job_status   NOT NULL DEFAULT 'queued',

    -- текстовый payload
    payload_text      TEXT,

    -- файловый payload
    object_key        TEXT,
    original_filename TEXT,
    content_type      TEXT,
    size_bytes        BIGINT,
    checksum_sha256   TEXT,

    -- обработка
    attempts          INT  NOT NULL DEFAULT 0,
    max_attempts      INT  NOT NULL DEFAULT 5,
    last_error        TEXT,
    result            JSONB,

    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at        TIMESTAMPTZ,
    finished_at       TIMESTAMPTZ,

    CONSTRAINT payload_present CHECK (
        payload_text IS NOT NULL OR object_key IS NOT NULL
    )
);

CREATE INDEX idx_jobs_status_created ON jobs (status, created_at DESC);
CREATE INDEX idx_jobs_created_at     ON jobs (created_at DESC);
```

### 5.2 Таблица `job_events` (audit trail)

```sql
CREATE TABLE job_events (
    id         BIGSERIAL PRIMARY KEY,
    job_id     UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    from_status job_status,
    to_status   job_status NOT NULL,
    attempt    INT,
    message    TEXT,
    trace_id   TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_job_events_job_id ON job_events (job_id, created_at);
```

Даёт полную историю переходов + связку с трейсом по `trace_id`.

### 5.3 Машина состояний

```mermaid
stateDiagram-v2
    [*] --> queued: POST /jobs
    queued --> processing: worker забрал
    queued --> failed: publish не удался
    processing --> succeeded: мок вернул 200
    processing --> queued: retryable error (NAK)
    processing --> failed: non-retryable error
    processing --> dead_letter: attempts >= max_attempts
    processing --> processing: переотправка после падения воркера
    failed --> queued: POST /jobs/{id}/retry
    dead_letter --> queued: POST /jobs/{id}/retry
    succeeded --> [*]
    failed --> [*]
    dead_letter --> [*]
```

> **Изменено в фазах 4 и 6.** Переходов девять вместо пяти, каждый —
> вынужденный:
>
> - `queued → failed` — компенсация для задачи, которая сохранена, но не
>   попала в очередь; иначе она вечно ждала бы сообщения, которого нет
>   (`docs/adr/0013`);
> - `processing → processing` — перезабор задачи, брошенной упавшим воркером;
>   без него строка навсегда застревает в `processing`, а брокер продолжает
>   переотправлять сообщение (`docs/adr/0015`);
> - `failed → queued` и `dead_letter → queued` — ручной перезапуск
>   `POST /api/v1/jobs/{id}/retry` из раздела 6.1.
>
> Единственный источник истины — `domain.CanTransition`. Репозиторий сверяется
> с ней **и** ограничивает `UPDATE` текущим статусом (`WHERE status IN (...)`),
> поэтому проигравший гонку воркер получает `ErrInvalidTransition`, а не
> портит состояние. Диаграмма с пояснениями — `docs/diagrams/job-state-machine.md`.

---

## 6. REST API

Base path: `/api/v1`. Все ответы — `application/json`.
Полная спецификация — в `docs/openapi.yaml` (OpenAPI 3.1).

### 6.1 Эндпоинты

| Метод | Путь | Описание |
|---|---|---|
| `POST` | `/api/v1/jobs` | Создать задачу (текст и/или файл) |
| `GET` | `/api/v1/jobs/{id}` | Статус и результат задачи |
| `GET` | `/api/v1/jobs` | Список задач (курсорная пагинация, фильтр по статусу/типу) |
| `GET` | `/api/v1/jobs/{id}/download` | 302 redirect на presigned URL файла |
| `POST` | `/api/v1/jobs/{id}/retry` | Ручной перезапуск задачи из `failed` / `dead_letter` |
| `GET` | `/healthz` | Liveness — всегда 200, если процесс жив |
| `GET` | `/readyz` | Readiness — проверка PG, MinIO, NATS |
| `GET` | `/metrics` | Prometheus-метрики |

### 6.2 `POST /api/v1/jobs`

**Вариант A — только текст (`application/json`):**

```http
POST /api/v1/jobs
Content-Type: application/json
Idempotency-Key: 9f1c...   (опционально)

{ "text": "Текст для обработки" }
```

**Вариант B — файл + опциональный текст (`multipart/form-data`):**

```http
POST /api/v1/jobs
Content-Type: multipart/form-data; boundary=...

--boundary
Content-Disposition: form-data; name="file"; filename="report.pdf"
Content-Type: application/pdf
<binary>
--boundary
Content-Disposition: form-data; name="text"

Дополнительный контекст
--boundary--
```

**Ответ `202 Accepted`:**

```json
{
  "id": "018f4a2e-...",
  "type": "document",
  "status": "queued",
  "created_at": "2026-08-13T10:00:00Z",
  "links": { "self": "/api/v1/jobs/018f4a2e-..." }
}
```

**Правила валидации:**

- максимальный размер файла — `MAX_UPLOAD_BYTES` (по умолчанию **512 MiB**);
- максимальный размер текста — 1 MiB;
- определение `payload_type` по content-type и magic bytes (`http.DetectContentType` по первым 512 байтам), **не по расширению файла**;
- заявленный `Content-Type` части сверяется с фактическим; при расхождении — `422`;
- допустимые MIME-типы задаются в конфиге (whitelist по группам: document / image / video);
- пустой payload (нет ни `file`, ни `text`) → `400`.

### 6.3 `GET /api/v1/jobs/{id}`

```json
{
  "id": "018f4a2e-...",
  "type": "image",
  "status": "succeeded",
  "attempts": 1,
  "file": {
    "original_filename": "photo.jpg",
    "content_type": "image/jpeg",
    "size_bytes": 204800,
    "checksum_sha256": "e3b0c442..."
  },
  "result": {
    "processor": "mock-processing-service",
    "labels": ["cat", "indoor"],
    "confidence": 0.94,
    "processing_ms": 812
  },
  "created_at": "2026-08-13T10:00:00Z",
  "finished_at": "2026-08-13T10:00:03Z"
}
```

Для незавершённой задачи `result` = `null`, добавляется `Retry-After: 2`.
Для `failed` / `dead_letter` добавляется поле `error`.

### 6.4 Формат ошибок (RFC 9457 Problem Details)

```json
{
  "type": "https://docs.example.com/errors/payload-too-large",
  "title": "Payload Too Large",
  "status": 413,
  "detail": "Файл 780 MiB превышает лимит 512 MiB",
  "instance": "/api/v1/jobs",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"
}
```

`trace_id` возвращается **всегда** — и в теле ошибки, и в заголовке `X-Trace-Id`.
Это ключевая точка связки клиентского бага с трейсом в Jaeger.

### 6.5 Идемпотентность

Заголовок `Idempotency-Key` (UUID, опционально):
- значение пишется в `jobs.idempotency_key` с UNIQUE-индексом;
- при конфликте возвращается **существующая** задача с `200 OK` (а не `202`);
- защищает от дублей при клиентских ретраях.

### 6.6 Rate limiting

- Алгоритм: token bucket, in-memory (`golang.org/x/time/rate`), ключ — client IP
  (с учётом `X-Forwarded-For` при `TRUSTED_PROXIES`).
- Лимиты: `RATE_LIMIT_RPS=10`, `RATE_LIMIT_BURST=20` (конфигурируемо).
- Отдельный, более строгий лимит на `POST /jobs`.
- Превышение → `429` + заголовки `Retry-After`, `X-RateLimit-Remaining`.

> **Ограничение:** in-memory лимитер работает per-pod. При N репликах
> эффективный лимит = N × RPS. Это осознанный компромисс (см. ADR-007);
> точка расширения — вынести в Redis.

---

## 7. Очередь: NATS JetStream

### 7.1 Конфигурация стримов

```
Stream: PAYLOADS
  subjects:  payloads.process.*
  retention: WorkQueue
  storage:   File
  replicas:  3 (в k8s), 1 (в compose)
  max_age:   24h

Consumer: worker-durable (pull, explicit ack)
  ack_wait:     120s
  max_deliver:  5
  backoff:      [5s, 15s, 60s, 300s]
  max_ack_pending: 256

Stream: PAYLOADS_DLQ
  subjects:  payloads.dlq
  retention: Limits
  max_age:   168h  (7 дней)
```

> **Изменено в фазе 3.** Две поправки, обе подтверждены на живом сервере
> (`docs/adr/0011`):
>
> 1. **`ack_wait=120s` в этой конфигурации недостижим.** При непустой таблице
>    `backoff` JetStream перезаписывает `ack_wait` её **первым элементом**, то
>    есть фактическое ack-окно равно 5 s. Отсюда `NATS_HEARTBEAT_INTERVAL=2s`
>    и требование слать `msg.InProgress()` на каждой задаче (раздел 7.3).
>    Значение `NATS_ACK_WAIT` действует только когда `NATS_BACKOFF` пуст.
> 2. **Все параметры вынесены в переменные окружения** — `NATS_SUBJECT_PREFIX`,
>    `NATS_STREAM_REPLICAS`, `NATS_STREAM_MAX_AGE`, `NATS_DLQ_MAX_AGE`,
>    `NATS_DEDUP_WINDOW`, `NATS_MAX_ACK_PENDING`, `NATS_BACKOFF`,
>    `NATS_HEARTBEAT_INTERVAL`, `NATS_CONNECT_TIMEOUT`, `NATS_RECONNECT_WAIT`.
>    Захардкоженных таймаутов и лимитов в коде нет.
>
> Записей в `NATS_BACKOFF` должно быть строго меньше, чем `NATS_MAX_DELIVER`,
> иначе сервер отклонит консьюмер при создании.

### 7.2 Формат сообщения

```json
{
  "job_id": "018f4a2e-...",
  "type": "document",
  "object_key": "payloads/2026/08/13/018f4a2e.pdf",
  "content_type": "application/pdf",
  "size_bytes": 204800,
  "text": null,
  "enqueued_at": "2026-08-13T10:00:00Z"
}
```

**Заголовки NATS:**
- `traceparent` / `tracestate` — W3C-контекст для сквозного трейсинга;
- `Nats-Msg-Id` = `job_id` — дедупликация на стороне JetStream (окно 2 минуты).

> **Изменено в фазе 3.** При ручном перезапуске (`POST /jobs/{id}/retry`) ключ
> дедупликации — `job_id:{attempt}`, иначе повторная публикация той же задачи
> внутри окна дедупликации была бы молча отброшена брокером и перезапуск
> ничего бы не сделал (`docs/adr/0011`). В сообщении есть и поле `attempt`.

### 7.3 Гарантии

- **At-least-once доставка.** Воркер обязан быть идемпотентным:
  перед обработкой проверяет текущий статус задачи в БД; если задача уже
  в `succeeded` — просто ACK без повторного вызова мока.
- Фактическое ack-окно — **5 s** (первый элемент `NATS_BACKOFF`, см. врезку в
  7.1), а не 120 s, и оно **меньше** времени обработки видео.
- Поэтому heartbeat `msg.InProgress()` шлётся каждые
  `NATS_HEARTBEAT_INTERVAL` (2 s) **на каждой задаче**, а не только на видео.
  Проверено на стенде: задача длительностью 15.0 s не переотправляется,
  `attempts` остаётся равным 1.

---

## 8. Мок внешнего сервиса обработки

Реализация — **WireMock standalone** (`wiremock/wiremock:3.x`), маппинги
монтируются из `deploy/wiremock/mappings/*.json`.

Воркер общается с моком **только по HTTP**, через интерфейс:

```go
type Processor interface {
    Process(ctx context.Context, req ProcessRequest) (ProcessResult, error)
}
```

Замена мока на реальный сервис = смена `PROCESSOR_BASE_URL`, код не меняется.

### 8.1 Контракт мока

```http
POST /process
Content-Type: application/json
traceparent: 00-<trace-id>-<span-id>-01
X-Mock-Scenario: <опционально: fail | timeout | slow>

{
  "job_id": "018f4a2e-...",
  "type": "image",
  "content_type": "image/jpeg",
  "size_bytes": 204800,
  "download_url": "http://minio:9000/payloads/...?X-Amz-Signature=...",
  "text": null
}
```

### 8.2 Детерминированное поведение (по типу payload)

| `type` | HTTP | Задержка | Тело ответа |
|---|---|---|---|
| `text` | 200 | 50–150 ms | `{ "sentiment": "neutral", "tokens": 42, "language": "ru" }` |
| `image` | 200 | 300–1200 ms | `{ "labels": [...], "width":…, "height":…, "confidence": 0.94 }` |
| `document` | 200 | 800–2500 ms | `{ "pages": 12, "extracted_chars": 18420, "language": "ru" }` |
| `video` | 200 | 3000–10000 ms | `{ "duration_sec": 128, "keyframes": 14, "codec": "h264" }` |

Матчинг — по полю `type` в JSON-теле (`matchesJsonPath`).
Ответы формируются через `response-template` transformer,
случайная задержка — через `delayDistribution` (lognormal).

### 8.3 Сценарии сбоев (управляются конфигом)

Воркер, исходя из конфига, случайно добавляет заголовок `X-Mock-Scenario`:

```
MOCK_FAILURE_RATE=0.10   # 10% запросов → X-Mock-Scenario: fail    → 503
MOCK_TIMEOUT_RATE=0.05   # 5%  запросов → X-Mock-Scenario: timeout → fixedDelay 60s
MOCK_SLOW_RATE=0.10      # 10% запросов → X-Mock-Scenario: slow    → delay 15s
```

Маппинги с высоким `priority` перехватывают эти заголовки:

| Заголовок | Ответ WireMock |
|---|---|
| `fail` | `503` + `{"error":"processing backend unavailable"}` |
| `timeout` | `200` с `fixedDelay: 60000` → клиентский timeout воркера (30s) |
| `slow` | `200` с `fixedDelay: 15000` |
| `reject` | `422` + `{"error":"unsupported payload"}` → **non-retryable** |

Такой дизайн даёт **воспроизводимость** (при `*_RATE=0` поведение полностью
детерминированное — важно для e2e-тестов) и **реалистичность**
(при ненулевых rate видно работу retry/backoff/DLQ и всплески на дашбордах).

> **Изменено в фазе 5.** Сценарий `reject` тоже управляется конфигом —
> `MOCK_REJECT_RATE` (по умолчанию 0). Все четыре ставки разыгрываются
> **одним броском** по кумулятивным интервалам, а не независимыми
> испытаниями: на запрос уходит максимум один заголовок `X-Mock-Scenario`,
> поэтому сумма четырёх ставок не должна превышать 1 (`docs/adr/0014`).

---

## 9. Наблюдаемость

### 9.1 Общая схема

```mermaid
graph LR
    A["api / worker<br/>OTel SDK"] -->|"OTLP gRPC :4317 (traces)"| C[OTel Collector]
    A -->|stdout JSON| P[Grafana Alloy]
    C -->|traces| J[Jaeger]
    PR[Prometheus] -->|"scrape /metrics"| A
    P -->|logs| L[Loki]
    J --> G[Grafana]
    PR --> G
    L --> G
```

> **Изменено в фазе 7** (`docs/adr/0016`). Метрики забирает Prometheus
> скрейпом с самих сервисов; коллектор обрабатывает только трейсы. Логи
> собирает Alloy (`discovery.docker` → `loki.source.docker` →
> `loki.process` со `stage.json` → `loki.write`), вынося в лейблы `service`,
> `level` и `trace_id`. `job_id` в лейблы **не** выносится намеренно: высокая
> кардинальность убивает индекс Loki.

### 9.2 Трейсинг

Сквозной трейс покрывает весь путь:

```
POST /api/v1/jobs                          (api, root span — otelgin)
├── validate.payload                       (детекция типа по magic bytes)
├── objectstore.put                        (MinIO)
├── gorm.Create                            (PostgreSQL — otelgorm)
└── queue.publish                          → traceparent в заголовках NATS
        │
        └── job.process                    (worker, продолжение того же трейса)
            ├── gorm.Query / gorm.Update   (PostgreSQL)
            ├── objectstore.stat
            ├── objectstore.presign
            ├── HTTP POST                  (otelhttp → WireMock)
            └── queue.publish_dlq          (только при исчерпании попыток)
```

> **Изменено в фазе 7.** Спаны обращений к БД называет плагин
> `otelgorm` (`gorm.Create`, `gorm.Query`, `gorm.Update`), а спан вызова мока —
> `otelhttp`; собственных имён `db.jobs.*` и `processor.call` в трейсе нет.
> Проверено на стенде: один запрос даёт **единый трейс** от api до WireMock
> (12 спанов на happy path, 30 спанов при двух повторных доставках — контекст
> едет в заголовках сообщения и переживает retry).

Инструментация:
- `otelgin` — HTTP-сервер;
- `otelgorm` / GORM plugin — SQL-запросы;
- `otelhttp` — исходящие вызовы мока и MinIO;
- ручная пропагация контекста через заголовки NATS (`propagation.TraceContext`).

Sampling: `parentbased_traceidratio`, `OTEL_TRACES_SAMPLER_ARG=1.0` в dev,
`0.1` в prod (через values Helm).

### 9.3 Метрики (Prometheus)

**HTTP (RED):**
```
http_requests_total{method,route,status}
http_request_duration_seconds{method,route}     histogram
http_request_size_bytes                          histogram
```

**Бизнес-метрики:**
```
jobs_created_total{type}
jobs_completed_total{type,status}                # succeeded|failed|dead_letter
job_processing_duration_seconds{type}            histogram
job_queue_wait_seconds{type}                     histogram  # queued → processing
job_attempts_total{type,outcome}
job_payload_bytes{type}                          histogram
```

**Инфраструктурные:**
```
queue_pending_messages{stream,consumer}          gauge   # глубина очереди
queue_redelivered_total
dlq_messages_total
processor_call_duration_seconds{scenario}        histogram
processor_calls_total{status_code}
objectstore_operation_duration_seconds{op}
db_connections_in_use
```

Плюс стандартные `go_*` и `process_*` из клиентской библиотеки.

> **Подтверждено в фазе 7.** Все 16 метрик реализованы с этими именами и
> лейблами; совпадение проверяется тестом
> `TestExposedMetricNamesMatchTheDesign` на реальном скрейпе `/metrics`.
> Метрики строятся на OTel Meter API, а prometheus-экспортёр настроен
> опциями `WithTranslationStrategy(UnderscoreEscapingWithoutSuffixes)`,
> `WithoutScopeInfo()` и `WithoutTargetInfo()` — иначе он добавил бы к именам
> суффиксы единиц (`_seconds_total` и подобные) и они разошлись бы с этим
> разделом. `queue_pending_messages` экспортирует воркер, опрашивая
> `ConsumerInfo().NumPending` раз в `QUEUE_DEPTH_INTERVAL` (15 s).

### 9.4 Логи

Формат — структурированный JSON (`log/slog` с JSON handler), stdout:

```json
{
  "time": "2026-08-13T10:00:03.412Z",
  "level": "INFO",
  "msg": "job processed",
  "service": "worker",
  "job_id": "018f4a2e-...",
  "type": "image",
  "attempt": 1,
  "duration_ms": 812,
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "span_id": "00f067aa0ba902b7"
}
```

Наличие `trace_id` в каждой строке даёт переход **Loki → Jaeger** одним кликом
(через `derivedFields` в datasource Grafana).

Правила: никаких секретов и содержимого файлов в логах; имена файлов
логируются как есть, но `download_url` (presigned) — только с обрезанной подписью.

### 9.5 Дашборды Grafana (provisioning из JSON)

1. **API Overview** — RPS, latency p50/p95/p99, error rate, размеры аплоадов.
2. **Processing Pipeline** — глубина очереди, время ожидания, длительность
   обработки по типам, throughput, redelivery rate, DLQ counter.
3. **External Processor** — latency и коды ответов мока, распределение сценариев.
4. **Runtime & Infra** — goroutines, GC, heap, DB pool, реплики подов.

### 9.6 Health probes

- `/healthz` (liveness) — 200, если процесс жив; без внешних зависимостей.
- `/readyz` (readiness) — параллельная проверка PG (`SELECT 1`), MinIO
  (`BucketExists`), NATS (`Status()==CONNECTED`) с общим таймаутом 2s.
  Возвращает `503` с детализацией по каждой зависимости.
- Воркер поднимает отдельный HTTP-порт (`:8081`) только для probes и `/metrics`.

---

## 10. Масштабирование и деплой

### 10.1 Docker

Multi-stage сборки, два образа (`api`, `worker`):

```
FROM golang:1.23-alpine AS builder    → CGO_ENABLED=0, -ldflags "-s -w -X main.version=..."
FROM gcr.io/distroless/static:nonroot → non-root, без shell, минимальный CVE-surface
```

Целевой размер образа — < 25 MB.

> **Изменено в фазе 8.** Фактический размер образов api и worker — **40 MB**
> при цели 25 MB; расхождение принято осознанно и разобрано в
> `docs/adr/0019`: 25 MB недостижимы без отказа от OpenTelemetry SDK,
> драйверов GORM/pgx, клиентов MinIO и NATS, то есть от требований самого
> документа. Сжимать дальше было бы можно только `upx`, ценой затруднённой
> отладки.
>
> Файлов сборки два, а не три: **один корневой `Dockerfile`** со стадиями
> `prod-api`, `prod-worker`, `prod-migrate` и `prod-wiremock` — общая стадия
> `builder` собирает оба бинаря за один проход (`docs/adr/0010`). Стадии
> `prod-migrate` и `prod-wiremock` появились в фазе 9: в k8s bind-mount'ов
> из compose нет, поэтому SQL-миграции и маппинги мока едут внутри образов
> (`docs/adr/0021`).

### 10.2 Docker Compose (локальная разработка)

Стек поднимается двумя контурами, у каждого своя задача:

| Контур | Команда | Что поднимается |
|---|---|---|
| **dev** | `make up` | `api` и `worker` под `air` (live-reload), `postgres`, `minio` + `createbuckets`, `nats`, `wiremock`, прогон миграций — 7 контейнеров, без наблюдаемости |
| **prod** | `make up-prod` | то же плюс `api` ×2 и `worker` ×2 из distroless-образов за `nginx`, `otel-collector`, `jaeger`, `prometheus`, `loki`, `alloy`, `grafana` — 13 контейнеров |

Все зависимости — с `healthcheck` и `depends_on: condition: service_healthy`.

> **Изменено в фазах 8 и 9.** Файлов три: базовый `docker-compose.yml`
> (dev-контур и инфраструктура), overlay `docker-compose.prod.yml` (реплики
> за nginx и весь стек наблюдаемости) и `docker-compose.e2e.yml` — контур,
> который поднимают себе сами e2e-тесты, под отдельным именем проекта и на
> сдвинутых портах, чтобы прогон не мешал уже поднятому стенду
> (`docs/adr/0018`, `docs/adr/0020`, `docs/adr/0022`).
>
> Стек наблюдаемости живёт в **prod-контуре**, а не в отдельном профиле:
> целей `make up-obs` / `make up-prod-obs` нет. Сборщик логов — Alloy.

### 10.3 Helm chart

```
deploy/helm/payload-service/
├── Chart.yaml                 # dependencies: postgresql, minio, nats — под condition
├── Chart.lock                 # архивы subchart'ов восстанавливает `make helm-deps`
├── values.yaml                # dev-значения (с subchart'ами инфраструктуры)
├── values-prod.yaml           # prod (внешние БД/хранилище/брокер, existingSecret, TLS)
└── templates/
    ├── api-deployment.yaml    ├── api-service.yaml      ├── api-hpa.yaml
    ├── worker-deployment.yaml ├── worker-service.yaml   ├── worker-hpa.yaml
    ├── configmap.yaml         ├── secret.yaml           ├── ingress.yaml
    ├── pdb.yaml               ├── servicemonitor.yaml   ├── migration-job.yaml
    ├── serviceaccount.yaml    ├── networkpolicy.yaml    ├── wiremock.yaml
    ├── _helpers.tpl           ├── NOTES.txt             └── tests/
```

**Ключевые практики в манифестах:**
- `migration-job.yaml` — Helm hook `pre-install,pre-upgrade`, прогоняет
  golang-migrate до старта подов;
- `RollingUpdate` c `maxUnavailable: 0`, `maxSurge: 1`;
- `terminationGracePeriodSeconds: 60` + graceful shutdown (см. 10.5);
- `topologySpreadConstraints` — распределение реплик по зонам/нодам;
- `PodDisruptionBudget: minAvailable: 1`;
- `securityContext`: `runAsNonRoot`, `readOnlyRootFilesystem`,
  `allowPrivilegeEscalation: false`, `drop: [ALL]`;
- `ServiceMonitor` для Prometheus Operator.

> **Изменено в фазе 9** (`docs/adr/0021`). Что добавилось сверх схемы:
> `startupProbe` у обоих сервисов, `emptyDir` на `/tmp` (без него
> `readOnlyRootFilesystem` не даёт писать даже временные файлы),
> `checksum/config` на подах — иначе правка ConfigMap не доезжает до
> процессов, — и `proxy-body-size: 0` на ingress, иначе аплоад режет
> контроллер, а не наш лимит.
>
> Переключатель `migration.hook`: в prod миграция — Helm-hook
> `pre-install,pre-upgrade`, в dev — обычный Job с initContainer. Причина в
> том, что хуки выполняются **раньше** subchart'ов, Secret'а и
> ServiceAccount'а релиза, и установка с встроенной БД вставала бы насмерть.
>
> **Ограничение честности ради:** `helm lint` и `helm template` проходят на
> обоих values-файлах, но `helm install` в живом кластере **не проверялся** —
> ни kind, ни minikube в окружении не было.

### 10.4 Автомасштабирование (HPA)

| Компонент | min | max | Триггеры |
|---|---|---|---|
| `api` | 2 | 10 | CPU 70%, Memory 80% |
| `worker` | 2 | 20 | CPU 70%, Memory 80% |

`behavior`: scaleUp — быстро (60s stabilization), scaleDown — консервативно
(300s stabilization), чтобы не убивать воркеры в середине обработки.

Ресурсы: `api` — requests `100m/128Mi`, limits `500m/512Mi`;
`worker` — requests `200m/256Mi`, limits `1000m/1Gi` (видео тяжелее).

> Масштабирование по **глубине очереди** (KEDA) — более точный триггер для
> воркеров, но требует дополнительного оператора в кластере. Осознанно
> отложено, см. ADR-008; метрика `queue_pending_messages` уже экспортируется,
> так что переход к KEDA не потребует изменений в коде.

### 10.5 Graceful shutdown

- `api`: перехват `SIGTERM` → `/readyz` начинает отдавать 503 → пауза
  `SHUTDOWN_DELAY=5s` (чтобы endpoints обновились) → `http.Server.Shutdown(ctx)`
  с таймаутом 30s.
- `worker`: перестаёт запрашивать новые сообщения, дообрабатывает текущие
  (до 45s), затем `Drain()` NATS-подписки и выход.
  Необработанные сообщения не теряются — они не были заACKены.

### 10.6 Почему это масштабируется

- Оба сервиса stateless — нет sticky sessions, нет локального состояния;
- файлы в общем S3, а не на диске пода;
- очередь развязывает приём и обработку (буфер при всплесках нагрузки);
- воркеры конкурируют за сообщения в WorkQueue-стриме — добавление реплики
  автоматически увеличивает throughput;
- БД — единственный вертикально масштабируемый компонент; при росте нагрузки
  точки развития: read-replica для `GET /jobs`, партиционирование по `created_at`.

---

## 11. Безопасность (в рамках задачи)

Реализовано:
- запуск от non-root, distroless-образ, read-only rootfs;
- лимит размера тела запроса (`http.MaxBytesReader`) — защита от OOM;
- проверка magic bytes, а не доверие `Content-Type` от клиента;
- генерация `object_key` на сервере (UUID), исходное имя файла **не** попадает
  в путь — защита от path traversal;
- presigned URL c коротким TTL (15 минут);
- секреты через k8s Secret / env, не в образе;
- параметризованные запросы (GORM), rate limiting;
- CORS-политика конфигурируема, по умолчанию — deny.

Осознанно **не** реализовано (вне рамок задачи, точки расширения):
аутентификация (API-key middleware — 1 файл, интерфейс уже заложен),
антивирусное сканирование загружаемых файлов, шифрование объектов at-rest,
mTLS между сервисами.

---

## 12. Тестирование

| Уровень | Что покрывает | Инструменты |
|---|---|---|
| **Unit** | валидаторы, детекция типа, классификация ошибок, backoff, маппинг DTO, конфиг | `testing`, `testify`, `gomock` для интерфейсов |
| **Integration** | репозиторий ↔ PostgreSQL, publisher/consumer ↔ NATS, storage ↔ MinIO | `testcontainers-go` (реальные контейнеры, без моков БД) |
| **E2E** | полный сценарий через docker-compose: upload → 202 → polling → succeeded | Go-тесты с тегом `//go:build e2e` + `make test-e2e` |

**Обязательные e2e-сценарии:**
1. Текстовый payload → `succeeded`.
2. Загрузка изображения → `succeeded`, результат содержит `labels`.
3. Загрузка видео (большой файл) → `succeeded` после длительной обработки.
4. Файл сверх лимита → `413`.
5. Недопустимый MIME → `422`.
6. `MOCK_FAILURE_RATE=1.0` → задача проходит 5 попыток → `dead_letter`,
   сообщение появляется в `PAYLOADS_DLQ`.
7. Сценарий `reject` (422 от мока) → `failed` **с первой попытки**, без retry.
8. Повторный `POST` с тем же `Idempotency-Key` → `200` и тот же `job_id`.
9. Убийство воркера в середине обработки → сообщение переотправляется,
   задача завершается успешно (проверка at-least-once + идемпотентности).
10. Проверка, что `/metrics` содержит `jobs_completed_total`, а трейс
    с ожидаемым `trace_id` доступен в Jaeger API.

Целевое покрытие: ≥ 70% по `internal/`.

> **Подтверждено в фазе 10.** Все десять сценариев закрыты тестами один к
> одному и прогнаны дважды подряд без флейков (около 75 s на весь пакет).
> Контур тесты поднимают себе сами и сносят за собой (`docs/adr/0022`).
> Фактическое покрытие — **85.1%** при пороге 70%: `make coverage` считает
> его с тегом `integration` и `-coverpkg=./internal/...` и сам валит прогон
> ниже `COVERAGE_MIN`.
>
> Уточнение по инструментам: моки интерфейсов написаны вручную, `gomock` не
> подключался — на такое число интерфейсов генератор не окупается.
> Инфраструктура в integration-тестах не мокается нигде: PostgreSQL, MinIO,
> NATS и WireMock поднимаются реальными контейнерами через testcontainers.
> `make test-e2e` требует Docker и поэтому в `make test` не входит.

---

## 13. Конфигурация

Все параметры — через переменные окружения (12-factor), парсинг в
`internal/config` с валидацией на старте (fail-fast при отсутствии обязательных).

> **Изменено по ходу всех фаз.** Ниже — исходный, сокращённый перечень.
> **Актуальный и полный список живёт в `.env.example`**, с комментарием к
> каждой переменной; он же используется как файл конфигурации стенда.
> Правило «никаких захардкоженных таймаутов, лимитов и адресов в коде»
> соблюдено буквально, поэтому переменных стало примерно вдвое больше:
> добавились параметры HTTP-слоя (`SHUTDOWN_DELAY`, `READYZ_TIMEOUT`,
> `POLL_RETRY_AFTER`, `PROBLEM_BASE_URL`, `CORS_*`, `RATE_LIMIT_CREATE_*`,
> `RATE_LIMIT_IDLE_TTL`, `LIST_*_LIMIT`), хранилища (`S3_PUBLIC_ENDPOINT`,
> `S3_REGION`, `S3_PART_SIZE`), брокера (см. врезку в 7.1), воркера
> (`WORKER_HTTP_PORT`, `WORKER_DRAIN_TIMEOUT`, `QUEUE_DEPTH_INTERVAL`),
> процессора (`MOCK_REJECT_RATE`, `PROCESSOR_MAX_RESPONSE_BYTES`,
> `PROCESSOR_MAX_IDLE_CONNS_PER_HOST`) и стенда (версии образов, `HOST_*`
> порты, `API_REPLICAS`, `WORKER_REPLICAS`, `TRUSTED_PROXIES_PROD`).
>
> `OTEL_EXPORTER_OTLP_ENDPOINT` в `.env.example` **пуст намеренно**: в
> dev-контуре коллектора нет, и экспортёр только сорил бы ошибками доставки;
> адрес подставляет prod-контур.

```bash
# --- Общее ---
APP_ENV=dev                       # dev | prod
LOG_LEVEL=info                    # debug | info | warn | error
SERVICE_NAME=payload-api          # payload-api | payload-worker

# --- HTTP ---
HTTP_PORT=8080
HTTP_READ_TIMEOUT=30s
HTTP_WRITE_TIMEOUT=30s
SHUTDOWN_TIMEOUT=30s
TRUSTED_PROXIES=10.0.0.0/8

# --- Лимиты ---
MAX_UPLOAD_BYTES=536870912        # 512 MiB
MAX_TEXT_BYTES=1048576            # 1 MiB
ALLOWED_MIME_DOCUMENT=application/pdf,application/msword,text/plain
ALLOWED_MIME_IMAGE=image/jpeg,image/png,image/webp,image/gif
ALLOWED_MIME_VIDEO=video/mp4,video/quicktime,video/webm

# --- Rate limit ---
RATE_LIMIT_RPS=10
RATE_LIMIT_BURST=20

# --- PostgreSQL ---
POSTGRES_DSN=postgres://app:app@postgres:5432/payloads?sslmode=disable
DB_MAX_OPEN_CONNS=25
DB_MAX_IDLE_CONNS=5
DB_CONN_MAX_LIFETIME=30m

# --- MinIO / S3 ---
S3_ENDPOINT=minio:9000
S3_ACCESS_KEY=minioadmin
S3_SECRET_KEY=minioadmin
S3_BUCKET=payloads
S3_USE_SSL=false
S3_PRESIGN_TTL=15m

# --- NATS JetStream ---
NATS_URL=nats://nats:4222
NATS_STREAM=PAYLOADS
NATS_DLQ_STREAM=PAYLOADS_DLQ
NATS_CONSUMER=worker-durable
NATS_ACK_WAIT=120s
NATS_MAX_DELIVER=5

# --- Worker ---
WORKER_CONCURRENCY=8
WORKER_FETCH_BATCH=16

# --- Внешний сервис обработки (мок) ---
PROCESSOR_BASE_URL=http://wiremock:8080
PROCESSOR_TIMEOUT=30s
MOCK_FAILURE_RATE=0.10
MOCK_TIMEOUT_RATE=0.05
MOCK_SLOW_RATE=0.10

# --- OpenTelemetry ---
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
OTEL_SERVICE_NAME=payload-api
OTEL_TRACES_SAMPLER=parentbased_traceidratio
OTEL_TRACES_SAMPLER_ARG=1.0
```

---

## 14. Структура репозитория

Фактическая раскладка (расхождения с первоначальной схемой — во врезке ниже):

```
payload-service/
├── cmd/
│   ├── api/main.go                  # HTTP-сервер
│   └── worker/main.go               # JetStream consumer
├── internal/
│   ├── config/                      # env parsing + validation
│   ├── domain/                      # Job, Status, PayloadType, доменные ошибки
│   ├── httpapi/
│   │   ├── router.go, probe_router.go
│   │   ├── handler/                 # jobs.go, health.go
│   │   ├── middleware/              # recovery, request_id, logging, metrics,
│   │   │                            # errors, cors, maxbody, ratelimit
│   │   └── dto/                     # request/response структуры + Problem Details
│   ├── service/                     # JobService — оркестрация (upload→db→publish)
│   ├── repository/postgres/         # GORM модели + репозиторий
│   ├── objectstore/                 # MinIO-клиент (Put streaming, Presign, Stat)
│   ├── queue/nats/                  # Publisher, Consumer, настройка стримов
│   ├── processor/                   # HTTP-клиент внешнего сервиса
│   │   └── processortest/           # мок-реализация для unit-тестов воркера
│   ├── observability/               # otel init, logger, metrics registry
│   ├── testsupport/                 # общие помощники тестов (testcontainers)
│   └── worker/                      # обработчик сообщения, retry/DLQ логика
├── migrations/
│   ├── 000001_init.up.sql / .down.sql
│   ├── 000002_job_events.up.sql / .down.sql
│   └── embed.go                     # те же файлы для тестов и образа миграций
├── deploy/
│   ├── nginx/                       # балансировщик prod-контура
│   ├── scripts/smoke.sh
│   ├── wiremock/mappings/*.json, __files/*
│   ├── observability/
│   │   ├── otel-collector-config.yaml
│   │   ├── prometheus.yml, loki-config.yaml
│   │   ├── alloy/config.alloy
│   │   └── grafana/{dashboards,provisioning}/
│   └── helm/payload-service/
├── test/
│   ├── e2e/                         # 10 сценариев раздела 12
│   └── fixtures/                    # sample.txt, sample.jpg, sample.pdf, sample.mp4
├── docs/
│   ├── openapi.yaml                 # контракт API (OpenAPI 3.1)
│   ├── adr/0001..0023-*.md
│   └── diagrams/                    # компоненты, happy path, retry/DLQ, состояния
├── Dockerfile                       # multi-stage: dev, test, builder, prod-*
├── docker-compose.yml               # dev-контур
├── docker-compose.prod.yml          # overlay: реплики за nginx + наблюдаемость
├── docker-compose.e2e.yml           # контур e2e-тестов
├── Makefile
├── go.mod
├── .golangci.yml
├── redocly.yaml                     # правила валидации openapi.yaml
├── .env.example
├── SYSTEM_DESIGN.md                 # этот документ
├── CLAUDE.md
├── TODO.md
└── README.md
```

> **Изменено в фазах 0, 1, 9, 10 и 11.** Четыре отличия от первоначальной
> схемы:
>
> 1. **`Dockerfile` и compose-файлы — в корне**, а не в `deploy/docker/` и
>    `deploy/compose/`: один multi-stage `Dockerfile` вместо двух собирает
>    оба бинаря за один проход (`docs/adr/0010`).
> 2. **`SYSTEM_DESIGN.md` остался в корне**, рядом с `README.md` и
>    `CLAUDE.md`, а не переехал в `docs/` (`docs/adr/0023`).
> 3. **Каталога `test/integration/` нет:** integration-тесты лежат рядом с
>    кодом, который проверяют (`internal/**/*_integration_test.go` под тегом
>    `//go:build integration`) — так им доступны внутренние детали пакета, и
>    тест не отрывается от реализации при переименованиях.
> 4. **ADR не девять, а двадцать три**: сверх запланированных решений
>    проектирования задокументированы решения, принятые по ходу реализации
>    (см. раздел 15).

---

## 15. Architecture Decision Records

Каждое решение оформляется отдельным ADR (`docs/adr/`) в формате
*Контекст → Решение → Альтернативы → Последствия*:

**Решения проектирования** (приняты до реализации):

| ADR | Решение |
|---|---|
| 0001 | Асинхронная обработка через очередь вместо синхронной |
| 0002 | NATS JetStream вместо Kafka/RabbitMQ |
| 0003 | Файлы в S3-совместимом хранилище, а не в БД |
| 0004 | Multipart upload через API вместо presigned URL для клиента |
| 0005 | Polling статуса вместо webhook/WebSocket |
| 0006 | WireMock как мок внешнего сервиса вместо in-process stub |
| 0007 | In-memory rate limiting (per-pod) вместо распределённого |
| 0008 | HPA по CPU/Memory вместо KEDA по глубине очереди |
| 0009 | Отказ от аутентификации в рамках тестового задания |

**Решения, принятые по ходу реализации.** Каждое отклонение от этого
документа оформлялось отдельным ADR до того, как попадало в код, — как
требует `CLAUDE.md`:

| ADR | Фаза | Решение |
|---|---|---|
| 0010 | 0 | `Dockerfile` и `docker-compose.yml` в корне репозитория |
| 0011 | 3 | Параметры JetStream в env и ключ дедупликации сообщений |
| 0012 | 4 | Конфигурация HTTP-слоя сверх раздела 13 и правило детекции MIME |
| 0013 | 4 | Переход `queued → failed` для задачи, не попавшей в очередь |
| 0014 | 5 | Клиент внешнего сервиса обработки и розыгрыш сценариев мока |
| 0015 | 6 | Модель исполнения воркера: самовосстановление, границы, подтверждения |
| 0016 | 7 | Конвейер метрик и инструментация библиотек |
| 0017 | 7 | Стек наблюдаемости в Compose: отдельный профиль и сбор логов |
| 0018 | 8 | Prod-контур compose: overlay-файл, реплики и nginx |
| 0019 | 8 | Размер образа 40 MB вместо целевых 25 MB |
| 0020 | 8 | Наблюдаемость живёт в prod-контуре (частично заменяет 0017) |
| 0021 | 9 | Раскладка Helm chart, зависимости и доставка данных в поды |
| 0022 | 10 | E2E-контур: кто его поднимает и как включаются сбойные сценарии |
| 0023 | 11 | `SYSTEM_DESIGN.md` остаётся в корне репозитория |

---

## 16. Критерии приёмки

- [x] `make up` поднимает весь стек одной командой; `make smoke` проходит зелёным.
      Проверено с нуля (`down -v`) на обоих контурах: `make up` и `make up-prod`.
- [x] `curl -F file=@sample.jpg localhost:8080/api/v1/jobs` → `202` + `job_id`.
- [x] Через несколько секунд `GET /api/v1/jobs/{id}` → `succeeded` + `result`.
- [x] Запуск нескольких реплик воркера → задачи распределяются между ними.
      Проверено на двух репликах prod-контура: обе берут задачи из очереди
      (видно в логах и по `upstream_addr` nginx).
- [x] В Jaeger виден **единый трейс** от HTTP-запроса до вызова мока —
      12 спанов на happy path, 30 при двух повторных доставках.
- [x] В Grafana все 4 дашборда наполнены данными: все 24 панели возвращают
      серии (каждый PromQL прогнан через Prometheus API).
- [x] В Loki логи фильтруются по `trace_id` и переходят в Jaeger по клику
      (`derivedFields`), обратный переход — через `tracesToLogsV2`.
- [x] `MOCK_FAILURE_RATE=1.0` → задача уходит в `dead_letter` после ровно 5
      попыток с задержками `5s → 15s → 60s → 300s`; сообщение появляется в
      `PAYLOADS_DLQ`, счётчики видны на дашборде.
- [x] `helm template` и `helm lint` проходят без ошибок на обоих
      values-файлах.
      ⚠️ `helm install` **в живом кластере не проверялся** — ни kind, ни
      minikube в окружении нет. Единственный непроверенный критерий.
- [x] `make test` (unit + integration) и `make test-e2e` — зелёные, три
      прогона подряд без флейков; покрытие `internal/` — 85.1%.
- [x] `golangci-lint run` — без замечаний.
- [x] README позволяет запустить проект «с нуля» за ≤ 5 минут.
