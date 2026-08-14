# Payload Processing Service

Backend-сервис на Go, который принимает payload — текст, документ,
изображение или видео, — сохраняет файл в S3-совместимом хранилище и ставит
задачу в очередь. Отдельный воркер разбирает очередь и передаёт задачу во
внешний сервис обработки (в этом проекте он замокан на WireMock). Клиент
получает `202 Accepted` с идентификатором задачи сразу, а результат забирает
опросом — обработка не держит HTTP-соединение и не зависит от того, сколько
она займёт: от 50 миллисекунд для текста до десяти секунд для видео.

Всё, что делает сервис интересным, лежит между этими двумя шагами:
потоковая загрузка файла без буферизации в памяти, определение типа по magic
bytes, идемпотентность по `Idempotency-Key`, компенсации при отказе одной из
трёх систем хранения, retry с экспоненциальным backoff и dead-letter-очередью,
идемпотентный воркер при at-least-once-доставке и сквозной трейс, который не
рвётся на границе очереди. Оба процесса — `api` и `worker` — не хранят
состояния и масштабируются независимо.

- **Спецификация:** [`SYSTEM_DESIGN.md`](SYSTEM_DESIGN.md)
- **Контракт API:** [`docs/openapi.yaml`](docs/openapi.yaml) (OpenAPI 3.1)
- **Решения и их обоснования:** [`docs/adr/`](docs/adr/) — 23 ADR
- **Диаграммы:** [`docs/diagrams/`](docs/diagrams/)

---

## Как это устроено

```mermaid
graph LR
    Client([Клиент])

    subgraph app["Приложение — stateless"]
        API["api<br/>REST, N реплик"]
        Worker["worker<br/>consumer, M реплик"]
    end

    subgraph data["Хранилища"]
        PG[("PostgreSQL<br/>jobs, job_events")]
        MinIO[("MinIO<br/>payloads")]
        NATS["NATS JetStream<br/>PAYLOADS + DLQ"]
    end

    Mock["WireMock<br/>внешний обработчик"]

    Client -->|"POST /api/v1/jobs"| API
    Client -->|"GET /api/v1/jobs/{id}"| API
    API --> MinIO
    API --> PG
    API -->|"publish + traceparent"| NATS
    NATS -->|"pull"| Worker
    Worker -->|"presigned URL"| MinIO
    Worker -->|"POST /process"| Mock
    Worker --> PG
```

Подробные схемы — [компоненты](docs/diagrams/components.md),
[успешный путь](docs/diagrams/sequence-happy-path.md),
[retry и DLQ](docs/diagrams/sequence-retry-dlq.md),
[машина состояний](docs/diagrams/job-state-machine.md).

---

## Быстрый старт

Нужны только **Docker** с плагином Compose и **make**. Go на хосте не
требуется — сборка идёт в контейнере.

```bash
git clone https://github.com/oooiik/payload-service.git
cd payload-service
cp .env.example .env      # значения по умолчанию рабочие, править не нужно
make up                   # поднять стек (7 контейнеров)
make smoke                # проверить: загрузка → succeeded → /metrics
```

`make smoke` создаёт задачу, дожидается статуса `succeeded` и проверяет, что
счётчики появились в `/metrics` у обоих сервисов. Если он прошёл — стенд
работает.

С прогретыми образами это занимает около минуты, на холодной машине —
несколько минут (скачиваются образы и компилируются оба бинаря).

### Два контура

| Команда | Что поднимает | Когда нужен |
|---|---|---|
| `make up` | api и worker под live-reload, PostgreSQL, MinIO, NATS, WireMock, миграции — **7 контейнеров** | разработка, быстрый прогон |
| `make up-prod` | то же, но api ×2 и worker ×2 из distroless-образов за nginx, плюс Jaeger, Prometheus, Loki, Alloy, Grafana — **13 контейнеров** | наблюдаемость, проверка масштабирования |
| `make down` | останавливает любой контур | |

Порты у контуров одинаковые, поэтому `make smoke` и все примеры ниже работают
и там, и там.

```bash
make up-prod    # для всего, что связано с трейсами и дашбордами
make logs-prod  # логи всех реплик и nginx
```

---

## Куда смотреть

| Что | Адрес | Контур |
|---|---|---|
| API | http://localhost:8080/api/v1/jobs | оба |
| Probes и метрики api | http://localhost:8080/healthz, `/readyz`, `/metrics` | оба |
| Probes и метрики воркера | http://localhost:8081/healthz, `/readyz`, `/metrics` | оба |
| MinIO console | http://localhost:9001 (`minioadmin` / `minioadmin`) | оба |
| WireMock | http://localhost:8082/\_\_admin/mappings | оба |
| NATS monitoring | http://localhost:8222 | оба |
| **Grafana** | http://localhost:3000 (`admin` / `admin`) | только `up-prod` |
| **Jaeger** | http://localhost:16686 | только `up-prod` |
| **Prometheus** | http://localhost:9090 | только `up-prod` |
| Loki | http://localhost:3100 | только `up-prod` |
| Alloy UI | http://localhost:12345 | только `up-prod` |

Все порты меняются переменными `HOST_*` в `.env`.

---

## Примеры запросов

### Текстовый payload

```bash
curl -sS -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"text":"Текст для обработки"}'
```

```json
{
  "id": "018f4a2e-7c3d-4b1a-9f65-2d0c8e5a1b74",
  "type": "text",
  "status": "queued",
  "created_at": "2026-08-14T10:00:00Z",
  "links": { "self": "/api/v1/jobs/018f4a2e-7c3d-4b1a-9f65-2d0c8e5a1b74" }
}
```

### Файл (и необязательный текст к нему)

```bash
curl -sS -X POST http://localhost:8080/api/v1/jobs \
  -F file=@test/fixtures/sample.jpg \
  -F text='Контекст к изображению'
```

Тип определяется по содержимому файла, а не по расширению и не по тому, что
заявил клиент. Поле `text` можно отправить и до файла, и после него.

### Идемпотентность

```bash
KEY=$(uuidgen)
curl -sS -X POST http://localhost:8080/api/v1/jobs \
  -H "Idempotency-Key: $KEY" -H 'Content-Type: application/json' \
  -d '{"text":"один раз"}' -o /dev/null -w '%{http_code}\n'   # 202

curl -sS -X POST http://localhost:8080/api/v1/jobs \
  -H "Idempotency-Key: $KEY" -H 'Content-Type: application/json' \
  -d '{"text":"один раз"}' -o /dev/null -w '%{http_code}\n'   # 200, тот же job_id
```

### Статус и результат

```bash
JOB=018f4a2e-7c3d-4b1a-9f65-2d0c8e5a1b74
curl -sS -i http://localhost:8080/api/v1/jobs/$JOB
```

Пока задача не завершена, `result` равен `null`, а в ответе есть заголовок
`Retry-After: 2` — подсказка, через сколько секунд спросить снова.

### Список с фильтрами и пагинацией

```bash
curl -sS 'http://localhost:8080/api/v1/jobs?status=succeeded&type=image&limit=5'
```

Ответ содержит `next_cursor`; чтобы получить следующую страницу, передайте его
обратно в параметре `cursor`. Когда `next_cursor` равен `null` — список
кончился.

### Скачивание исходного файла

```bash
curl -sS -L -o downloaded.jpg http://localhost:8080/api/v1/jobs/$JOB/download
```

Ответ — `302` на presigned URL хранилища с TTL 15 минут; флаг `-L` нужен,
чтобы `curl` прошёл по редиректу.

### Ручной перезапуск

```bash
curl -sS -X POST http://localhost:8080/api/v1/jobs/$JOB/retry
```

Работает для задач в статусе `failed` и `dead_letter`; для любого другого
статуса вернётся `409`. Файл заново загружать не нужно.

### Как выглядит ошибка

Любая ошибка — документ RFC 9457 Problem Details с `trace_id` в теле **и** в
заголовке `X-Trace-Id`:

```bash
curl -sS -i -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' -d '{"text":""}'
```

```json
{
  "type": "https://docs.example.com/errors/validation-error",
  "title": "Bad Request",
  "status": 400,
  "detail": "service: request carries neither text nor a file: invalid request",
  "instance": "/api/v1/jobs",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"
}
```

По этому `trace_id` запрос находится и в Jaeger, и в Loki.

---

## Что смотреть проверяющему

Три сюжета, ради которых стоит поднять стенд. Все — на prod-контуре
(`make up-prod`), потому что наблюдаемость живёт там.

### 1. Сквозной трейс: api → NATS → worker → WireMock

```bash
make up-prod
curl -sS -X POST http://localhost:8080/api/v1/jobs \
  -F file=@test/fixtures/sample.jpg
```

1. Откройте **Jaeger**: http://localhost:16686
2. Service → `payload-api`, Find Traces.
3. Верхний трейс — один, а не два: в нём есть спаны **обоих** сервисов.
   `POST /api/v1/jobs` → `validate.payload` → `objectstore.put` →
   `gorm.Create` → `queue.publish`, и следом `job.process` от
   `payload-worker` с вызовом WireMock.

Трейс не рвётся на границе очереди потому, что `traceparent` едет в
заголовках сообщения NATS. Это же справедливо для повторных доставок: при
ретраях в одном трейсе появляется несколько спанов `job.process`.

**Логи по тому же трейсу.** Скопируйте `trace_id` из Jaeger, откройте
**Grafana** → Explore → источник Loki и выполните:

```
{trace_id="<вставьте trace_id>"}
```

Найдутся записи обоих сервисов: `job accepted` от `payload-api` и
`job processed` от `payload-worker`. Обратный переход — из строки лога в
Jaeger по кнопке рядом с `trace_id`.

### 2. Воспроизвести dead-letter

Задача должна пройти ровно 5 попыток с задержками `5s → 15s → 60s → 300s`,
после чего уйти в `dead_letter` и появиться в DLQ-стриме. Полный цикл занимает
около 6,5 минут, поэтому для быстрой проверки заодно укоротите backoff —
ровно так же поступают e2e-тесты:

```bash
cp .env .env.backup

# 1. Мок отвечает 503 на каждый запрос. Остальные сценарии надо обнулить:
#    ставки разыгрываются одним броском, и их сумма не должна превышать 1 —
#    иначе конфигурация не пройдёт валидацию и воркер не стартует
sed -i 's/^MOCK_FAILURE_RATE=.*/MOCK_FAILURE_RATE=1.0/;
        s/^MOCK_TIMEOUT_RATE=.*/MOCK_TIMEOUT_RATE=0/;
        s/^MOCK_SLOW_RATE=.*/MOCK_SLOW_RATE=0/' .env

# 2. Короткий backoff. Heartbeat обязан быть меньше половины ack-окна,
#    а ack-окно равно первому элементу backoff (см. предупреждение о
#    NATS_BACKOFF ниже) — поэтому меняем и его
sed -i 's/^NATS_BACKOFF=.*/NATS_BACKOFF=2s,3s,5s,8s/;
        s/^NATS_HEARTBEAT_INTERVAL=.*/NATS_HEARTBEAT_INTERVAL=500ms/' .env

# 3. Пересоздать воркер с новыми настройками
docker compose up -d --force-recreate worker

# 4. Создать задачу
JOB=$(curl -sS -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' -d '{"text":"обречённая задача"}' \
  | grep -o '"id":"[^"]*"' | cut -d'"' -f4)

# 5. Смотреть, как она проходит попытки
watch -n2 "curl -sS http://localhost:8080/api/v1/jobs/$JOB"
```

Примерно через 30 секунд статус станет `dead_letter`, `attempts` — `5`, а в
поле `error` будет причина: `processor: service answered 503 … retryable
error`. Попытки видны и в логе воркера (`docker compose logs -f worker`):
записи `job failed, scheduling a retry` с растущим `attempt` и полем
`retry_in`, равным очередной задержке backoff.

Сообщение в dead-letter-стриме:

```bash
curl -sS 'http://localhost:8222/jsz?streams=1' | grep -A 12 '"PAYLOADS_DLQ"' | grep -E 'name|messages'
#           "name": "PAYLOADS_DLQ",
#             "messages": 1,
```

На дашборде **Processing Pipeline** в Grafana это видно как рост
`queue_redelivered_total` и `dlq_messages_total`.

Вернуть стенд в норму:

```bash
mv .env.backup .env
docker compose up -d --force-recreate worker
```

### 3. Убедиться в масштабируемости

```bash
make up-prod API_REPLICAS=3 WORKER_REPLICAS=3
```

Число реплик передаётся **аргументом make**, а не переменной окружения:
Makefile подключает `.env`, и его значения перекрыли бы переменную окружения.

- **Балансировка входящих:** в логах nginx поле `upstream` показывает разные
  адреса реплик api.
  ```bash
  docker compose -f docker-compose.yml -f docker-compose.prod.yml logs nginx \
    | grep -o '"upstream":"[^"]*"' | sort | uniq -c
  #       3 "upstream":"192.168.48.13:8080"
  #       8 "upstream":"192.168.48.15:8080"
  #       1 "upstream":"192.168.48.17:8080"
  ```
- **Распределение работы:** создайте десяток задач подряд и посмотрите, какие
  реплики воркера их взяли.
  ```bash
  for i in $(seq 1 10); do
    curl -sS -X POST http://localhost:8080/api/v1/jobs \
      -H 'Content-Type: application/json' -d "{\"text\":\"job $i\"}" -o /dev/null
  done
  docker compose -f docker-compose.yml -f docker-compose.prod.yml logs worker \
    | grep 'job processed' | awk '{print $1}' | sort | uniq -c
  #       4 worker-1
  #       4 worker-2
  #       4 worker-3
  ```
  Задачи расходятся между репликами: стрим `PAYLOADS` работает в режиме
  WorkQueue, и сообщение достаётся ровно одному воркеру.
- **Скрейп всех реплик:** Prometheus → Status → Targets — цели обнаруживаются
  через DNS, поэтому в списке видны все реплики api и воркера.

---

## Тесты

```bash
make test              # unit, с -race
make test-integration  # на реальных контейнерах (testcontainers): PG, MinIO, NATS, WireMock
make test-e2e          # 10 сценариев раздела 12 — поднимает свой контур и сносит его за собой
make coverage          # покрытие internal/ с проверкой порога (сейчас 85.1% при пороге 70%)
make lint              # golangci-lint в контейнере
make openapi-validate  # проверка docs/openapi.yaml
```

Инфраструктура в интеграционных тестах не мокается: PostgreSQL, MinIO, NATS и
WireMock поднимаются настоящими контейнерами. `make test-e2e` требует Docker и
потому не входит в `make test`; свой контур он поднимает под отдельным именем
проекта и на сдвинутых портах, так что не мешает уже запущенному `make up`.

E2E покрывают все десять сценариев раздела 12 System Design — от happy path
до убийства воркера посреди обработки видео (проверка at-least-once и
идемпотентности).

---

## Конфигурация

Все параметры — переменные окружения, разбираются в `internal/config` с
валидацией на старте: сервис не запустится с неполной или противоречивой
конфигурацией. Захардкоженных таймаутов, лимитов и адресов в коде нет.

Полный список с комментариями — [`.env.example`](.env.example). Ниже — сводка.

### Приложение

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `APP_ENV` | `dev` | `dev` \| `prod` — влияет на режим Gin |
| `LOG_LEVEL` | `info` | `debug` \| `info` \| `warn` \| `error` |
| `SERVICE_NAME` | `payload-api` | имя сервиса в логах и метриках |

### HTTP

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `HTTP_PORT` | `8080` | порт api |
| `HTTP_READ_TIMEOUT` / `HTTP_WRITE_TIMEOUT` | `30s` | таймауты сервера |
| `SHUTDOWN_TIMEOUT` | `30s` | предел на `Server.Shutdown` |
| `SHUTDOWN_DELAY` | `5s` | пауза между «`/readyz` отдаёт 503» и остановкой listener'а |
| `READYZ_TIMEOUT` | `2s` | общий таймаут проверки зависимостей |
| `POLL_RETRY_AFTER` | `2s` | значение `Retry-After` для незавершённой задачи |
| `PROBLEM_BASE_URL` | `https://docs.example.com/errors` | корень URI в поле `type` ошибок |
| `TRUSTED_PROXIES` | `10.0.0.0/8` | чьему `X-Forwarded-For` доверять |
| `CORS_ALLOWED_ORIGINS` | пусто (deny) | список разрешённых origin'ов |
| `CORS_ALLOWED_METHODS` / `_HEADERS` / `CORS_MAX_AGE` | см. `.env.example` | остальные параметры CORS |

### Лимиты и пагинация

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `MAX_UPLOAD_BYTES` | `536870912` (512 MiB) | предел размера файла |
| `MAX_TEXT_BYTES` | `1048576` (1 MiB) | предел размера текста |
| `ALLOWED_MIME_DOCUMENT` / `_IMAGE` / `_VIDEO` | см. `.env.example` | whitelist'ы типов по группам |
| `LIST_DEFAULT_LIMIT` / `LIST_MAX_LIMIT` | `20` / `100` | размер страницы `GET /jobs` |

### Rate limiting

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` | `10` / `20` | общий лимит на `/api/v1` |
| `RATE_LIMIT_CREATE_RPS` / `_BURST` | `2` / `5` | отдельный лимит на создание задач |
| `RATE_LIMIT_IDLE_TTL` | `10m` | через сколько простоя забывается бакет клиента |

### PostgreSQL

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `POSTGRES_DSN` | `postgres://app:app@postgres:5432/payloads?sslmode=disable` | строка подключения |
| `DB_MAX_OPEN_CONNS` / `DB_MAX_IDLE_CONNS` | `25` / `5` | пул соединений |
| `DB_CONN_MAX_LIFETIME` | `30m` | время жизни соединения |

### MinIO / S3

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `S3_ENDPOINT` | `minio:9000` | адрес хранилища (без схемы) |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | `minioadmin` | учётные данные |
| `S3_BUCKET` | `payloads` | бакет |
| `S3_USE_SSL` | `false` | HTTPS до хранилища |
| `S3_REGION` | `us-east-1` | без него клиент делает лишний `GetBucketLocation` перед каждой подписью |
| `S3_PUBLIC_ENDPOINT` | `localhost:9000` | хост, на который подписывается presigned URL |
| `S3_PRESIGN_TTL` | `15m` | срок жизни ссылки на скачивание |
| `S3_PART_SIZE` | `16777216` (16 MiB) | размер части аплоада — потолок памяти на загрузку |

### NATS JetStream

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `NATS_URL` | `nats://nats:4222` | адрес брокера |
| `NATS_STREAM` / `NATS_DLQ_STREAM` | `PAYLOADS` / `PAYLOADS_DLQ` | имена стримов |
| `NATS_CONSUMER` | `worker-durable` | durable-консьюмер |
| `NATS_MAX_DELIVER` | `5` | число попыток до dead-letter |
| `NATS_BACKOFF` | `5s,15s,60s,300s` | задержки переотправки; записей должно быть строго меньше, чем `NATS_MAX_DELIVER` |
| `NATS_ACK_WAIT` | `120s` | действует **только** при пустом `NATS_BACKOFF` (см. предупреждение ниже) |
| `NATS_HEARTBEAT_INTERVAL` | `2s` | период `msg.InProgress()` во время обработки |
| `NATS_MAX_ACK_PENDING` | `256` | сколько сообщений в работе одновременно |
| `NATS_SUBJECT_PREFIX` | `payloads` | корень subject-пространства |
| `NATS_STREAM_REPLICAS` | `1` | 1 для compose, 3 для k8s |
| `NATS_STREAM_MAX_AGE` / `NATS_DLQ_MAX_AGE` | `24h` / `168h` | сроки хранения |
| `NATS_DEDUP_WINDOW` | `2m` | окно дедупликации по `Nats-Msg-Id` |
| `NATS_CONNECT_TIMEOUT` / `NATS_RECONNECT_WAIT` | `10s` / `2s` | параметры подключения |

> ⚠️ **При непустом `NATS_BACKOFF` сервер JetStream перезаписывает `ack_wait`
> первым элементом таблицы.** На значениях по умолчанию фактическое ack-окно —
> 5 секунд, а не 120. Именно поэтому heartbeat отправляется на **каждой**
> задаче, а не только на видео, и его интервал равен 2 секундам.
> Подробности — [`docs/adr/0011`](docs/adr/0011-nats-parameters-and-dedup-key.md).

### Воркер

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `WORKER_CONCURRENCY` | `8` | сколько задач реплика обрабатывает параллельно |
| `WORKER_FETCH_BATCH` | `16` | размер пачки при выборке из очереди |
| `WORKER_HTTP_PORT` | `8081` | порт probes и `/metrics` |
| `WORKER_DRAIN_TIMEOUT` | `45s` | сколько дообрабатываются взятые задачи при остановке |
| `QUEUE_DEPTH_INTERVAL` | `15s` | период опроса глубины очереди для метрики |

### Внешний сервис обработки и его мок

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `PROCESSOR_BASE_URL` | `http://wiremock:8080` | адрес сервиса обработки |
| `PROCESSOR_TIMEOUT` | `30s` | таймаут вызова |
| `PROCESSOR_MAX_RESPONSE_BYTES` | `1048576` | потолок тела ответа — оно целиком идёт в `jobs.result` |
| `PROCESSOR_MAX_IDLE_CONNS_PER_HOST` | `32` | пул соединений к обработчику |
| `MOCK_FAILURE_RATE` | `0.10` | доля запросов, на которые мок ответит `503` |
| `MOCK_TIMEOUT_RATE` | `0.05` | доля запросов с задержкой 60 s |
| `MOCK_SLOW_RATE` | `0.10` | доля запросов с задержкой 15 s |
| `MOCK_REJECT_RATE` | `0` | доля запросов с `422` (non-retryable) |

> Все четыре ставки разыгрываются **одним броском**, поэтому их сумма не
> должна превышать 1. При всех нулевых значениях поведение мока полностью
> детерминированное — этот режим используют e2e-тесты.

### OpenTelemetry

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | пусто | адрес коллектора; пусто — трейсы не экспортируются, но `trace_id` остаётся в логах и ответах |
| `OTEL_SERVICE_NAME` | `payload-api` | `service.name` в трейсах |
| `OTEL_TRACES_SAMPLER` / `_ARG` | `parentbased_traceidratio` / `1.0` | сэмплирование: 1.0 в dev, 0.1 в prod |

Метрики по OTLP **не** отправляются: Prometheus забирает их скрейпом с
`/metrics` каждой реплики
([`docs/adr/0016`](docs/adr/0016-metrics-pipeline-and-instrumentation.md)).

### Переменные стенда

Версии образов (`GO_VERSION`, `POSTGRES_VERSION`, `MINIO_VERSION`,
`NATS_VERSION`, `WIREMOCK_VERSION`, `NGINX_VERSION`, версии стека
наблюдаемости), публикуемые на хост порты `HOST_*`, число реплик
`API_REPLICAS` / `WORKER_REPLICAS` и `TRUSTED_PROXIES_PROD` в приложение не
попадают — они нужны только Docker Compose. Все перечислены в
`.env.example` во втором блоке.

---

## Масштабирование и деплой в Kubernetes

Оба процесса stateless: файлы лежат в общем объектном хранилище, состояние —
в PostgreSQL, работа раздаётся через WorkQueue-стрим. Добавление реплики
воркера немедленно увеличивает пропускную способность, потому что сообщение
достаётся ровно одному потребителю.

```bash
make helm-deps      # скачать subchart'ы postgresql, minio, nats
make helm-lint      # проверить чарт на dev- и prod-значениях
make helm-template  # отрендерить манифесты обоих контуров

helm install payload-service deploy/helm/payload-service          # dev: со своей инфраструктурой
helm install payload-service deploy/helm/payload-service \
  -f deploy/helm/payload-service/values-prod.yaml                 # prod: внешние БД, хранилище, брокер
```

Что даёт чарт:

- **HPA**: api 2–10 реплик, worker 2–20, по CPU 70% и памяти 80%; `behavior`
  асимметричен — растём быстро, сжимаемся медленно, чтобы не срезать воркеры
  посреди обработки видео;
- **безопасные поды**: `runAsNonRoot`, `readOnlyRootFilesystem`,
  `allowPrivilegeEscalation: false`, `drop: [ALL]`, distroless-образ;
- **обновление без простоя**: `RollingUpdate` с `maxUnavailable: 0`,
  `terminationGracePeriodSeconds: 60` и graceful shutdown в обоих сервисах —
  задача в полёте дообрабатывается, неподтверждённое сообщение возвращается
  в очередь;
- **PodDisruptionBudget** `minAvailable: 1`, `topologySpreadConstraints`;
- **миграции** — Job'ом в Helm-hook `pre-install,pre-upgrade`;
- **ServiceMonitor** для Prometheus Operator, `NetworkPolicy` (по умолчанию
  выключена).

Проверить рост пропускной способности вручную:

```bash
kubectl scale deployment/payload-service-worker --replicas=6
```

> **Честно:** чарт проверен `helm lint` и `helm template` на обоих
> values-файлах, но `helm install` в живом кластере **не выполнялся** — ни
> kind, ни minikube в окружении разработки не было.

---

## Ограничения и что дальше

Что сознательно **не** реализовано и почему — с указанием, куда это
встраивается.

| Ограничение | Причина | Точка расширения |
|---|---|---|
| **Нет аутентификации и авторизации.** `GET /api/v1/jobs` отдаёт все задачи: владельца у задачи не существует | вне рамок задачи ([ADR-0009](docs/adr/0009-no-authentication-in-scope.md)) | одно middleware в цепочке `router.go` до `maxbody`; `client_id` из токена становится ключом лимитера вместо IP |
| **Rate limit работает per-pod**: при N репликах эффективный предел — N × RPS | внешнее хранилище состояния — ещё одна точка отказа на горячем пути ([ADR-0007](docs/adr/0007-in-memory-rate-limiting-per-pod.md)) | вынести бакеты в Redis, интерфейс middleware не меняется |
| **Автоскейлинг воркера по CPU**, а не по глубине очереди — задача, ждущая ответа внешнего сервиса, нагрузку не создаёт | KEDA требует оператора в кластере ([ADR-0008](docs/adr/0008-hpa-cpu-memory-over-keda-queue-depth.md)) | метрика `queue_pending_messages` уже экспортируется: нужен только `ScaledObject` |
| **Нет антивирусной проверки** загружаемых файлов | вне рамок задачи | шаг между приёмом и публикацией в очередь: ClamAV-сервис либо отдельный статус `scanning` |
| **Нет transactional outbox**: если БД откажет сразу после брокера, задача останется в `queued` без сообщения | несоразмерно объёму ([ADR-0013](docs/adr/0013-queued-to-failed-transition.md)) | таблица outbox + диспетчер публикации |
| **Загрузка не возобновляемая**: обрыв связи — повтор с нуля | multipart через API выбран ради валидации до записи в бакет ([ADR-0004](docs/adr/0004-multipart-upload-over-client-presigned-url.md)) | presigned PUT + подтверждающий вызов |
| **Только polling**, без webhook и WebSocket | push требует своей доставки с ретраями и защитой от SSRF ([ADR-0005](docs/adr/0005-polling-over-webhook-and-websocket.md)) | сервис-нотификатор поверх `job_events` |
| **Нет шифрования объектов at-rest и mTLS** между сервисами | вне рамок задачи | SSE-S3 на бакете, service mesh |
| **Образ 40 MB вместо целевых 25 MB** | цель недостижима с OTel SDK, GORM/pgx, клиентами MinIO и NATS ([ADR-0019](docs/adr/0019-image-size-over-the-target.md)) | — |

Отдельно: **`helm install` в кластере не проверялся** (см. выше) — это
единственный невыполненный критерий приёмки из раздела 16 System Design.

---

## Разработка

```bash
make dev          # api и worker с live-reload (air), логи в консоль
make build        # собрать оба бинаря в ./bin
make migrate-up   # применить миграции
make migrate-down # откатить последнюю
make docker-build # собрать production-образы: api, worker, migrate, wiremock
make help         # список всех целей
```

Правила работы над проектом — в [`CLAUDE.md`](CLAUDE.md), план по фазам с
отчётами о проверках — в [`TODO.md`](TODO.md).

Слои и зависимости между ними: `handler → service →
repository / objectstore / queue / processor`. Хендлер не ходит в БД,
сервис не знает о Gin, репозиторий не знает о HTTP, домен не импортирует
ничего инфраструктурного. Интерфейсы объявляются на стороне потребителя.
