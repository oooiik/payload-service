# Компонентная схема

Что из чего состоит и кто с кем разговаривает. Пунктир — телеметрия,
сплошная линия — путь данных.

Оба приложения (`api` и `worker`) не хранят состояния: всё, что переживает
запрос, лежит в PostgreSQL, MinIO и NATS. Поэтому реплики добавляются и
убираются свободно — см. `SYSTEM_DESIGN.md`, раздел 10.6.

```mermaid
graph TB
    Client([HTTP-клиент])

    subgraph app["Приложение (stateless, масштабируется)"]
        API["api<br/>Gin REST server<br/>N реплик"]
        Worker["worker<br/>JetStream consumer<br/>M реплик"]
    end

    subgraph data["Хранилища"]
        PG[("PostgreSQL 16<br/>jobs, job_events")]
        MinIO[("MinIO<br/>bucket: payloads")]
        NATS["NATS JetStream<br/>PAYLOADS (WorkQueue)<br/>PAYLOADS_DLQ"]
    end

    subgraph ext["Внешний сервис (мок)"]
        Mock["WireMock<br/>POST /process"]
    end

    subgraph obs["Наблюдаемость (prod-контур)"]
        OTEL["OTel Collector"]
        Jaeger["Jaeger<br/>трейсы"]
        Prom["Prometheus<br/>метрики"]
        Alloy["Grafana Alloy<br/>сбор логов"]
        Loki["Loki<br/>логи"]
        Graf["Grafana<br/>4 дашборда"]
    end

    Client -->|"POST /api/v1/jobs"| API
    Client -->|"GET /api/v1/jobs/{id} (polling)"| API
    Client -.->|"302 → presigned GET"| MinIO

    API -->|"поток в объект"| MinIO
    API -->|"INSERT job"| PG
    API -->|"publish + traceparent"| NATS

    NATS -->|"pull consume"| Worker
    Worker -->|"stat / presign"| MinIO
    Worker -->|"POST /process"| Mock
    Mock -.->|"скачивание по presigned URL"| MinIO
    Worker -->|"UPDATE status + result"| PG
    Worker -->|"исчерпаны попытки"| NATS

    API -.->|"OTLP gRPC: трейсы"| OTEL
    Worker -.->|"OTLP gRPC: трейсы"| OTEL
    OTEL -.-> Jaeger
    Prom -.->|"scrape /metrics"| API
    Prom -.->|"scrape /metrics"| Worker
    Alloy -.->|"stdout JSON"| Loki
    Prom -.-> Graf
    Loki -.-> Graf
    Jaeger -.-> Graf
```

Две особенности схемы, отличающие её от исходного замысла:

- **метрики Prometheus забирает скрейпом прямо с сервисов**, а не получает от
  коллектора — через коллектор идут только трейсы (`docs/adr/0016`);
- **логи собирает Grafana Alloy**, а не Promtail: Promtail достиг
  end-of-life 2 марта 2026 года.
