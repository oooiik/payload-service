# Успешный сценарий: от загрузки до результата

Путь одной задачи, у которой всё получилось с первой попытки.

Три момента, ради которых стоит смотреть эту диаграмму:

1. **файл нигде не буферизуется целиком** — байты идут из тела запроса прямо
   в объектное хранилище, и по дороге считается SHA-256;
2. **клиент получает ответ до начала обработки** — `202 Accepted` уходит
   сразу после публикации сообщения;
3. **`traceparent` едет в заголовках сообщения NATS** — поэтому спаны api и
   воркера попадают в один трейс, хотя это разные процессы.

```mermaid
sequenceDiagram
    autonumber
    participant C as Клиент
    participant A as api
    participant S as MinIO
    participant D as PostgreSQL
    participant Q as JetStream
    participant W as worker
    participant M as WireMock

    C->>A: POST /api/v1/jobs<br/>multipart: file + text
    A->>A: magic bytes → тип payload,<br/>проверка размера и whitelist
    A->>S: PutObject потоком,<br/>SHA-256 через TeeReader
    S-->>A: object_key, size, checksum
    A->>D: INSERT job (status=queued)
    A->>Q: Publish payloads.process.{type}<br/>Nats-Msg-Id=job_id, traceparent
    A-->>C: 202 Accepted {id, status: queued}

    Q->>W: Deliver (attempt 1)
    W->>W: извлечь traceparent,<br/>открыть span job.process
    W->>D: SELECT job → статус не терминальный
    W->>D: UPDATE status=processing, attempts=1
    W->>S: Stat + PresignedGetObject (TTL 15m)
    W->>M: POST /process {job_id, type, download_url, text}
    Note over W,Q: пока мок думает, воркер шлёт<br/>msg.InProgress() каждые 2 s
    M-->>W: 200 {result}
    W->>D: UPDATE status=succeeded, result (JSONB)
    W->>Q: Ack

    loop опрос с интервалом Retry-After
        C->>A: GET /api/v1/jobs/{id}
        A->>D: SELECT
        A-->>C: 200 {status, result}
    end

    opt задача с файлом
        C->>A: GET /api/v1/jobs/{id}/download
        A-->>C: 302 Location: presigned URL
        C->>S: GET по presigned URL
        S-->>C: файл
    end
```

> **Почему heartbeat нужен на каждой задаче, а не только на видео.**
> При непустой таблице `backoff` JetStream перезаписывает `ack_wait` её
> первым элементом, поэтому фактическое ack-окно — 5 секунд, а не 120.
> Без `msg.InProgress()` брокер переотправил бы сообщение прямо во время
> обработки. Подробности — `docs/adr/0011`.
