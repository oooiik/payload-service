# Сценарий отказа: retry, backoff и dead-letter

Что происходит, когда внешний сервис отвечает ошибкой. Развилка одна и
проходит по **классификации ошибки**: временный сбой заслуживает повтора,
отказ по существу — нет.

| Что вернул мок | Класс | Действие воркера |
|---|---|---|
| `5xx`, timeout, сетевая ошибка, `429` | retryable | `MarkQueued` + `NakWithDelay(backoff[attempt])` |
| `4xx` кроме `429`, битый JSON, ответ сверх лимита | non-retryable | `MarkFailed` + `Term` — **без повторов** |
| объекта нет в хранилище | non-retryable | `MarkFailed` + `Term` |
| попытки исчерпаны (`attempts >= max_deliver`) | — | `MarkDeadLetter` + publish в `PAYLOADS_DLQ` + `Term` |

```mermaid
sequenceDiagram
    autonumber
    participant Q as JetStream
    participant W as worker
    participant M as WireMock
    participant D as PostgreSQL
    participant DLQ as PAYLOADS_DLQ

    Q->>W: Deliver (attempt N)
    W->>D: UPDATE status=processing, attempts=N
    W->>M: POST /process
    M-->>W: 503 / timeout / 422

    alt non-retryable (4xx кроме 429)
        W->>D: UPDATE status=failed, last_error
        W->>Q: Term — сообщение больше не придёт
    else retryable, N < max_deliver (5)
        W->>D: UPDATE status=queued, last_error
        W->>Q: Nak с задержкой backoff[N]
        Note over Q: 5s → 15s → 60s → 300s
        Q-->>W: Deliver (attempt N+1)
    else retryable, попытки исчерпаны
        W->>D: UPDATE status=dead_letter, last_error
        W->>DLQ: Publish: исходное сообщение,<br/>причина, число попыток, trace_id
        W->>Q: Term
    end
```

## Что при этом видно снаружи

- клиент по `GET /api/v1/jobs/{id}` видит растущее `attempts`, а после
  терминального исхода — поле `error` с причиной;
- задачу в `failed` или `dead_letter` можно вернуть в очередь вручную:
  `POST /api/v1/jobs/{id}/retry` — файл заново загружать не нужно;
- в метриках это `queue_redelivered_total`, `dlq_messages_total` и
  `jobs_completed_total{status="dead_letter"}`;
- в Jaeger повторные доставки складываются **в один трейс**: контекст едет в
  заголовках сообщения и переживает переотправку.

## Отдельный случай: воркер умер посреди задачи

Сообщение не было подтверждено, поэтому JetStream переотправит его после
истечения ack-окна. Задача при этом осталась в статусе `processing` —
её «бросил» умерший процесс. Поэтому в машине состояний разрешён переход
`processing → processing`: без него строка висела бы в `processing` вечно,
а брокер продолжал бы переотправлять сообщение (`docs/adr/0015`).

Обратный случай — наша собственная остановка: при отмене по дедлайну
graceful shutdown воркер помечает задачу `queued` и делает `Nak` **без**
задержки, чтобы её немедленно подхватила другая реплика.
