# Architecture Decision Records

Каждое значимое решение — отдельный документ в формате
**Контекст → Решение → Альтернативы → Последствия**. Раздел «Последствия»
всегда содержит и отрицательные: ADR фиксирует цену решения, а не только
выгоду.

Правило проекта (`CLAUDE.md`): любое отклонение от `SYSTEM_DESIGN.md`
сначала оформляется ADR с обоснованием и только потом реализуется.

## Решения проектирования

Приняты до написания кода, вместе со спецификацией.

| ADR | Решение |
|---|---|
| [0001](0001-asynchronous-processing-via-queue.md) | Асинхронная обработка через очередь вместо синхронной |
| [0002](0002-nats-jetstream-over-kafka-rabbitmq.md) | NATS JetStream вместо Kafka и RabbitMQ |
| [0003](0003-files-in-object-storage-not-in-database.md) | Файлы в S3-совместимом хранилище, а не в БД |
| [0004](0004-multipart-upload-over-client-presigned-url.md) | Multipart upload через API вместо presigned URL для клиента |
| [0005](0005-polling-over-webhook-and-websocket.md) | Polling статуса вместо webhook и WebSocket |
| [0006](0006-wiremock-over-in-process-stub.md) | WireMock как мок внешнего сервиса вместо in-process stub |
| [0007](0007-in-memory-rate-limiting-per-pod.md) | In-memory rate limiting (per-pod) вместо распределённого |
| [0008](0008-hpa-cpu-memory-over-keda-queue-depth.md) | HPA по CPU/Memory вместо KEDA по глубине очереди |
| [0009](0009-no-authentication-in-scope.md) | Отказ от аутентификации в рамках задачи |

## Решения, принятые по ходу реализации

| ADR | Фаза | Решение |
|---|---|---|
| [0010](0010-dockerfile-and-compose-in-repo-root.md) | 0 | `Dockerfile` и `docker-compose.yml` в корне репозитория |
| [0011](0011-nats-parameters-and-dedup-key.md) | 3 | Параметры JetStream в env и ключ дедупликации сообщений |
| [0012](0012-http-layer-configuration-and-mime-detection.md) | 4 | Конфигурация HTTP-слоя и правило детекции MIME |
| [0013](0013-queued-to-failed-transition.md) | 4 | Переход `queued → failed` для задачи, не попавшей в очередь |
| [0014](0014-processor-client-and-mock-scenarios.md) | 5 | Клиент внешнего сервиса и розыгрыш сценариев мока |
| [0015](0015-worker-execution-model.md) | 6 | Модель исполнения воркера: самовосстановление, границы, подтверждения |
| [0016](0016-metrics-pipeline-and-instrumentation.md) | 7 | Конвейер метрик и инструментация библиотек |
| [0017](0017-observability-stack-in-compose.md) | 7 | Стек наблюдаемости в Compose (частично заменён 0020) |
| [0018](0018-prod-compose-overlay-and-nginx.md) | 8 | Prod-контур compose: overlay-файл, реплики и nginx |
| [0019](0019-image-size-over-the-target.md) | 8 | Размер образа 40 MB вместо целевых 25 MB |
| [0020](0020-observability-in-prod-contour.md) | 8 | Наблюдаемость живёт в prod-контуре, dev остаётся чистым |
| [0021](0021-helm-chart-layout-and-dependencies.md) | 9 | Раскладка Helm chart, зависимости и доставка данных в поды |
| [0022](0022-e2e-contour-and-scenario-control.md) | 10 | E2E-контур: кто его поднимает и как включаются сбойные сценарии |
| [0023](0023-system-design-stays-in-repo-root.md) | 11 | `SYSTEM_DESIGN.md` остаётся в корне репозитория |
