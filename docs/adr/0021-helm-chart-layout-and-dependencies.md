# ADR-0021. Раскладка Helm chart, зависимости и доставка данных в поды

- **Статус:** принят
- **Дата:** 14.08.2026
- **Фаза:** 9 (Helm chart)
- **Связанные:** [ADR-0010](0010-dockerfile-and-compose-in-repo-root.md),
  [ADR-0018](0018-prod-compose-overlay-and-nginx.md),
  [ADR-0020](0020-observability-in-prod-contour.md)

## Контекст

Раздел 10.3 System Design задаёт состав чарта: зависимости `postgresql`,
`minio`, `nats`, два values-файла, шаблоны деплойментов, HPA, PDB, Ingress,
ServiceMonitor, NetworkPolicy и `migration-job.yaml` в виде Helm-хука
`pre-install,pre-upgrade`.

При реализации выяснились четыре обстоятельства, которых спецификация не
учитывает.

1. **Публичный каталог образов Bitnami урезан.** Свежие чарты
   `bitnami/postgresql` тянут `tag: latest` (это PostgreSQL 18, тогда как
   проект зафиксирован на 16), а образы прежних версий из публичного
   `bitnami/*` удалены. Проверено `docker manifest inspect`:
   `bitnami/postgresql:16.4.0-debian-12-r14` → 404,
   `bitnamilegacy/postgresql:16.4.0-debian-12-r14` → есть. То же у
   `bitnami/minio:2025.7.23-debian-12-r3` и образа веб-консоли MinIO.

2. **`.Files` не выходит за пределы каталога чарта.** Миграции лежат в
   корневом `migrations/`, маппинги мока — в `deploy/wiremock/mappings`.
   Собрать из них ConfigMap шаблоном нельзя, а симлинки Helm при загрузке
   чарта не обходит.

3. **Хуки выполняются раньше остальных ресурсов релиза.** `pre-install`
   стартует до subchart'ов, до Secret'а, до ServiceAccount'а. Миграционный
   Job в этот момент не находит ни БД (если она — subchart), ни своего
   секрета, ни SA.

4. **`ServiceMonitor` требует CRD Prometheus Operator.** В кластере без
   него `helm install` падает на неизвестном типе ресурса.

## Решение

### 1. Subchart'ы под условием, в prod выключены

`Chart.yaml` объявляет три зависимости с `condition: <name>.enabled`.
В `values.yaml` (dev) все три включены — `helm install` поднимает рабочий
сервис одной командой. В `values-prod.yaml` выключены, адреса берутся из
`external.*`, а DSN и ключи S3 — из `secrets.existingSecret`.

NATS берётся из официального репозитория `nats-io/k8s` (чарт 2.14.4):
у него настройка JetStream богаче, чем у альтернатив, и он живой.

PostgreSQL — `bitnami/postgresql` **15.5.38**: это последняя ветка чарта с
`appVersion` 16.x, а PostgreSQL 16 — ограничение проекта. MinIO —
`bitnami/minio` 17.0.21.

### 2. Образы Bitnami переключены на `bitnamilegacy/*`

В `values.yaml` подменены `postgresql.image.repository`,
`postgresql.volumePermissions.image.repository`,
`postgresql.metrics.image.repository`, `minio.image.repository`,
`minio.clientImage.repository` и `minio.console.image.repository`.

Три образа, реально попадающие в рендер при значениях по умолчанию
(`postgresql`, `minio`, `minio-object-browser`), проверены по точному тегу:
`bitnami/*` их больше не отдаёт, `bitnamilegacy/*` отдаёт. Остальные три
(`os-shell`, `postgres-exporter`, `minio-client`) относятся к компонентам,
выключенным по умолчанию; для них проверено только существование
репозитория.

### 3. Данные доставляются образами, а не ConfigMap'ами

Dockerfile получил две стадии:

- `prod-migrate` — `migrate/migrate` + `migrations/*.sql` внутри, запуск от
  uid 65532;
- `prod-wiremock` — `wiremock/wiremock` + `deploy/wiremock/mappings` внутри.

`.dockerignore` пропускает в контекст только `deploy/wiremock/mappings`;
остальной `deploy/` по-прежнему исключён. Compose продолжает монтировать
маппинги bind-mount'ом, поэтому правка стаба действует на `make up` без
пересборки.

### 4. Миграционный Job — два режима, переключатель `migration.hook`

- `hook: true` (prod, внешняя БД) — `helm.sh/hook: pre-install,pre-upgrade`,
  `hook-weight: -5`, как требует раздел 10.3. Рядом создаётся Secret-хук с
  весом `-10`, который живёт только до конца миграции
  (`hook-delete-policy: hook-succeeded`), потому что Secret релиза к моменту
  хука ещё не существует. `serviceAccountName` в этом режиме не задаётся:
  SA релиза тоже ещё не создан, а прав в кластере Job'у не нужно.
- `hook: false` (dev, БД — subchart) — обычный ресурс релиза. Имя содержит
  `.Release.Revision`, поскольку spec Job'а неизменяем и `helm upgrade` не
  смог бы переписать существующий. initContainer на том же образе
  (в нём есть busybox `nc`) ждёт порт БД до `waitForDatabase.timeoutSeconds`.

### 5. Прочие решения

- **ServiceMonitor** по умолчанию выключен, в `values-prod.yaml` включён.
- **NetworkPolicy** по умолчанию выключена: в кластере без подходящего CNI
  объект молча ничего не делает и создаёт ложное ощущение защиты.
- **WireMock** — опциональный Deployment, включён в dev, выключен в prod.
- **Адреса subchart'ов** вычисляются хелпером `subchartFullname`, который
  повторяет правило именования самих subchart'ов (`release`, если имя чарта
  входит в имя релиза, иначе `release-chart`), — иначе при релизе вроде
  `minio-app` адрес разъехался бы с фактическим Service.
- **`values` структурированы по группам** (`config.http`, `config.nats`,
  `config.worker`, …), а ConfigMap раскладывает их в те самые переменные
  окружения, что читает `internal/config`.
- `image.registry` по умолчанию `ghcr.io`, теги пустые → `.Chart.AppVersion`.

## Альтернативы

| Вариант | Почему отвергнут |
|---|---|
| Свежие bitnami-чарты как есть | PostgreSQL 18 вместо 16 и плавающий `latest` |
| Отказ от bitnami: свой StatefulSet для PG + чарт minio | Больше собственного кода в чарте ради dev-контура |
| Копия SQL и маппингов внутри чарта + ConfigMap | Схема жила бы в двух местах и могла тихо разъехаться; ещё и лимит 1 MiB на ConfigMap |
| Подкоманда `--migrate` в бинаре api | Правка Go-кода ради деплоя; миграции перестали бы быть отдельным артефактом |
| Всегда `pre-install` hook | `helm install` с включённым subchart'ом БД гарантированно висит до таймаута |
| Всегда `post-install` hook | api и worker крашатся на пустой схеме, при upgrade новый код работает на старой схеме |
| Subchart'ы включены и в prod | БД внутри релиза живёт до первого `helm uninstall` |

## Последствия

- `helm install payload-service deploy/helm/payload-service` поднимает
  полный контур в пустом кластере: PostgreSQL, MinIO, NATS, мок, миграции,
  api и worker.
- Образы `bitnamilegacy/*` больше не получают обновлений безопасности. Это
  приемлемо для dev-контура; в prod все три subchart'а выключены, и
  инфраструктура живёт вне релиза.
- В репозитории появились два новых образа (`prod-migrate`, `prod-wiremock`),
  их собирает `make docker-build`.
- `make helm-lint` требует `helm dependency build`; архивы subchart'ов
  (`deploy/helm/*/charts/*.tgz`) не коммитятся, воспроизводимость держит
  `Chart.lock`.
- Проверка ограничена `helm lint` и `helm template` на обоих values:
  kind/minikube в этом окружении нет, установка в кластер не выполнялась.
