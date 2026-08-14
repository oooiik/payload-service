{{/*
Базовые имена и лейблы чарта.
*/}}
{{- define "payload-service.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "payload-service.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "payload-service.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "payload-service.labels" -}}
helm.sh/chart: {{ include "payload-service.chart" . }}
{{ include "payload-service.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "payload-service.selectorLabels" -}}
app.kubernetes.io/name: {{ include "payload-service.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Лейблы компонента. Вызывается как:
  {{ include "payload-service.componentLabels" (dict "ctx" . "component" "api") }}
*/}}
{{- define "payload-service.componentLabels" -}}
{{ include "payload-service.labels" .ctx }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "payload-service.componentSelectorLabels" -}}
{{ include "payload-service.selectorLabels" .ctx }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "payload-service.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "payload-service.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Полное имя образа: общий реестр + репозиторий и тег компонента.
Пустой tag означает версию приложения из Chart.yaml.
  {{ include "payload-service.image" (dict "ctx" . "image" .Values.api.image) }}
*/}}
{{- define "payload-service.image" -}}
{{- $tag := default .ctx.Chart.AppVersion .image.tag -}}
{{- $registry := .ctx.Values.image.registry -}}
{{- if $registry -}}
{{- printf "%s/%s:%s" $registry .image.repository $tag -}}
{{- else -}}
{{- printf "%s:%s" .image.repository $tag -}}
{{- end -}}
{{- end }}

{{/*
Имя ресурса subchart'а. Повторяет правило, по которому имена строят сами
subchart'ы (release-name, если имя чарта уже входит в имя релиза, иначе
release-chart) — иначе адрес зависимости разъехался бы с её Service при
неудачно выбранном имени релиза, например `minio-app`.
  {{ include "payload-service.subchartFullname" (dict "ctx" . "name" "minio") }}
*/}}
{{- define "payload-service.subchartFullname" -}}
{{- if contains .name .ctx.Release.Name -}}
{{- .ctx.Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .ctx.Release.Name .name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end }}

{{/*
Имя Secret с POSTGRES_DSN, S3_ACCESS_KEY и S3_SECRET_KEY: либо готовый из
кластера, либо созданный чартом.
*/}}
{{- define "payload-service.secretName" -}}
{{- if .Values.secrets.existingSecret -}}
{{- .Values.secrets.existingSecret -}}
{{- else -}}
{{- printf "%s-secrets" (include "payload-service.fullname" .) -}}
{{- end -}}
{{- end }}

{{/*
Имя Secret для миграционного Job'а.

Хуки pre-install выполняются раньше обычных ресурсов релиза, поэтому Secret
чарта к этому моменту ещё не создан. Когда чарт владеет секретами и Job
работает хуком, для него создаётся отдельный Secret — тоже хук, но с меньшим
весом, и он удаляется сразу после успешной миграции.
*/}}
{{- define "payload-service.migrationSecretName" -}}
{{- if .Values.secrets.existingSecret -}}
{{- .Values.secrets.existingSecret -}}
{{- else if .Values.migration.hook -}}
{{- printf "%s-migrate-secrets" (include "payload-service.fullname" .) -}}
{{- else -}}
{{- printf "%s-secrets" (include "payload-service.fullname" .) -}}
{{- end -}}
{{- end }}

{{/*
DSN PostgreSQL. Явно заданный secrets.postgresDSN всегда побеждает; иначе
DSN собирается из values включённого subchart'а — так строка подключения не
дублируется в двух местах и не расходится с паролем самой БД.
*/}}
{{- define "payload-service.postgresDSN" -}}
{{- if .Values.secrets.postgresDSN -}}
{{- .Values.secrets.postgresDSN -}}
{{- else if .Values.postgresql.enabled -}}
{{- $auth := .Values.postgresql.auth -}}
{{- $host := include "payload-service.subchartFullname" (dict "ctx" . "name" "postgresql") -}}
{{- printf "postgres://%s:%s@%s:5432/%s?sslmode=disable" $auth.username $auth.password $host $auth.database -}}
{{- else -}}
{{- fail "secrets.postgresDSN обязателен, когда postgresql.enabled=false (или задайте secrets.existingSecret)" -}}
{{- end -}}
{{- end }}

{{/*
Хост объектного хранилища в форме host:port без схемы — так его ждёт
internal/config (протокол выбирает S3_USE_SSL).
*/}}
{{- define "payload-service.s3Endpoint" -}}
{{- if .Values.external.s3Endpoint -}}
{{- .Values.external.s3Endpoint -}}
{{- else if .Values.minio.enabled -}}
{{- printf "%s:9000" (include "payload-service.subchartFullname" (dict "ctx" . "name" "minio")) -}}
{{- else -}}
{{- fail "external.s3Endpoint обязателен, когда minio.enabled=false" -}}
{{- end -}}
{{- end }}

{{- define "payload-service.natsURL" -}}
{{- if .Values.external.natsURL -}}
{{- .Values.external.natsURL -}}
{{- else if .Values.nats.enabled -}}
{{- printf "nats://%s:4222" (include "payload-service.subchartFullname" (dict "ctx" . "name" "nats")) -}}
{{- else -}}
{{- fail "external.natsURL обязателен, когда nats.enabled=false" -}}
{{- end -}}
{{- end }}

{{- define "payload-service.processorBaseURL" -}}
{{- if .Values.external.processorBaseURL -}}
{{- .Values.external.processorBaseURL -}}
{{- else if .Values.wiremock.enabled -}}
{{- printf "http://%s-wiremock:%d" (include "payload-service.fullname" .) (int .Values.wiremock.service.port) -}}
{{- else -}}
{{- fail "external.processorBaseURL обязателен, когда wiremock.enabled=false" -}}
{{- end -}}
{{- end }}

{{/*
Хост и порт БД для initContainer'а, который ждёт готовности PostgreSQL.
Разбирается из DSN, чтобы не заводить ещё одну пару значений.
*/}}
{{- define "payload-service.postgresHostPort" -}}
{{- $dsn := include "payload-service.postgresDSN" . -}}
{{- $afterAt := last (splitList "@" $dsn) -}}
{{- $hostPort := first (splitList "/" $afterAt) -}}
{{- if contains ":" $hostPort -}}
{{- $hostPort | replace ":" " " -}}
{{- else -}}
{{- printf "%s 5432" $hostPort -}}
{{- end -}}
{{- end }}

{{/*
Общий блок env для api и worker: несекретное — из ConfigMap, три секрета —
из Secret. Различаются сервисы только именем и портом, поэтому всё
остальное описано здесь один раз.
*/}}
{{- define "payload-service.commonEnv" -}}
- name: SERVICE_NAME
  value: {{ .serviceName | quote }}
- name: OTEL_SERVICE_NAME
  value: {{ .serviceName | quote }}
- name: POSTGRES_DSN
  valueFrom:
    secretKeyRef:
      name: {{ include "payload-service.secretName" .ctx }}
      key: POSTGRES_DSN
- name: S3_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ include "payload-service.secretName" .ctx }}
      key: S3_ACCESS_KEY
- name: S3_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ include "payload-service.secretName" .ctx }}
      key: S3_SECRET_KEY
{{- end }}
