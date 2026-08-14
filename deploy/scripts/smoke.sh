#!/usr/bin/env bash
#
# Smoke-тест поднятого стенда: загрузить файл, дождаться `succeeded`,
# проверить /metrics. Вызывается через `make smoke`.
#
# Работает одинаково с обоими контурами compose, потому что порты у них
# совпадают: `make up` публикует api и worker напрямую, `make up-prod` — те же
# порты через nginx перед репликами.
#
# Зависимости: bash и curl. Ничего больше — критерий фазы 8 требует прогона на
# чистой машине, а jq на ней может не оказаться.
#
# Переменные окружения:
#   SMOKE_API_URL        адрес API           (по умолчанию http://localhost:$HOST_API_PORT)
#   SMOKE_WORKER_URL     служебный порт воркера (http://localhost:$HOST_WORKER_PORT)
#   SMOKE_READY_TIMEOUT  сколько ждать /readyz, сек (90)
#   SMOKE_TIMEOUT        сколько ждать терминального статуса задачи, сек (120)
#   SMOKE_POLL_INTERVAL  пауза между опросами, сек (2)
#   SMOKE_METRIC_TRIES   попыток скрейпа на метрику (8) — за балансировщиком
#                        каждый запрос попадает в случайную реплику

set -euo pipefail

API_URL="${SMOKE_API_URL:-http://localhost:${HOST_API_PORT:-8080}}"
WORKER_URL="${SMOKE_WORKER_URL:-http://localhost:${HOST_WORKER_PORT:-8081}}"
READY_TIMEOUT="${SMOKE_READY_TIMEOUT:-90}"
JOB_TIMEOUT="${SMOKE_TIMEOUT:-120}"
POLL_INTERVAL="${SMOKE_POLL_INTERVAL:-2}"
METRIC_TRIES="${SMOKE_METRIC_TRIES:-8}"

if [ -t 1 ]; then
    C_OK=$'\033[32m'; C_ERR=$'\033[31m'; C_DIM=$'\033[2m'; C_OFF=$'\033[0m'
else
    C_OK=''; C_ERR=''; C_DIM=''; C_OFF=''
fi

step()  { printf '%s\n' "==> $*"; }
info()  { printf '%s\n' "    ${C_DIM}$*${C_OFF}"; }
ok()    { printf '%s\n' "    ${C_OK}ok${C_OFF} — $*"; }
fail()  { printf '%s\n' "    ${C_ERR}FAIL${C_OFF} — $*" >&2; exit 1; }

command -v curl >/dev/null 2>&1 || fail "нужен curl"

PAYLOAD_FILE="$(mktemp -t payload-smoke.XXXXXX.txt)"
RESPONSE_FILE="$(mktemp -t payload-smoke-response.XXXXXX)"
cleanup() { rm -f "$PAYLOAD_FILE" "$RESPONSE_FILE"; }
trap cleanup EXIT

# json_field извлекает строковое поле верхнего уровня из тела ответа.
# Разбор регулярками, а не jq: полей нужно ровно два (id и status), оба
# плоские, и ни одно не содержит кавычек внутри значения.
json_field() {
    local body="$1" field="$2"
    printf '%s' "$body" \
        | grep -o "\"${field}\"[[:space:]]*:[[:space:]]*\"[^\"]*\"" \
        | head -1 \
        | sed 's/.*:[[:space:]]*"\([^"]*\)"$/\1/'
}

# --- 1. Готовность стенда ---------------------------------------------------

step "готовность стенда"
deadline=$(( $(date +%s) + READY_TIMEOUT ))
ready=""
while [ "$(date +%s)" -lt "$deadline" ]; do
    code="$(curl -sS -o "$RESPONSE_FILE" -w '%{http_code}' "${API_URL}/readyz" 2>/dev/null || echo 000)"
    if [ "$code" = "200" ]; then
        ready=yes
        break
    fi
    sleep 1
done
[ -n "$ready" ] || fail "$API_URL/readyz не ответил 200 за ${READY_TIMEOUT}s: $(cat "$RESPONSE_FILE" 2>/dev/null)"
ok "${API_URL}/readyz → 200"

code="$(curl -sS -o /dev/null -w '%{http_code}' "${WORKER_URL}/readyz" 2>/dev/null || echo 000)"
[ "$code" = "200" ] || fail "${WORKER_URL}/readyz → $code (воркер не готов — без него задача не уйдёт из queued)"
ok "${WORKER_URL}/readyz → 200"

# --- 2. Загрузка payload ----------------------------------------------------

step "загрузка payload"
# Файл генерируется здесь, а не берётся из фикстур: те появятся в фазе 10.
# Содержимое — ASCII-текст, поэтому DetectContentType даёт text/plain, и
# сервер классифицирует payload как document (ALLOWED_MIME_DOCUMENT).
{
    echo "payload-service smoke test"
    echo "generated: $(date -Iseconds)"
    for i in $(seq 1 64); do
        echo "line ${i}: the quick brown fox jumps over the lazy dog"
    done
} > "$PAYLOAD_FILE"
info "$(wc -c < "$PAYLOAD_FILE" | tr -d ' ') байт, $(basename "$PAYLOAD_FILE")"

IDEMPOTENCY_KEY="smoke-$(date +%s)-$$"
code="$(curl -sS -o "$RESPONSE_FILE" -w '%{http_code}' \
    -X POST "${API_URL}/api/v1/jobs" \
    -H "Idempotency-Key: ${IDEMPOTENCY_KEY}" \
    -F "file=@${PAYLOAD_FILE};type=text/plain" \
    -F "text=smoke test" || echo 000)"
body="$(cat "$RESPONSE_FILE")"
[ "$code" = "202" ] || fail "POST /api/v1/jobs → $code (ожидался 202): $body"

JOB_ID="$(json_field "$body" id)"
[ -n "$JOB_ID" ] || fail "в ответе 202 нет поля id: $body"
JOB_TYPE="$(json_field "$body" type)"
ok "202 accepted, job_id=${JOB_ID}, type=${JOB_TYPE}"

# --- 3. Polling до терминального статуса ------------------------------------

step "обработка задачи"
deadline=$(( $(date +%s) + JOB_TIMEOUT ))
started=$(date +%s)
status=""
last_reported=""
while [ "$(date +%s)" -lt "$deadline" ]; do
    code="$(curl -sS -o "$RESPONSE_FILE" -w '%{http_code}' "${API_URL}/api/v1/jobs/${JOB_ID}" || echo 000)"
    body="$(cat "$RESPONSE_FILE")"
    [ "$code" = "200" ] || fail "GET /api/v1/jobs/${JOB_ID} → $code: $body"

    status="$(json_field "$body" status)"
    if [ "$status" != "$last_reported" ]; then
        info "$(( $(date +%s) - started ))s: ${status}"
        last_reported="$status"
    fi

    case "$status" in
        succeeded) break ;;
        # Ретраи не считаются провалом: при штатных MOCK_*_RATE мок иногда
        # отвечает 503, и задача честно проходит через queued → processing.
        failed|dead_letter)
            fail "задача завершилась статусом ${status}: ${body}"
            ;;
    esac
    sleep "$POLL_INTERVAL"
done

[ "$status" = "succeeded" ] || fail "задача не завершилась за ${JOB_TIMEOUT}s, последний статус: ${status:-неизвестен}"
ok "succeeded за $(( $(date +%s) - started ))s"

# result должен быть заполнен ответом внешнего сервиса, а не остаться null.
result_present="$(printf '%s' "$body" | grep -c '"result":[[:space:]]*{' || true)"
[ "$result_present" != "0" ] || fail "у succeeded-задачи пустой result: $body"
ok "result записан"

# --- 4. Метрики -------------------------------------------------------------

# scrape_contains ищет метрику, повторяя скрейп: за nginx запросы уходят в
# случайную реплику, а счётчик появляется только на той, что вела задачу.
scrape_contains() {
    local url="$1" metric="$2" i
    for i in $(seq 1 "$METRIC_TRIES"); do
        if curl -sS "$url" 2>/dev/null | grep -q "^${metric}[{ ]"; then
            return 0
        fi
        sleep 1
    done
    return 1
}

step "метрики"
code="$(curl -sS -o /dev/null -w '%{http_code}' "${API_URL}/metrics" || echo 000)"
[ "$code" = "200" ] || fail "GET ${API_URL}/metrics → $code"
scrape_contains "${API_URL}/metrics" jobs_created_total \
    || fail "в ${API_URL}/metrics нет jobs_created_total"
ok "api: jobs_created_total"

scrape_contains "${WORKER_URL}/metrics" jobs_completed_total \
    || fail "в ${WORKER_URL}/metrics нет jobs_completed_total"
ok "worker: jobs_completed_total"

printf '\n%s\n' "${C_OK}smoke passed${C_OFF} — job ${JOB_ID} (${JOB_TYPE}) прошла путь до succeeded"
