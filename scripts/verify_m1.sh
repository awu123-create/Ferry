#!/usr/bin/env bash
# Milestone 1 端到端黑盒验收：幂等创建、签名投递、取消互斥与优雅停机。
# 全程数据隔离：动态空闲端口、独立临时 Redis 容器、临时 PostgreSQL 库与唯一 Kafka Topic/消费组，
# 退出时按固定顺序销毁全部临时资源，不触碰默认 ferry-redis 容器数据。
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PG_DSN="${FERRY_PG_DSN:-postgres://ferry:ferry@localhost:5432/ferry?sslmode=disable}"
PG_USER="${FERRY_PG_USER:-ferry}"
PG_DB="${FERRY_PG_DB:-ferry}"
KAFKA_BROKERS="${FERRY_KAFKA_BROKERS:-localhost:9092}"
RUN_ID="$(date +%s)-$$"
KAFKA_READY_TOPIC="${FERRY_KAFKA_READY_TOPIC:-ferry.verify.m1.ready.${RUN_ID}}"
KAFKA_GROUP_ID="${FERRY_KAFKA_GROUP_ID:-ferry-verify-m1-${RUN_ID}}"
SKIP_TESTS="${SKIP_TESTS:-0}"

SERVER_URL="${FERRY_SERVER_URL:-}"
RECEIVER_URL="${FERRY_RECEIVER_URL:-}"
WORKER_URL="${FERRY_WORKER_URL:-}"
SERVER_METRICS_ADDR="${FERRY_METRICS_ADDR:-}"
WORKER_METRICS_ADDR="${FERRY_WORKER_METRICS_ADDR:-}"

# 未显式传入的进程端口用单次 python3 调用同时绑定 5 个 127.0.0.1:0 socket 取出不重复空闲端口再释放；
# 外部显式传入的 URL / Metrics 地址则原样尊重。
if [ -z "$SERVER_URL" ] || [ -z "$RECEIVER_URL" ] || [ -z "$WORKER_URL" ] ||
  [ -z "$SERVER_METRICS_ADDR" ] || [ -z "$WORKER_METRICS_ADDR" ]; then
  read -r RECEIVER_PORT SERVER_PORT WORKER_PORT SERVER_METRICS_PORT WORKER_METRICS_PORT <<<"$(python3 - <<'PY'
import socket

socks = []
for _ in range(5):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    socks.append(s)
print(" ".join(str(s.getsockname()[1]) for s in socks))
for s in socks:
    s.close()
PY
)"
fi
RECEIVER_URL="${RECEIVER_URL:-http://127.0.0.1:${RECEIVER_PORT}}"
SERVER_URL="${SERVER_URL:-http://127.0.0.1:${SERVER_PORT}}"
WORKER_URL="${WORKER_URL:-http://127.0.0.1:${WORKER_PORT}}"
SERVER_METRICS_ADDR="${SERVER_METRICS_ADDR:-127.0.0.1:${SERVER_METRICS_PORT}}"
WORKER_METRICS_ADDR="${WORKER_METRICS_ADDR:-127.0.0.1:${WORKER_METRICS_PORT}}"

PIDS=()
LOG_DIR="$(mktemp -d)"
TEMP_DB="ferry_verify_m1_$(date +%s)_$$"
TEMP_DB_CREATED=0
REDIS_CONTAINER="ferry-verify-m1-redis-${RUN_ID}"
REDIS_STARTED=0

cleanup() {
  local code=$?
  local cleanup_failed=0
  local i

  # ① 按启动逆序停止并 wait 全部本地子进程（ferry-worker → ferry-server → chaos-receiver）。
  for ((i = ${#PIDS[@]} - 1; i >= 0; i--)); do
    local pid="${PIDS[$i]}"
    if [ -n "$pid" ] && kill -0 "$pid" >/dev/null 2>&1; then
      kill -TERM "$pid" >/dev/null 2>&1 || true
      wait "$pid" >/dev/null 2>&1 || true
    fi
  done

  # ② 删除当次临时 Kafka Topic（尚未创建则忽略）。
  docker compose -f deploy/docker-compose.yml exec -T kafka \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --delete --topic "$KAFKA_READY_TOPIC" >/dev/null 2>&1 || true

  # ③ 删除临时 PostgreSQL 数据库。
  if [ "$TEMP_DB_CREATED" = "1" ]; then
    docker compose -f deploy/docker-compose.yml exec -T postgres psql -U "$PG_USER" -d "$PG_DB" \
      -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS ${TEMP_DB} WITH (FORCE);" \
      >/dev/null 2>&1 || cleanup_failed=1
  fi

  # ④ 强制删除当次专属临时 Redis 容器。
  if [ "$REDIS_STARTED" = "1" ]; then
    docker rm -f "$REDIS_CONTAINER" >/dev/null 2>&1 || cleanup_failed=1
  fi

  if [ "$code" -ne 0 ]; then
    echo "verify_m1 failed; recent logs in $LOG_DIR:" >&2
    local f
    for f in "$LOG_DIR"/*.log; do
      [ -f "$f" ] || continue
      echo "=== $f ===" >&2
      tail -n 40 "$f" >&2 || true
    done
    exit "$code"
  fi
  rm -rf "$LOG_DIR"
  if [ "$cleanup_failed" -ne 0 ]; then
    echo "verify_m1 passed but cleanup of temporary PostgreSQL database or Redis container failed" >&2
    exit 1
  fi
  exit 0
}
trap cleanup EXIT

wait_http() {
  local url=$1
  local name=$2
  local i
  for i in $(seq 1 60); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.25
  done
  echo "timed out waiting for $name at $url" >&2
  return 1
}

url_port() {
  local url="${1%/}"
  printf '%s' "${url##*:}"
}

echo "[1/6] Starting Postgres and Kafka via Docker Compose..."
docker compose -f deploy/docker-compose.yml up -d --wait postgres kafka

echo "[2/6] Starting isolated throwaway Redis container (never touches ferry-redis data)..."
docker image inspect redis:7.4-alpine >/dev/null 2>&1 || docker pull redis:7.4-alpine
docker run -d --name "$REDIS_CONTAINER" -p 127.0.0.1::6379 \
  redis:7.4-alpine redis-server --save "" --appendonly no >/dev/null
REDIS_STARTED=1
for _ in $(seq 1 40); do
  if [ "$(docker exec "$REDIS_CONTAINER" redis-cli ping 2>/dev/null || true)" = "PONG" ]; then
    break
  fi
  sleep 0.25
done
if [ "$(docker exec "$REDIS_CONTAINER" redis-cli ping 2>/dev/null || true)" != "PONG" ]; then
  echo "timed out waiting for temp Redis container $REDIS_CONTAINER" >&2
  exit 1
fi
REDIS_ADDR="$(docker port "$REDIS_CONTAINER" 6379/tcp | head -n1)"

echo "[3/6] Creating isolated temp PostgreSQL database ${TEMP_DB}..."
docker compose -f deploy/docker-compose.yml exec -T postgres psql -U "$PG_USER" -d "$PG_DB" \
  -v ON_ERROR_STOP=1 -c "CREATE DATABASE ${TEMP_DB};" >/dev/null
TEMP_DB_CREATED=1
ISOLATED_PG_DSN="$(python3 - "$PG_DSN" "$TEMP_DB" <<'PY'
import sys
import urllib.parse

dsn, temp_db = sys.argv[1], sys.argv[2]
parts = urllib.parse.urlsplit(dsn)
print(urllib.parse.urlunsplit((parts.scheme, parts.netloc, "/" + temp_db, parts.query, parts.fragment)))
PY
)"

if [ "$SKIP_TESTS" = "1" ]; then
  echo "[4/6] Skipping go test (SKIP_TESTS=1) and building binaries..."
else
  echo "[4/6] Running race unit tests and building binaries..."
  # 隔离依赖显式注入：避免默认分支裸连 ferry-redis（未启动则 connection refused，已启动则越界读写 DB 14/15）。
  FERRY_TEST_PG_DSN="$PG_DSN" \
  FERRY_TEST_KAFKA_BROKERS="$KAFKA_BROKERS" \
  FERRY_TEST_REDIS_ADDR="$REDIS_ADDR" \
  FERRY_TEST_REDIS_PASSWORD="" \
    go test -race -count=1 ./...
fi
make build

echo "[5/6] Applying Goose migrations to ${TEMP_DB}, then launching chaos-receiver, ferry-server and ferry-worker [topic=$KAFKA_READY_TOPIC, group=$KAFKA_GROUP_ID]..."
FERRY_PG_DSN="$ISOLATED_PG_DSN" ./.build/ferry-server -migrate-only

FERRY_RECEIVER_ADDR="127.0.0.1:$(url_port "$RECEIVER_URL")" \
  ./.build/chaos-receiver >"$LOG_DIR/chaos-receiver.log" 2>&1 &
PIDS+=($!)

FERRY_HTTP_ADDR="127.0.0.1:$(url_port "$SERVER_URL")" \
FERRY_METRICS_ADDR="$SERVER_METRICS_ADDR" \
FERRY_PG_DSN="$ISOLATED_PG_DSN" \
FERRY_KAFKA_BROKERS="$KAFKA_BROKERS" \
FERRY_KAFKA_READY_TOPIC="$KAFKA_READY_TOPIC" \
FERRY_REDIS_ADDR="$REDIS_ADDR" \
  ./.build/ferry-server >"$LOG_DIR/ferry-server.log" 2>&1 &
PIDS+=($!)

wait_http "$RECEIVER_URL/healthz" "chaos-receiver"
wait_http "$SERVER_URL/readyz" "ferry-server"

FERRY_WORKER_PROBE_ADDR="127.0.0.1:$(url_port "$WORKER_URL")" \
FERRY_WORKER_METRICS_ADDR="$WORKER_METRICS_ADDR" \
FERRY_PG_DSN="$ISOLATED_PG_DSN" \
FERRY_KAFKA_BROKERS="$KAFKA_BROKERS" \
FERRY_KAFKA_READY_TOPIC="$KAFKA_READY_TOPIC" \
FERRY_KAFKA_GROUP_ID="$KAFKA_GROUP_ID" \
FERRY_REDIS_ADDR="$REDIS_ADDR" \
  ./.build/ferry-worker >"$LOG_DIR/ferry-worker.log" 2>&1 &
WORKER_PID=$!
PIDS+=("$WORKER_PID")

wait_http "$WORKER_URL/readyz" "ferry-worker"

echo "[6/6] Running Milestone 1 end-to-end checks..."
SECRET="whsec_m1_verify"
EP_JSON="$(curl -fsS -X POST "$SERVER_URL/v1/endpoints" \
  -H "Content-Type: application/json" \
  -d "{\"name\":\"m1-ok\",\"target_url\":\"$RECEIVER_URL/webhook?secret=$SECRET\",\"signing_secret\":\"$SECRET\"}")"
EP_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$EP_JSON")"
echo "Created Endpoint: $EP_ID"

RAW_PAYLOAD='{"z": 1,   "a": "ferry-m1"}'
IDEM_KEY="m1-idem-${RUN_ID}"
TMP_CODES="$LOG_DIR/codes.txt"
TMP_IDS="$LOG_DIR/ids.txt"
: >"$TMP_CODES"
: >"$TMP_IDS"

REQ_PIDS=()
for _ in $(seq 1 10); do
  (
    resp="$(curl -sS -w '\n%{http_code}' -X POST "$SERVER_URL/v1/tasks" \
      -H "Content-Type: application/json" \
      -H "Idempotency-Key: $IDEM_KEY" \
      -d "{\"endpoint_id\":\"$EP_ID\",\"payload\":$RAW_PAYLOAD}")"
    code="$(tail -n1 <<<"$resp")"
    body="$(sed '$d' <<<"$resp")"
    printf '%s\n' "$code" >>"$TMP_CODES"
    python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$body" >>"$TMP_IDS"
  ) &
  REQ_PIDS+=($!)
done
for pid in "${REQ_PIDS[@]}"; do
  wait "$pid"
done

UNIQUE_IDS="$(sort -u "$TMP_IDS" | wc -l | tr -d ' ')"
if [ "$UNIQUE_IDS" != "1" ]; then
  echo "expected exactly 1 unique task id across 10 concurrent submissions, got $UNIQUE_IDS" >&2
  exit 1
fi
TASK_ID="$(head -n1 "$TMP_IDS")"
echo "Idempotent Task ID: $TASK_ID (codes: $(tr '\n' ' ' <"$TMP_CODES"))"

CONFLICT_CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST "$SERVER_URL/v1/tasks" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $IDEM_KEY" \
  -d "{\"endpoint_id\":\"$EP_ID\",\"payload\":{\"different\":true}}")"
if [ "$CONFLICT_CODE" != "409" ]; then
  echo "expected 409 Conflict for mismatched idempotency payload, got $CONFLICT_CODE" >&2
  exit 1
fi

for _ in $(seq 1 40); do
  STATUS="$(curl -fsS "$SERVER_URL/v1/tasks/$TASK_ID" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')"
  if [ "$STATUS" = "SUCCEEDED" ]; then
    break
  fi
  sleep 0.25
done
if [ "${STATUS:-}" != "SUCCEEDED" ]; then
  echo "expected task $TASK_ID to reach SUCCEEDED, got ${STATUS:-unknown}" >&2
  exit 1
fi

STAT_JSON="$(curl -fsS "$RECEIVER_URL/stats/$TASK_ID")"
python3 - "$STAT_JSON" <<'PY'
import json, sys
stat = json.loads(sys.argv[1])
assert stat["count"] == 1, f"expected count=1, got {stat}"
assert stat["signature_valid"] is True, f"expected signature_valid=True, got {stat}"
PY

BAD_EP_ID="$(curl -fsS -X POST "$SERVER_URL/v1/endpoints" \
  -H "Content-Type: application/json" \
  -d "{\"name\":\"m1-400\",\"target_url\":\"$RECEIVER_URL/webhook/400\"}" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')"

BAD_TASK_ID="$(curl -fsS -X POST "$SERVER_URL/v1/tasks" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: m1-400-${RUN_ID}" \
  -d "{\"endpoint_id\":\"$BAD_EP_ID\",\"payload\":{\"kind\":\"bad\"}}" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')"

for _ in $(seq 1 40); do
  BAD_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$BAD_TASK_ID")"
  BAD_STATUS="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])' <<<"$BAD_JSON")"
  if [ "$BAD_STATUS" = "DEAD_LETTER" ]; then
    break
  fi
  sleep 0.25
done
python3 - "$BAD_JSON" <<'PY'
import json, sys
task = json.loads(sys.argv[1])
assert task["status"] == "DEAD_LETTER", task
assert task["attempt"] == 1, task
assert task["last_error"] == "NON_RETRYABLE_4XX", task
PY

echo "Verifying in-flight cancel lock conflict (409) and SIGTERM graceful drain..."
SLOW_EP_ID="$(curl -fsS -X POST "$SERVER_URL/v1/endpoints" \
  -H "Content-Type: application/json" \
  -d "{\"name\":\"m1-slow\",\"target_url\":\"$RECEIVER_URL/webhook/200?delay_ms=2500\"}" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')"

SLOW_TASK_ID="$(curl -fsS -X POST "$SERVER_URL/v1/tasks" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: m1-slow-${RUN_ID}" \
  -d "{\"endpoint_id\":\"$SLOW_EP_ID\",\"payload\":{\"slow\":true}}" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')"

sleep 0.6
CANCEL_CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST "$SERVER_URL/v1/tasks/$SLOW_TASK_ID/cancel")"
if [ "$CANCEL_CODE" != "409" ]; then
  echo "expected 409 Conflict cancelling in-flight task, got $CANCEL_CODE" >&2
  exit 1
fi

kill -TERM "$WORKER_PID"
wait "$WORKER_PID"

SLOW_STATUS="$(curl -fsS "$SERVER_URL/v1/tasks/$SLOW_TASK_ID" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')"
if [ "$SLOW_STATUS" != "SUCCEEDED" ]; then
  echo "expected in-flight task $SLOW_TASK_ID to finish SUCCEEDED before SIGTERM exit, got $SLOW_STATUS" >&2
  exit 1
fi

echo "Milestone 1 verification passed!"
