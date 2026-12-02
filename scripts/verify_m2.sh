#!/usr/bin/env bash
# Milestone 2 端到端黑盒验收：deliver_at 定时投递、500 指数退避与 429 Retry-After 恢复、
# 死信筛选与批量重放、Redis FLUSHALL 对账自愈零丢单。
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
KAFKA_READY_TOPIC="${FERRY_KAFKA_READY_TOPIC:-ferry.verify.m2.ready.${RUN_ID}}"
KAFKA_GROUP_ID="${FERRY_KAFKA_GROUP_ID:-ferry-verify-m2-${RUN_ID}}"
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
TEMP_DB="ferry_verify_m2_$(date +%s)_$$"
TEMP_DB_CREATED=0
REDIS_CONTAINER="ferry-verify-m2-redis-${RUN_ID}"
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
    echo "verify_m2 failed; recent logs in $LOG_DIR:" >&2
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
    echo "verify_m2 passed but cleanup of temporary PostgreSQL database or Redis container failed" >&2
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

task_status() {
  curl -fsS "$SERVER_URL/v1/tasks/$1" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])'
}

# wait_task_status 轮询任务状态直到到达期望值或超时（默认 120 次 * 0.25s = 30s）。
wait_task_status() {
  local task_id=$1
  local want=$2
  local max_tries="${3:-120}"
  local status=""
  local i
  for i in $(seq 1 "$max_tries"); do
    status="$(task_status "$task_id")"
    if [ "$status" = "$want" ]; then
      return 0
    fi
    sleep 0.25
  done
  echo "task $task_id did not reach $want within $max_tries tries (last: ${status:-unknown})" >&2
  return 1
}

create_endpoint() {
  local name=$1
  local target_url=$2
  local extra="${3:-}"
  curl -fsS -X POST "$SERVER_URL/v1/endpoints" \
    -H "Content-Type: application/json" \
    -d "{\"name\":\"$name\",\"target_url\":\"$target_url\"${extra}}" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])'
}

# submit_task 提交载荷为 {"probe":true} 的任务；extra 为追加的 JSON 字段片段（如 deliver_at / max_attempts）。
submit_task() {
  local ep_id=$1
  local idem_key=$2
  local extra="${3:-}"
  curl -fsS -X POST "$SERVER_URL/v1/tasks" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: $idem_key" \
    -d "{\"endpoint_id\":\"$ep_id\",\"payload\":{\"probe\":true}${extra}}" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])'
}

echo "[1/7] Starting Postgres and Kafka via Docker Compose..."
docker compose -f deploy/docker-compose.yml up -d --wait postgres kafka

echo "[2/7] Starting isolated throwaway Redis container (never touches ferry-redis data)..."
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

echo "[3/7] Creating isolated temp PostgreSQL database ${TEMP_DB}..."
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
  echo "[4/7] Skipping go test (SKIP_TESTS=1) and building binaries..."
else
  echo "[4/7] Running race unit tests and building binaries..."
  # 隔离依赖显式注入：避免默认分支裸连 ferry-redis（未启动则 connection refused，已启动则越界读写 DB 14/15）。
  FERRY_TEST_PG_DSN="$PG_DSN" \
  FERRY_TEST_KAFKA_BROKERS="$KAFKA_BROKERS" \
  FERRY_TEST_REDIS_ADDR="$REDIS_ADDR" \
  FERRY_TEST_REDIS_PASSWORD="" \
    go test -race -count=1 ./...
fi
make build

echo "[5/7] Applying Goose migrations to ${TEMP_DB}, then launching accelerated ferry-server / ferry-worker / chaos-receiver [topic=$KAFKA_READY_TOPIC, group=$KAFKA_GROUP_ID]..."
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
FERRY_OUTBOX_POLL_INTERVAL=50ms \
FERRY_DELAYED_POLL_INTERVAL=50ms \
FERRY_RECONCILE_INTERVAL=200ms \
FERRY_RECONCILE_GRACE=100ms \
FERRY_SCHEDULER_ERROR_BACKOFF_CAP=200ms \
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
FERRY_BACKOFF_BASE=100ms \
FERRY_BACKOFF_MULTIPLIER=1 \
FERRY_BACKOFF_CAP=1s \
FERRY_BACKOFF_JITTER_RATIO=0 \
FERRY_BACKOFF_JITTER_CAP=0s \
  ./.build/ferry-worker >"$LOG_DIR/ferry-worker.log" 2>&1 &
PIDS+=($!)

wait_http "$WORKER_URL/readyz" "ferry-worker"

SECRET="whsec_m2_verify"

echo "[6/7] Scenario 1: deliver_at scheduled delivery with immediate control probe..."
SCHED_EP_ID="$(create_endpoint m2-scheduled "$RECEIVER_URL/webhook?secret=$SECRET" ",\"signing_secret\":\"$SECRET\"")"
DELIVER_AT="$(python3 - <<'PY'
import datetime

now = datetime.datetime.now(datetime.timezone.utc)
deliver = (now + datetime.timedelta(seconds=4)).replace(microsecond=0)
print(deliver.strftime("%Y-%m-%dT%H:%M:%SZ"))
PY
)"
SCHED_TASK_ID="$(submit_task "$SCHED_EP_ID" "m2-sched-${RUN_ID}" ",\"deliver_at\":\"$DELIVER_AT\"")"
PROBE_TASK_ID="$(submit_task "$SCHED_EP_ID" "m2-probe-${RUN_ID}" "")"
echo "Scheduled Task: $SCHED_TASK_ID (deliver_at=$DELIVER_AT), control probe Task: $PROBE_TASK_ID"

# 立即对照探针必须先成功：证明消费组已完成分配且投递链路畅通。
wait_task_status "$PROBE_TASK_ID" SUCCEEDED

# 机器卡顿导致已越过 deliver_at 时直接失败，不允许假通过。
python3 - "$DELIVER_AT" <<'PY'
import datetime
import sys

deliver = datetime.datetime.fromisoformat(sys.argv[1].replace("Z", "+00:00"))
now = datetime.datetime.now(datetime.timezone.utc)
if now >= deliver:
    sys.exit(f"control probe finished at {now}, after deliver_at {deliver}; rerun to get a truthful window")
PY

# 到期前：定时任务仍为 PENDING，且靶场统计中不存在该任务。
STATUS="$(task_status "$SCHED_TASK_ID")"
if [ "$STATUS" != "PENDING" ]; then
  echo "expected scheduled task $SCHED_TASK_ID to stay PENDING before deliver_at, got $STATUS" >&2
  exit 1
fi
if curl -fsS "$RECEIVER_URL/stats" \
  | python3 -c 'import json,sys; sys.exit(0 if sys.argv[1] not in json.load(sys.stdin)["tasks"] else 1)' \
  "$SCHED_TASK_ID"; then
  :
else
  echo "receiver already delivered scheduled task $SCHED_TASK_ID before deliver_at" >&2
  exit 1
fi

wait_task_status "$SCHED_TASK_ID" SUCCEEDED

ATTEMPTS_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$SCHED_TASK_ID/attempts")"
python3 - "$ATTEMPTS_JSON" <<'PY'
import json
import sys

rows = json.loads(sys.argv[1])["items"]
assert len(rows) == 1, rows
assert rows[0]["attempt_no"] == 1, rows
PY

STAT_JSON="$(curl -fsS "$RECEIVER_URL/stats/$SCHED_TASK_ID")"
python3 - "$STAT_JSON" "$DELIVER_AT" <<'PY'
import datetime
import json
import re
import sys


def parse_ts(ts):
    # Go RFC3339Nano 会截去小数尾零产生 1~9 位小数；先归一化为 6 位微秒再解析，兼容 Python 3.9/3.10。
    normalized = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "000000")[:6], ts.replace("Z", "+00:00"))
    return datetime.datetime.fromisoformat(normalized)


stat = json.loads(sys.argv[1])
deliver = datetime.datetime.fromisoformat(sys.argv[2].replace("Z", "+00:00"))
assert stat["count"] == 1, stat
assert stat["signature_valid"] is True, stat
received = parse_ts(stat["last_received_at"])
assert received >= deliver, f"delivered at {received}, before deliver_at {deliver}"
PY

echo "Scenario 2a: 500 fail_first=2 recovers via exponential backoff..."
EP500_ID="$(create_endpoint m2-backoff500 "$RECEIVER_URL/webhook/500?fail_first=2&secret=$SECRET" ",\"signing_secret\":\"$SECRET\"")"
TASK500_ID="$(submit_task "$EP500_ID" "m2-500-${RUN_ID}")"
wait_task_status "$TASK500_ID" SUCCEEDED

TASK_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$TASK500_ID")"
ATTEMPTS_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$TASK500_ID/attempts")"
STAT_JSON="$(curl -fsS "$RECEIVER_URL/stats/$TASK500_ID")"
python3 - "$TASK_JSON" "$ATTEMPTS_JSON" "$STAT_JSON" <<'PY'
import json
import sys

task = json.loads(sys.argv[1])
assert task["attempt"] == 3, task
rows = json.loads(sys.argv[2])["items"]
assert len(rows) == 3, rows
assert [r["attempt_no"] for r in rows] == [1, 2, 3], rows
assert [r["http_status"] for r in rows] == [500, 500, 200], rows
stat = json.loads(sys.argv[3])
assert stat["count"] == 3, stat
assert stat["signature_valid"] is True, stat
PY

echo "Scenario 2b: 429 Retry-After=1 recovery respected over fast base backoff..."
EP429_ID="$(create_endpoint m2-backoff429 "$RECEIVER_URL/webhook/429?fail_first=2&retry_after=1")"
TASK429_ID="$(submit_task "$EP429_ID" "m2-429-${RUN_ID}")"
wait_task_status "$TASK429_ID" SUCCEEDED

TASK_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$TASK429_ID")"
ATTEMPTS_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$TASK429_ID/attempts")"
python3 - "$TASK_JSON" "$ATTEMPTS_JSON" <<'PY'
import datetime
import json
import re
import sys


def parse_ts(ts):
    # Go RFC3339Nano 会截去小数尾零产生 1~9 位小数；先归一化为 6 位微秒再解析，兼容 Python 3.9/3.10。
    normalized = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "000000")[:6], ts.replace("Z", "+00:00"))
    return datetime.datetime.fromisoformat(normalized)


task = json.loads(sys.argv[1])
assert task["attempt"] == 3, task
rows = json.loads(sys.argv[2])["items"]
assert len(rows) == 3, rows
assert [r["attempt_no"] for r in rows] == [1, 2, 3], rows
assert [r["http_status"] for r in rows] == [429, 429, 200], rows
times = [parse_ts(r["created_at"]) for r in rows]
gaps = [(times[i + 1] - times[i]).total_seconds() for i in range(len(times) - 1)]
assert all(gap >= 0.9 for gap in gaps), f"Retry-After=1 not respected, gaps={gaps}"
PY

echo "Scenario 3: max_attempts exhausted into DEAD_LETTER, list filter, then batch replay..."
DLQ_EP_ID="$(create_endpoint m2-dlq500 "$RECEIVER_URL/webhook/500?fail_first=2")"
DLQ_TASK_ID="$(submit_task "$DLQ_EP_ID" "m2-dlq-${RUN_ID}" ",\"max_attempts\":2")"
wait_task_status "$DLQ_TASK_ID" DEAD_LETTER

TASK_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$DLQ_TASK_ID")"
python3 - "$TASK_JSON" <<'PY'
import json
import sys

task = json.loads(sys.argv[1])
assert task["attempt"] == 2, task
assert task["replay_count"] == 0, task
assert task["last_error"] == "MAX_ATTEMPTS_EXHAUSTED", task
PY

LIST_JSON="$(curl -fsS "$SERVER_URL/v1/tasks?status=DEAD_LETTER&endpoint_id=$DLQ_EP_ID&limit=200")"
python3 - "$LIST_JSON" "$DLQ_TASK_ID" <<'PY'
import json
import sys

items = json.loads(sys.argv[1])["items"]
ids = [item["id"] for item in items]
assert sys.argv[2] in ids, f"task not in DEAD_LETTER list: {ids}"
PY

REPLAY_JSON="$(curl -fsS -X POST "$SERVER_URL/v1/dlq/replay" \
  -H "Content-Type: application/json" \
  -d "{\"task_ids\":[\"$DLQ_TASK_ID\"]}")"
python3 - "$REPLAY_JSON" "$DLQ_TASK_ID" <<'PY'
import json
import sys

resp = json.loads(sys.argv[1])
assert resp["replayed_count"] == 1, resp
assert sys.argv[2] in resp["task_ids"], resp
PY

wait_task_status "$DLQ_TASK_ID" SUCCEEDED

TASK_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$DLQ_TASK_ID")"
ATTEMPTS_JSON="$(curl -fsS "$SERVER_URL/v1/tasks/$DLQ_TASK_ID/attempts")"
python3 - "$TASK_JSON" "$ATTEMPTS_JSON" <<'PY'
import json
import sys

task = json.loads(sys.argv[1])
assert task["replay_count"] == 1, task
assert task["attempt"] == 1, task
rows = json.loads(sys.argv[2])["items"]
actual = [(row["replay_count"], row["attempt_no"], row["http_status"]) for row in rows]
assert actual == [(0, 1, 500), (0, 2, 500), (1, 1, 200)], actual
PY

echo "Scenario 4: Redis FLUSHALL disaster drill with Reconciliation self-healing (20 delayed tasks, zero loss)..."
FLUSH_EP_ID="$(create_endpoint m2-flush "$RECEIVER_URL/webhook?secret=$SECRET" ",\"signing_secret\":\"$SECRET\"")"
FLUSH_DELIVER_AT="$(python3 - <<'PY'
import datetime

now = datetime.datetime.now(datetime.timezone.utc)
deliver = (now + datetime.timedelta(seconds=6)).replace(microsecond=0)
print(deliver.strftime("%Y-%m-%dT%H:%M:%SZ"))
PY
)"
FLUSH_TASK_IDS=()
for i in $(seq 1 20); do
  FLUSH_TASK_IDS+=("$(submit_task "$FLUSH_EP_ID" "m2-flush-${RUN_ID}-$i" ",\"deliver_at\":\"$FLUSH_DELIVER_AT\"")")
done

# 硬前置屏障：20 条任务必须全部离开 PostgreSQL outbox 进入 Redis 延迟池后才能执行灾难演练，
# 排除 OutboxRelay 滞后补写造成的假自愈；等待窗口必须短于剩余交付延迟。
ZCARD=""
for _ in $(seq 1 16); do
  ZCARD="$(docker exec "$REDIS_CONTAINER" redis-cli ZCARD ferry:delayed)"
  if [ "$ZCARD" = "20" ]; then
    break
  fi
  sleep 0.25
done
if [ "$ZCARD" != "20" ]; then
  echo "expected ZCARD ferry:delayed == 20 before deliver_at, got ${ZCARD:-none}" >&2
  exit 1
fi

docker exec "$REDIS_CONTAINER" redis-cli FLUSHALL >/dev/null
DBSIZE="$(docker exec "$REDIS_CONTAINER" redis-cli DBSIZE)"
if [ "$DBSIZE" != "0" ]; then
  echo "expected DBSIZE == 0 right after FLUSHALL, got $DBSIZE" >&2
  exit 1
fi

# 后台 Reconciliation 扫表回灌延迟池并投递完毕：20 条全部 SUCCEEDED，零丢单。
for task_id in "${FLUSH_TASK_IDS[@]}"; do
  wait_task_status "$task_id" SUCCEEDED 240
done

for task_id in "${FLUSH_TASK_IDS[@]}"; do
  STAT_JSON="$(curl -fsS "$RECEIVER_URL/stats/$task_id")"
  python3 - "$STAT_JSON" "$task_id" <<'PY'
import json
import sys

stat = json.loads(sys.argv[1])
assert stat["count"] >= 1, f"task {sys.argv[2]} never delivered: {stat}"
assert stat["signature_valid"] is True, stat
PY
done

echo "Milestone 2 verification passed!"
