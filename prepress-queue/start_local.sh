#!/usr/bin/env bash
# 启动本机持久化演示环境：队列服务 + 2 个工作进程 + 预检/打样接收程序。
# 所有数据放在 .runtime/local/，可重复执行；重复启动前请先 ./stop_local.sh。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

RUNTIME="$ROOT/.runtime/local"
LOG_DIR="$RUNTIME/logs"
PORT="${PORT:-8765}"
BASE="http://127.0.0.1:${PORT}"
PREFLIGHT_MAX="${PREFLIGHT_MAX:-3}"
PROOF_MAX="${PROOF_MAX:-2}"

mkdir -p "$LOG_DIR" "$RUNTIME/artifacts" "$RUNTIME/inboxes/preflight" "$RUNTIME/inboxes/proof"

start_component() {
  local name="$1"
  shift
  local pid_file="$RUNTIME/$name.pid"
  if [[ -f "$pid_file" ]] && kill -0 "$( <"$pid_file")" 2>/dev/null; then
    echo "[skip] $name 已在运行 (pid=$(<"$pid_file"))"
    return 0
  fi
  nohup python3 -I -u "$@" >>"$LOG_DIR/$name.log" 2>&1 &
  local pid=$!
  echo "$pid" >"$pid_file"
  echo "[start] $name pid=$pid log=$LOG_DIR/$name.log"
}

start_component queue-server queue_server.py \
  --db "$RUNTIME/queue.db" \
  --artifact-root "$RUNTIME/artifacts" \
  --inbox-root "$RUNTIME/inboxes" \
  --host 127.0.0.1 --port "$PORT" \
  --pump-interval 0.2

echo "[wait] 等待队列服务健康检查..."
python3 -I "$ROOT/qctl.py" --server "$BASE" wait-health >/dev/null

python3 -I "$ROOT/qctl.py" --server "$BASE" set-endpoint preflight \
  --enable --max-unacked "$PREFLIGHT_MAX" >/dev/null
python3 -I "$ROOT/qctl.py" --server "$BASE" set-endpoint proof \
  --enable --max-unacked "$PROOF_MAX" >/dev/null
echo "[config] preflight max_unacked=$PREFLIGHT_MAX, proof max_unacked=$PROOF_MAX"

start_component worker-a worker.py --server "$BASE" --id local-worker-a \
  --lease-seconds 10 --poll-interval 0.2
start_component worker-b worker.py --server "$BASE" --id local-worker-b \
  --lease-seconds 10 --poll-interval 0.2
start_component receiver-preflight receiver.py --server "$BASE" \
  --target preflight --id local-preflight \
  --inbox-root "$RUNTIME/inboxes" --lease-seconds 30 --poll-interval 0.2
start_component receiver-proof receiver.py --server "$BASE" \
  --target proof --id local-proof \
  --inbox-root "$RUNTIME/inboxes" --lease-seconds 30 --poll-interval 0.2

cat <<EOF

============================================================
本机印前队列已启动
队列地址: $BASE
运行目录: $RUNTIME
收件箱:   $RUNTIME/inboxes/{preflight,proof}
日志:     $LOG_DIR/*.log

提交示例作业:
  python3 qctl.py --server $BASE submit examples/jobs/normal_both.json
  python3 simulate_jobs.py --server $BASE

查看状态:
  python3 qctl.py --server $BASE overview
  python3 qctl.py --server $BASE jobs
  python3 qctl.py --server $BASE events --limit 20

单独启停接收端:
  ./stop_receiver.sh proof
  ./start_receiver.sh proof

停止全部组件:
  ./stop_local.sh
============================================================
EOF
