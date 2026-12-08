#!/usr/bin/env bash
# 单独启动一个预检或打样接收程序。
# 用法: ./start_receiver.sh preflight [receiver-id]
#       ./start_receiver.sh proof [receiver-id]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET="${1:-}"
if [[ "$TARGET" != "preflight" && "$TARGET" != "proof" ]]; then
  echo "用法: $0 <preflight|proof> [receiver-id]" >&2
  exit 2
fi
ID="${2:-local-$TARGET}"
PORT="${PORT:-8765}"
BASE="${PREPRESS_QUEUE_URL:-http://127.0.0.1:${PORT}}"
RUNTIME="$ROOT/.runtime/local"
LOG_DIR="$RUNTIME/logs"
PID_FILE="$RUNTIME/receiver-$TARGET-$ID.pid"

mkdir -p "$LOG_DIR" "$RUNTIME/inboxes/$TARGET"
if [[ -f "$PID_FILE" ]] && kill -0 "$( <"$PID_FILE")" 2>/dev/null; then
  echo "[skip] $TARGET 接收程序 $ID 已在运行 pid=$(<"$PID_FILE")"
  exit 0
fi

nohup python3 -I -u "$ROOT/receiver.py" \
  --server "$BASE" --target "$TARGET" --id "$ID" \
  --inbox-root "$RUNTIME/inboxes" --lease-seconds 30 --poll-interval 0.2 \
  >>"$LOG_DIR/receiver-$TARGET-$ID.log" 2>&1 &
PID=$!
echo "$PID" >"$PID_FILE"
echo "[start] receiver target=$TARGET id=$ID pid=$PID"
echo "日志: $LOG_DIR/receiver-$TARGET-$ID.log"
echo "停止: ./stop_receiver.sh $TARGET"
