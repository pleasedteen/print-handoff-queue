#!/usr/bin/env bash
# 停止指定端的接收程序（包括 start_local.sh 启动的默认实例和 start_receiver.sh 自定义实例）。
# 用法: ./stop_receiver.sh <preflight|proof>
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET="${1:-}"
if [[ "$TARGET" != "preflight" && "$TARGET" != "proof" ]]; then
  echo "用法: $0 <preflight|proof>" >&2
  exit 2
fi
RUNTIME="$ROOT/.runtime/local"

stop_pid_file() {
  local pid_file="$1"
  if [[ ! -f "$pid_file" ]]; then return 0; fi
  local pid
  pid="$(<"$pid_file")"
  if kill -0 "$pid" 2>/dev/null; then
    echo "[stop] receiver $TARGET pid=$pid ($(basename "$pid_file"))"
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
      if ! kill -0 "$pid" 2>/dev/null; then break; fi
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
  fi
  rm -f "$pid_file"
}

stop_pid_file "$RUNTIME/receiver-$TARGET.pid"
for pid_file in "$RUNTIME"/receiver-"$TARGET"-*.pid; do
  [[ -e "$pid_file" ]] || continue
  stop_pid_file "$pid_file"
done

echo "[done] $TARGET 接收程序已停止；队列中的 available/claimed 交付仍保留，重启接收程序后可继续领取。"
