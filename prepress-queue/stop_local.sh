#!/usr/bin/env bash
# 停止 start_local.sh 启动的全部组件。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNTIME="$ROOT/.runtime/local"

stop_pid_file() {
  local name="$1"
  local pid_file="$RUNTIME/$name.pid"
  if [[ ! -f "$pid_file" ]]; then
    echo "[skip] $name 没有 pid 文件"
    return 0
  fi
  local pid
  pid="$(<"$pid_file")"
  if kill -0 "$pid" 2>/dev/null; then
    echo "[stop] $name pid=$pid 发送 SIGTERM"
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
      if ! kill -0 "$pid" 2>/dev/null; then break; fi
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      echo "[kill] $name pid=$pid 未退出，发送 SIGKILL"
      kill -KILL "$pid" 2>/dev/null || true
    fi
  else
    echo "[skip] $name pid=$pid 已退出"
  fi
  rm -f "$pid_file"
}

# 先停止所有接收程序实例（含 start_local 默认实例和 start_receiver 自定义实例）。
"$ROOT/stop_receiver.sh" preflight || true
"$ROOT/stop_receiver.sh" proof || true

for component in worker-b worker-a queue-server; do
  stop_pid_file "$component"
done

echo "本地队列组件已停止。数据保留在 $RUNTIME；如需清空请删除该目录。"
