#!/usr/bin/env bash
# 便捷入口：从 /workspace 直接运行项目内的一键测试命令。
set -euo pipefail
WRAPPER_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$WRAPPER_DIR/prepress-queue/run_all.sh" "$@"
