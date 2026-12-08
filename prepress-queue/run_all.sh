#!/usr/bin/env bash
# 一条命令运行全部测试；会自动启动/停止测试所需的队列、worker 和接收程序。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# 仅使用 Python 标准库；-I 隔离用户站点和环境变量，-u 保证日志及时输出。
exec python3 -I -u run_all.py "$@"
