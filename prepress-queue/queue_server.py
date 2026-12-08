#!/usr/bin/env python3
"""启动本机印前作业队列 HTTP/SQLite 服务。"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from prepress_queue.server import main

if __name__ == "__main__":
    raise SystemExit(main())
