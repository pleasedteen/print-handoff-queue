#!/usr/bin/env python3
"""队列命令行工具 qctl。"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from prepress_queue.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
