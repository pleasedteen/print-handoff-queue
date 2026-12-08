#!/usr/bin/env python3
"""启动预检/打样接收程序。用法：python3 receiver.py --target preflight"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from prepress_queue.receiver import main

if __name__ == "__main__":
    raise SystemExit(main())
