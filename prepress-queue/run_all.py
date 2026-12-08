#!/usr/bin/env python3
"""一条命令运行全部自动化测试：SQLite 核心单测 + 真实进程端到端场景。

用法：
    python3 run_all.py
或：
    ./run_all.sh

端到端脚本会自行启动队列服务、多个 worker 和 preflight/proof 接收程序，
因此不需要预先启动任何组件。
"""

from __future__ import annotations

import subprocess
import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))


def run_unit_tests() -> bool:
    print("=" * 76)
    print("第一部分：SQLite 队列核心自动化测试")
    print("=" * 76)
    loader = unittest.TestLoader()
    suite = loader.discover(
        start_dir=str(ROOT / "tests"),
        pattern="test_*.py",
        top_level_dir=str(ROOT),
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return result.wasSuccessful()


def run_end_to_end() -> int:
    print("\n" + "=" * 76)
    print("第二部分：真实多进程端到端测试")
    print("=" * 76)
    command = [sys.executable, "-I", "-u", str(ROOT / "scripts" / "run_e2e.py")]
    return subprocess.run(command, cwd=str(ROOT), check=False).returncode


def main() -> int:
    started = time.monotonic()
    unit_ok = run_unit_tests()
    if not unit_ok:
        print("\n单元测试失败，跳过端到端测试。")
        return 1

    e2e_rc = run_end_to_end()
    elapsed = time.monotonic() - started
    print("\n" + "#" * 76)
    if e2e_rc == 0:
        print(f"ALL TESTS PASSED — 总耗时 {elapsed:.1f}s（要求 80s 内）")
        print("#" * 76)
        return 0
    print(f"END-TO-END TEST FAILED rc={e2e_rc}，总耗时 {elapsed:.1f}s")
    print("#" * 76)
    return e2e_rc


if __name__ == "__main__":
    raise SystemExit(main())
