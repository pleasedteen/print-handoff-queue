#!/usr/bin/env python3
"""向本地队列提交 examples/jobs 下的模拟印前作业。

示例：
    python3 simulate_jobs.py
    python3 simulate_jobs.py --targets proof --repeat 3 --unique
    PREPRESS_QUEUE_URL=http://127.0.0.1:8765 python3 simulate_jobs.py
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from prepress_queue.client import QueueClient  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="提交本地模拟印前作业")
    parser.add_argument(
        "--server",
        default=__import__("os").environ.get("PREPRESS_QUEUE_URL", "http://127.0.0.1:8765"),
    )
    parser.add_argument("--jobs-dir", default=str(ROOT / "examples" / "jobs"))
    parser.add_argument("--repeat", type=int, default=1, help="每个清单重复提交轮数")
    parser.add_argument("--unique", action="store_true", help="为每次提交生成新的 job_id")
    parser.add_argument("--targets", default=None, help="覆盖 targets，例如 preflight,proof")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    client = QueueClient(args.server)
    client.wait_healthy(timeout=10)

    jobs_path = Path(args.jobs_dir)
    if jobs_path.is_file():
        job_files = [jobs_path]
    else:
        job_files = sorted(jobs_path.glob("*.json"))
    if not job_files:
        print(f"未找到作业清单: {args.jobs_dir}")
        return 1

    targets_override = None
    if args.targets:
        targets_override = [item.strip() for item in args.targets.split(",") if item.strip()]

    submitted = 0
    for round_index in range(max(1, args.repeat)):
        for file_index, path in enumerate(job_files):
            manifest = json.loads(path.read_text(encoding="utf-8"))
            if targets_override:
                manifest["targets"] = targets_override
            if args.unique:
                base_id = str(manifest.get("job_id") or path.stem)
                manifest["job_id"] = (
                    f"{base_id}-{time.strftime('%H%M%S')}-R{round_index}-"
                    f"{file_index}-{uuid.uuid4().hex[:6]}"
                )
            job = client.create_job(manifest)
            submitted += 1
            print(
                f"[submit] {job['id']:32s} targets={','.join(job['targets']):24s} "
                f"name={job['name']}"
            )

    print(f"\n共提交 {submitted} 个作业。可用以下命令观察：")
    print(f"  python3 qctl.py --server {args.server} overview")
    print(f"  python3 qctl.py --server {args.server} jobs")
    print(f"  python3 qctl.py --server {args.server} events --limit 30")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
