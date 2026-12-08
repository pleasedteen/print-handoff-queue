"""命令行操作入口：提交作业、查看状态、配置接收端、查看事件。"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from .client import ApiError, QueueClient

DEFAULT_SERVER = os.environ.get("PREPRESS_QUEUE_URL", "http://127.0.0.1:8765")


def print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=False))


def load_manifest(path: str) -> dict[str, Any]:
    if path == "-":
        return json.load(sys.stdin)
    with Path(path).open("r", encoding="utf-8") as handle:
        value = json.load(handle)
    if not isinstance(value, dict):
        raise ValueError("作业清单必须是 JSON 对象")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qctl", description="本机印前作业队列控制工具")
    parser.add_argument("--server", default=DEFAULT_SERVER, help="队列服务地址")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("health", help="检查队列服务")
    sub.add_parser("wait-health", help="等待队列服务就绪")

    p_submit = sub.add_parser("submit", help="提交一个本地模拟作业清单")
    p_submit.add_argument("manifest", help="JSON 作业清单路径，- 表示标准输入")
    p_submit.add_argument(
        "--targets",
        default=None,
        help="覆盖选中接收端，逗号分隔：preflight,proof",
    )
    p_submit.add_argument("--job-id", default=None, help="覆盖作业 ID")
    p_submit.add_argument("--name", default=None, help="覆盖作业名称")

    p_jobs = sub.add_parser("jobs", help="列出作业")
    p_jobs.add_argument("--status", default=None)
    p_jobs.add_argument("--limit", type=int, default=50)

    p_job = sub.add_parser("job", help="查看单个作业")
    p_job.add_argument("job_id")

    sub.add_parser("overview", help="查看作业与接收端配额总览")
    sub.add_parser("endpoints", help="列出接收端配置和未确认份数")

    p_ep = sub.add_parser("set-endpoint", help="启停接收端或设置未确认份数上限")
    p_ep.add_argument("target", choices=("preflight", "proof"))
    flag = p_ep.add_mutually_exclusive_group()
    flag.add_argument("--enable", action="store_true", help="启用该端的新交付发布")
    flag.add_argument("--disable", action="store_true", help="停用该端的新交付发布")
    p_ep.add_argument("--max-unacked", type=int, default=None, help="未确认结果份数上限")
    p_ep.add_argument("--lease-seconds", type=float, default=None, help="接收领取资格时长")

    p_events = sub.add_parser("events", help="查看队列事件")
    p_events.add_argument("--limit", type=int, default=50)
    p_events.add_argument("--job-id", default=None)

    p_wait = sub.add_parser("wait-job", help="等待作业进入 completed/failed/cancelled")
    p_wait.add_argument("job_id")
    p_wait.add_argument("--timeout", type=float, default=60)
    p_wait.add_argument("--interval", type=float, default=0.5)

    p_del = sub.add_parser("deliveries", help="查看交付记录")
    p_del.add_argument("--target", choices=("preflight", "proof"))
    p_del.add_argument("--job-id", default=None)
    p_del.add_argument("--status", choices=("available", "claimed", "acked"))
    p_del.add_argument("--limit", type=int, default=100)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    client = QueueClient(args.server)

    try:
        if args.command == "health":
            print_json(client.health())
            return 0

        if args.command == "wait-health":
            print_json(client.wait_healthy(timeout=15))
            return 0

        if args.command == "submit":
            manifest = load_manifest(args.manifest)
            if args.targets:
                manifest["targets"] = [t.strip() for t in args.targets.split(",") if t.strip()]
            if args.job_id:
                manifest["job_id"] = args.job_id
            if args.name:
                manifest["name"] = args.name
            result = client.create_job(manifest)
            job = result
            print(
                f"已提交作业 {job['id']} name={job['name']} "
                f"targets={','.join(job['targets'])} status={job['status']}"
            )
            print_json(job)
            return 0

        if args.command == "jobs":
            jobs = client.list_jobs(status=args.status, limit=args.limit)
            if not jobs:
                print("(没有作业)")
                return 0
            for job in jobs:
                print(
                    f"{job['id']:28s} {job['status']:14s} "
                    f"targets={','.join(job['targets']):24s} attempts={job['attempts']} "
                    f"name={job['name']}"
                )
            return 0

        if args.command == "job":
            print_json(client.get_job(args.job_id))
            return 0

        if args.command == "overview":
            print_json(client.overview())
            return 0

        if args.command == "endpoints":
            print_json(client.list_endpoints())
            return 0

        if args.command == "set-endpoint":
            enabled = None
            if args.enable:
                enabled = True
            elif args.disable:
                enabled = False
            endpoint = client.set_endpoint(
                args.target,
                enabled=enabled,
                max_unacked=args.max_unacked,
                lease_seconds=args.lease_seconds,
            )
            print_json(endpoint)
            return 0

        if args.command == "events":
            for event in client.events(limit=args.limit, job_id=args.job_id):
                print(
                    f"{time.strftime('%H:%M:%S', time.localtime(event['ts']))} "
                    f"{event['kind']:24s} {event.get('job_id') or '-':28s} "
                    f"{event.get('target') or '-':10s} {event.get('message')}"
                )
            return 0

        if args.command == "wait-job":
            deadline = time.time() + args.timeout
            while time.time() < deadline:
                job = client.get_job(args.job_id)
                if job["status"] in ("completed", "failed", "cancelled"):
                    print_json(job)
                    return 0 if job["status"] == "completed" else 3
                if job["status"] == "waiting_quota":
                    print(
                        f"作业 {args.job_id} 等待名额/端点: {job.get('waiting_reason')}",
                        flush=True,
                    )
                time.sleep(args.interval)
            print(f"等待作业超时: {args.job_id}", file=sys.stderr)
            return 2

        if args.command == "deliveries":
            deliveries = client.request_json(
                "GET",
                "/api/deliveries?"
                + "&".join(
                    [
                        f"limit={args.limit}",
                        *( [f"target={args.target}"] if args.target else []),
                        *( [f"job_id={args.job_id}"] if args.job_id else []),
                        *( [f"status={args.status}"] if args.status else []),
                    ]
                ),
            )["deliveries"]
            for item in deliveries:
                print(
                    f"{item['id']:24s} job={item['job_id']:28s} target={item['target']:10s} "
                    f"status={item['status']:9s} receiver={item.get('receiver_id') or '-'}"
                )
            return 0

    except ApiError as exc:
        print(f"命令失败: HTTP {exc.status}: {exc.message}", file=sys.stderr)
        if exc.payload is not None:
            print_json(exc.payload)
        return 1
    except (OSError, ValueError) as exc:
        print(f"命令失败: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
