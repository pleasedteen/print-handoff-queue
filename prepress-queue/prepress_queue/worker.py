"""拼版转换工作进程：领取作业、续期、执行模拟转换并提交产物。"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import signal
import socket
import threading
import time
from pathlib import Path
from typing import Any

from .client import ApiError, QueueClient
from .imposition import simulate_conversion

ROOT = Path(__file__).resolve().parents[1]
logger = logging.getLogger("worker")


class Worker:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.client = QueueClient(args.server, timeout=args.http_timeout)
        self.worker_id = args.id or f"worker-{socket.gethostname()}-{os.getpid()}"
        self.stop_event = threading.Event()
        self.rejection_seen = False
        self.completed = 0

    def _install_signals(self) -> None:
        def _handle(signum: int, frame: Any) -> None:  # noqa: ARG001
            logger.info("worker=%s 收到信号 %s，准备退出", self.worker_id, signum)
            self.stop_event.set()

        signal.signal(signal.SIGTERM, _handle)
        signal.signal(signal.SIGINT, _handle)

    def run(self) -> int:
        self._install_signals()
        logger.info(
            "工作进程启动 id=%s server=%s lease=%.1fs poll=%.2fs stall=%.1fs",
            self.worker_id,
            self.args.server,
            self.args.lease_seconds,
            self.args.poll_interval,
            self.args.stall_seconds,
        )
        try:
            self.client.wait_healthy(timeout=10)
        except Exception as exc:  # noqa: BLE001
            logger.error("队列服务不可用: %s", exc)
            return 1

        while not self.stop_event.is_set():
            if self.args.max_jobs is not None and self.completed >= self.args.max_jobs:
                break
            try:
                job = self.client.claim_job(self.worker_id, self.args.lease_seconds)
            except ApiError as exc:
                logger.warning("领取作业失败: %s", exc)
                self.stop_event.wait(self.args.poll_interval)
                continue
            if job is None:
                self.stop_event.wait(self.args.poll_interval)
                continue

            accepted = self.process_job(job)
            self.completed += 1 if accepted else 0
            if self.args.once or self.args.max_jobs == 1:
                break

        logger.info(
            "工作进程退出 id=%s processed=%d rejection=%s",
            self.worker_id,
            self.completed,
            self.rejection_seen,
        )
        return 2 if self.rejection_seen else 0

    def process_job(self, job: dict[str, Any]) -> bool:
        job_id = job["id"]
        token = job["lease_token"]
        targets = ",".join(job.get("targets", []))
        logger.info(
            "领取作业 job=%s name=%s targets=%s attempt=%s generation=%s lease_expires=%.3f",
            job_id,
            job.get("name"),
            targets,
            job.get("attempts"),
            job.get("lease_generation"),
            float(job.get("lease_expires_at") or 0),
        )

        renew_stop = threading.Event()

        def renew_loop() -> None:
            interval = max(0.2, self.args.lease_seconds / 3.0)
            while not renew_stop.wait(interval):
                try:
                    self.client.renew_job(
                        job_id, self.worker_id, token, self.args.lease_seconds
                    )
                    logger.debug("作业续期成功 job=%s", job_id)
                except ApiError as exc:
                    logger.warning("作业续期失败 job=%s: %s", job_id, exc)
                    return

        # 测试钩子：故意不续期并阻塞，用于验证资格到期后被其他进程接手，
        # 以及旧持有者的迟到提交会被队列拒绝。
        if self.args.stall_seconds > 0:
            logger.warning(
                "故障模拟 worker=%s 将停滞 %.1fs 且不续期 job=%s",
                self.worker_id,
                self.args.stall_seconds,
                job_id,
            )
            time.sleep(self.args.stall_seconds)
        else:
            renewer = threading.Thread(
                target=renew_loop, name=f"lease-renew-{job_id}", daemon=True
            )
            renewer.start()

        try:
            spec = job.get("spec") or {}
            started = time.monotonic()
            data = simulate_conversion(spec)
            elapsed = time.monotonic() - started
            artifact_name = str(spec.get("artifact_name") or f"imposed_{job_id}.pdf")
            digest = hashlib.sha256(data).hexdigest()
            logger.info(
                "拼版转换完成 job=%s bytes=%d sha256=%s elapsed=%.3fs artifact=%s",
                job_id,
                len(data),
                digest[:16],
                elapsed,
                artifact_name,
            )

            result = self.client.submit_artifact(
                job_id,
                self.worker_id,
                token,
                data,
                artifact_name,
                digest,
            )
        except ApiError as exc:
            if exc.status == 409:
                self.rejection_seen = True
                logger.error(
                    "队列拒绝提交 job=%s worker=%s status=409: %s",
                    job_id,
                    self.worker_id,
                    exc.message,
                )
            else:
                logger.error("提交产物失败 job=%s: status=%s %s", job_id, exc.status, exc)
            return False
        except Exception as exc:  # noqa: BLE001
            logger.exception("作业处理异常 job=%s: %s", job_id, exc)
            return False
        finally:
            renew_stop.set()

        publish = result.get("publish") or {}
        if publish.get("published"):
            opened = ", ".join(
                f"{item['target']}->{item['delivery_id']}" for item in publish.get("deliveries", [])
            )
            logger.info("作业交付已开放 job=%s [%s]", job_id, opened)
            return True

        logger.warning(
            "作业 job=%s 已生成持久产物但等待名额/端点，工作进程释放: %s",
            job_id,
            publish.get("reason"),
        )
        # 等待状态不是处理失败：产物已保存，队列恢复名额后会自动发布。
        return True


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="印前拼版转换工作进程")
    parser.add_argument("--server", default="http://127.0.0.1:8765", help="队列服务地址")
    parser.add_argument("--id", default=None, help="工作进程唯一 ID")
    parser.add_argument("--lease-seconds", type=float, default=10.0, help="领取资格时长")
    parser.add_argument("--poll-interval", type=float, default=0.2, help="无作业时轮询间隔")
    parser.add_argument("--once", action="store_true", help="只领取并处理一个作业后退出")
    parser.add_argument("--max-jobs", type=int, default=None, help="最多处理多少个作业")
    parser.add_argument(
        "--stall-seconds",
        type=float,
        default=0.0,
        help="测试钩子：领取后停滞指定秒数且不续期",
    )
    parser.add_argument("--http-timeout", type=float, default=20.0)
    parser.add_argument("--verbose", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    return Worker(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
