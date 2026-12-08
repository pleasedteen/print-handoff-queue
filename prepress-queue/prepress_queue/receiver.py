"""分端接收程序：领取交付、把同一份产物持久化到本地收件箱、校验后确认。"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import signal
import socket
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from .client import ApiError, QueueClient
from .db import fsync_directory

ROOT = Path(__file__).resolve().parents[1]
logger = logging.getLogger("receiver")


def hash_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(64 * 1024)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return size, digest.hexdigest()


class Receiver:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.target = args.target
        self.client = QueueClient(args.server, timeout=args.http_timeout)
        self.receiver_id = args.id or f"receiver-{self.target}-{socket.gethostname()}-{os.getpid()}"
        self.inbox_dir = Path(args.inbox_root) / self.target
        self.tmp_dir = self.inbox_dir / ".tmp"
        self.inbox_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        self.stop_event = threading.Event()
        self.acked = 0
        self.rejection_seen = False

    def _install_signals(self) -> None:
        def _handle(signum: int, frame: Any) -> None:  # noqa: ARG001
            logger.info("receiver=%s target=%s 收到信号 %s", self.receiver_id, self.target, signum)
            self.stop_event.set()

        signal.signal(signal.SIGTERM, _handle)
        signal.signal(signal.SIGINT, _handle)

    def run(self) -> int:
        self._install_signals()
        logger.info(
            "接收程序启动 id=%s target=%s inbox=%s lease=%.1fs slow=%.1fs",
            self.receiver_id,
            self.target,
            self.inbox_dir,
            self.args.lease_seconds,
            self.args.slow_seconds,
        )
        try:
            self.client.wait_healthy(timeout=10)
        except Exception as exc:  # noqa: BLE001
            logger.error("队列服务不可用: %s", exc)
            return 1

        while not self.stop_event.is_set():
            if self.args.max_deliveries is not None and self.acked >= self.args.max_deliveries:
                break
            try:
                delivery = self.client.claim_delivery(
                    self.target, self.receiver_id, self.args.lease_seconds
                )
            except ApiError as exc:
                logger.warning("领取交付失败 target=%s: %s", self.target, exc)
                self.stop_event.wait(self.args.poll_interval)
                continue
            if delivery is None:
                self.stop_event.wait(self.args.poll_interval)
                continue

            ok = self.process_delivery(delivery)
            if ok:
                self.acked += 1
            if self.args.once:
                break

        logger.info(
            "接收程序退出 id=%s target=%s acked=%d rejection=%s",
            self.receiver_id,
            self.target,
            self.acked,
            self.rejection_seen,
        )
        return 2 if self.rejection_seen else 0

    def final_path(self, delivery: dict[str, Any]) -> Path:
        artifact_name = Path(str(delivery.get("artifact_name") or "artifact")).name
        return self.inbox_dir / f"{delivery['job_id']}__{artifact_name}"

    def process_delivery(self, delivery: dict[str, Any]) -> bool:
        delivery_id = delivery["id"]
        job_id = delivery["job_id"]
        expected_sha = delivery.get("artifact_sha256")
        expected_size = int(delivery.get("artifact_size") or 0)
        final_path = self.final_path(delivery)

        logger.info(
            "领取交付 delivery=%s job=%s target=%s artifact=%s",
            delivery_id,
            job_id,
            self.target,
            final_path.name,
        )

        if self.args.slow_seconds > 0:
            logger.info(
                "慢接收端模拟：保持领取资格并处理 %.1fs delivery=%s",
                self.args.slow_seconds,
                delivery_id,
            )
            time.sleep(self.args.slow_seconds)

        # 进程可能在上次“已落盘但尚未确认”时退出；同一作业每端只保留一个
        # 确定性文件名，校验通过后直接补确认，不产生第二份可用产物。
        if final_path.exists():
            size, sha = hash_file(final_path)
            if sha == expected_sha and (expected_size == 0 or size == expected_size):
                logger.info("收件箱已存在完整产物，跳过重复下载并确认: %s", final_path)
                return self._ack(delivery, final_path, sha)
            logger.warning("已存在文件校验失败，将重新下载覆盖: %s", final_path)

        tmp_path = self.tmp_dir / f"{delivery_id}.{os.getpid()}.{uuid.uuid4().hex}.part"
        try:
            size, sha = self.client.stream_delivery_to_file(delivery, tmp_path)
            if expected_sha and sha != expected_sha:
                raise RuntimeError(f"下载产物 SHA-256 不匹配: {sha} != {expected_sha}")
            if expected_size and size != expected_size:
                raise RuntimeError(f"下载产物大小不匹配: {size} != {expected_size}")

            os.replace(tmp_path, final_path)
            fsync_directory(self.inbox_dir)
            logger.info(
                "产物已持久化到本地收件箱 job=%s path=%s bytes=%d sha=%s",
                job_id,
                final_path,
                size,
                sha[:16],
            )
            return self._ack(delivery, final_path, sha)
        except ApiError as exc:
            if exc.status == 409:
                self.rejection_seen = True
                logger.error("确认被队列拒绝 delivery=%s: %s", delivery_id, exc.message)
            else:
                logger.error("接收交付失败 delivery=%s: %s", delivery_id, exc)
            return False
        except Exception as exc:  # noqa: BLE001
            logger.exception("接收交付异常 delivery=%s: %s", delivery_id, exc)
            return False
        finally:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass

    def _ack(self, delivery: dict[str, Any], path: Path, sha: str) -> bool:
        try:
            self.client.ack_delivery(
                delivery["id"],
                self.receiver_id,
                delivery["lease_token"],
                path,
                sha,
            )
            logger.info("确认完成 target=%s job=%s path=%s", self.target, delivery["job_id"], path)
            return True
        except ApiError as exc:
            if exc.status == 409:
                self.rejection_seen = True
                logger.error("确认资格无效 delivery=%s: %s", delivery["id"], exc.message)
            else:
                logger.error("确认失败 delivery=%s: %s", delivery["id"], exc)
            return False


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="按接收端领取并保存印前产物")
    parser.add_argument("--server", default="http://127.0.0.1:8765")
    parser.add_argument("--target", required=True, choices=("preflight", "proof"), help="接收端")
    parser.add_argument("--id", default=None, help="接收程序唯一 ID")
    parser.add_argument(
        "--inbox-root",
        default=str(ROOT / "data" / "inboxes"),
        help="本地收件箱根目录（其下按 target 分目录）",
    )
    parser.add_argument("--lease-seconds", type=float, default=30.0)
    parser.add_argument("--poll-interval", type=float, default=0.2)
    parser.add_argument("--once", action="store_true", help="领取并处理一个交付后退出")
    parser.add_argument("--max-deliveries", type=int, default=None)
    parser.add_argument("--slow-seconds", type=float, default=0.0, help="模拟慢接收处理")
    parser.add_argument("--http-timeout", type=float, default=30.0)
    parser.add_argument("--verbose", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    return Receiver(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
