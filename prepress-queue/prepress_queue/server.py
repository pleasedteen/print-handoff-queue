"""本地队列 HTTP 服务：把 SQLite 队列能力暴露给多个工作/接收进程。"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import signal
import tempfile
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .db import (
    TARGETS,
    LeaseInvalidError,
    NotFoundError,
    QueueError,
    QueueStore,
    ValidationError,
)

ROOT = Path(__file__).resolve().parents[1]
logger = logging.getLogger("queue-server")
MAX_ARTIFACT_BYTES = 256 * 1024 * 1024


def build_handler(store_obj: QueueStore, inbox_root: str | Path):
    inbox_root_path = Path(inbox_root)

    class QueueHandler(BaseHTTPRequestHandler):
        store = store_obj
        inbox_root = inbox_root_path
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            logger.debug("%s - %s", self.address_string(), fmt % args)

        # ------------------------------------------------------------ helpers

        def _send_json(self, status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_error(self, exc: Exception) -> None:
            if isinstance(exc, QueueError):
                status = exc.status_code
                message = str(exc)
            elif isinstance(exc, (BrokenPipeError, ConnectionResetError)):
                return
            else:
                logger.exception("未处理的服务异常")
                status = 500
                message = f"内部错误: {exc}"
            try:
                self._send_json(status, {"ok": False, "error": message})
            except Exception:
                pass

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or 0)
            if length > 2_000_000:
                raise ValidationError("JSON 请求体过大")
            raw = self.rfile.read(length) if length > 0 else b""
            if not raw:
                return {}
            try:
                value = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                raise ValidationError(f"无效 JSON: {exc}") from exc
            if not isinstance(value, dict):
                raise ValidationError("请求体必须是 JSON 对象")
            return value

        def _parts(self) -> tuple[list[str], dict[str, list[str]]]:
            parsed = urllib.parse.urlparse(self.path)
            parts = [urllib.parse.unquote(p) for p in parsed.path.strip("/").split("/") if p]
            query = urllib.parse.parse_qs(parsed.query)
            return parts, query

        def _validate_inbox_path(self, inbox_path: str) -> str:
            path = Path(inbox_path).expanduser().resolve()
            root = self.inbox_root.resolve()
            try:
                path.relative_to(root)
            except ValueError as exc:
                raise ValidationError("inbox_path 必须位于队列服务配置的收件箱根目录下") from exc
            if not path.is_file():
                raise ValidationError(f"收件箱产物尚未持久化: {path}")
            return str(path)

        # -------------------------------------------------------------- GET

        def do_GET(self) -> None:  # noqa: N802
            try:
                parts, query = self._parts()
                if parts == ["api", "health"]:
                    self._send_json(200, {"ok": True, "service": "prepress-queue"})
                    return
                if parts == ["api", "overview"]:
                    self._send_json(200, {"ok": True, "overview": self.store.overview()})
                    return
                if parts == ["api", "endpoints"]:
                    self._send_json(200, {"ok": True, "endpoints": self.store.list_endpoints()})
                    return
                if parts == ["api", "jobs"]:
                    status = query.get("status", [None])[0]
                    limit = int(query.get("limit", ["100"])[0])
                    self._send_json(
                        200, {"ok": True, "jobs": self.store.list_jobs(status=status, limit=limit)}
                    )
                    return
                if len(parts) == 3 and parts[:2] == ["api", "jobs"]:
                    job = self.store.require_job(parts[2])
                    self._send_json(200, {"ok": True, "job": job})
                    return
                if parts == ["api", "events"]:
                    limit = int(query.get("limit", ["100"])[0])
                    job_id = query.get("job_id", [None])[0]
                    self._send_json(
                        200,
                        {"ok": True, "events": self.store.list_events(limit=limit, job_id=job_id)},
                    )
                    return
                if parts == ["api", "deliveries"]:
                    target = query.get("target", [None])[0]
                    job_id = query.get("job_id", [None])[0]
                    status = query.get("status", [None])[0]
                    limit = int(query.get("limit", ["200"])[0])
                    self._send_json(
                        200,
                        {
                            "ok": True,
                            "deliveries": self.store.list_deliveries(
                                target=target, job_id=job_id, status=status, limit=limit
                            ),
                        },
                    )
                    return
                if len(parts) == 4 and parts[:2] == ["api", "deliveries"] and parts[3] == "artifact":
                    self._serve_artifact(parts[2])
                    return
                self._send_json(404, {"ok": False, "error": "未知接口"})
            except Exception as exc:  # noqa: BLE001
                self._send_error(exc)

        def _serve_artifact(self, delivery_id: str) -> None:
            auth = self.headers.get("Authorization", "")
            if auth.startswith("Bearer "):
                token = auth[7:].strip()
            else:
                token = self.headers.get("X-Delivery-Token", "").strip()
            delivery = self.store.get_delivery_artifact(delivery_id, token)
            file_path = Path(delivery["artifact_path"])
            size = file_path.stat().st_size
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(size))
            self.send_header("X-Job-Id", delivery["job_id"])
            self.send_header(
                "X-Artifact-Name", urllib.parse.quote(str(delivery.get("artifact_name") or "artifact"))
            )
            self.send_header("X-Sha256", str(delivery.get("artifact_sha256") or ""))
            self.send_header("X-Artifact-Size", str(size))
            self.end_headers()
            with file_path.open("rb") as handle:
                shutil.copyfileobj(handle, self.wfile, length=64 * 1024)

        # ------------------------------------------------------------- POST

        def do_POST(self) -> None:  # noqa: N802
            try:
                parts, _query = self._parts()
                body = self._read_json()

                if parts == ["api", "jobs"]:
                    job = self.store.create_job(body)
                    self._send_json(201, {"ok": True, "job": job})
                    return

                if parts == ["api", "workers", "claim"]:
                    job = self.store.claim_job(
                        str(body.get("worker_id", "")),
                        float(body.get("lease_seconds", 10.0)),
                    )
                    self._send_json(200, {"ok": True, "job": job})
                    return

                if len(parts) == 4 and parts[:2] == ["api", "jobs"] and parts[3] == "renew":
                    job = self.store.renew_job(
                        parts[2],
                        str(body.get("worker_id", "")),
                        str(body.get("token", "")),
                        float(body.get("lease_seconds", 10.0)),
                    )
                    self._send_json(200, {"ok": True, "job": job})
                    return

                if len(parts) == 3 and parts[:2] == ["api", "endpoints"]:
                    endpoint = self.store.set_endpoint(
                        parts[2],
                        enabled=body.get("enabled") if "enabled" in body else None,
                        max_unacked=body.get("max_unacked")
                        if "max_unacked" in body
                        else None,
                        lease_seconds=body.get("lease_seconds")
                        if "lease_seconds" in body
                        else None,
                        actor=str(body.get("actor", "ctl")),
                    )
                    published = self.store.publish_waiting_jobs()
                    self._send_json(
                        200,
                        {"ok": True, "endpoint": endpoint, "published_jobs": published},
                    )
                    return

                if parts == ["api", "receivers", "claim"]:
                    delivery = self.store.claim_delivery(
                        str(body.get("target", "")),
                        str(body.get("receiver_id", "")),
                        float(body.get("lease_seconds", 30.0)),
                    )
                    self._send_json(200, {"ok": True, "delivery": delivery})
                    return

                if len(parts) == 4 and parts[:2] == ["api", "deliveries"] and parts[3] == "ack":
                    inbox_path = self._validate_inbox_path(str(body.get("inbox_path", "")))
                    delivery, published = self.store.ack_delivery(
                        parts[2],
                        str(body.get("receiver_id", "")),
                        str(body.get("token", "")),
                        inbox_path=inbox_path,
                        sha256=body.get("sha256"),
                    )
                    self._send_json(
                        200,
                        {"ok": True, "delivery": delivery, "published_jobs": published},
                    )
                    return

                if len(parts) == 4 and parts[:2] == ["api", "deliveries"] and parts[3] == "renew":
                    delivery = self.store.renew_delivery(
                        parts[2],
                        str(body.get("receiver_id", "")),
                        str(body.get("token", "")),
                        float(body.get("lease_seconds", 30.0)),
                    )
                    self._send_json(200, {"ok": True, "delivery": delivery})
                    return

                if parts == ["api", "pump"]:
                    published = self.store.publish_waiting_jobs()
                    self._send_json(200, {"ok": True, "published_jobs": published})
                    return

                self._send_json(404, {"ok": False, "error": "未知接口"})
            except Exception as exc:  # noqa: BLE001
                self._send_error(exc)

        # -------------------------------------------------------------- PUT

        def do_PUT(self) -> None:  # noqa: N802
            temp_name: str | None = None
            job_id: str | None = None
            worker_id = ""
            try:
                parts, _query = self._parts()
                if not (len(parts) == 4 and parts[:2] == ["api", "jobs"] and parts[3] == "artifact"):
                    self._send_json(404, {"ok": False, "error": "未知接口"})
                    return
                job_id = parts[2]
                worker_id = self.headers.get("X-Worker-Id", "")
                token = self.headers.get("X-Lease-Token", "")
                artifact_name = self.headers.get("X-Artifact-Name", "")
                claimed_sha = self.headers.get("X-Sha256", "")

                try:
                    length = int(self.headers.get("Content-Length", "0") or 0)
                except ValueError as exc:
                    raise ValidationError("Content-Length 无效") from exc
                if length <= 0:
                    raise ValidationError("产物不能为空")
                if length > MAX_ARTIFACT_BYTES:
                    raise ValidationError("产物超过 256MB 模拟上限")

                tmp_dir = self.store.artifact_root / ".tmp"
                tmp_dir.mkdir(parents=True, exist_ok=True)
                fd, temp_name = tempfile.mkstemp(
                    prefix=f"{job_id}.", suffix=".part", dir=str(tmp_dir)
                )
                os.close(fd)
                digest = hashlib.sha256()
                written = 0
                remaining = length
                with open(temp_name, "wb") as handle:
                    while remaining > 0:
                        chunk = self.rfile.read(min(65536, remaining))
                        if not chunk:
                            break
                        handle.write(chunk)
                        digest.update(chunk)
                        written += len(chunk)
                        remaining -= len(chunk)
                    handle.flush()
                    os.fsync(handle.fileno())

                actual_sha = digest.hexdigest()
                if claimed_sha and claimed_sha != actual_sha:
                    raise ValidationError("客户端声明的 SHA-256 与实际上传内容不一致")

                job, publish_info = self.store.submit_artifact(
                    job_id,
                    worker_id,
                    token,
                    temp_path=temp_name,
                    artifact_name=urllib.parse.unquote(artifact_name),
                    sha256=actual_sha,
                    size=written,
                )
                temp_name = None  # 已由队列原子移动到产物目录
                self._send_json(
                    200, {"ok": True, "job": job, "publish": publish_info}
                )
            except Exception as exc:  # noqa: BLE001
                if temp_name:
                    try:
                        os.unlink(temp_name)
                    except OSError:
                        pass
                if isinstance(exc, LeaseInvalidError) and job_id:
                    try:
                        self.store.record_event(
                            "submit_rejected",
                            job_id=job_id,
                            actor=worker_id or None,
                            message=str(exc),
                        )
                    except Exception:  # noqa: BLE001
                        logger.exception("记录提交拒绝事件失败")
                self._send_error(exc)

    return QueueHandler


def create_server(
    db_path: str | Path,
    artifact_root: str | Path,
    inbox_root: str | Path,
    host: str = "127.0.0.1",
    port: int = 8765,
) -> tuple[ThreadingHTTPServer, QueueStore]:
    store = QueueStore(db_path, artifact_root)
    handler = build_handler(store, inbox_root)
    httpd = ThreadingHTTPServer((host, port), handler)
    return httpd, store


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="启动本机印前作业队列服务")
    parser.add_argument("--db", default=str(ROOT / "data" / "queue.db"))
    parser.add_argument("--artifact-root", default=str(ROOT / "data" / "artifacts"))
    parser.add_argument("--inbox-root", default=str(ROOT / "data" / "inboxes"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--pump-interval", type=float, default=0.5)
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    httpd, store = create_server(
        args.db, args.artifact_root, args.inbox_root, args.host, args.port
    )
    actual_port = httpd.server_address[1]
    logger.info(
        "队列服务监听 http://%s:%s db=%s artifacts=%s inboxes=%s",
        args.host, actual_port, args.db, args.artifact_root, args.inbox_root,
    )
    print(f"QUEUE_SERVER_READY http://{args.host}:{actual_port}", flush=True)

    stop_event = threading.Event()

    def _handle_signal(signum: int, frame: Any) -> None:  # noqa: ARG001
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    http_thread = threading.Thread(target=httpd.serve_forever, name="http-server", daemon=True)
    http_thread.start()

    pump_stop = threading.Event()

    def _pump_loop() -> None:
        while not pump_stop.wait(max(0.05, args.pump_interval)):
            try:
                store.publish_waiting_jobs()
            except Exception:  # noqa: BLE001
                logger.exception("后台名额发布失败")

    pump_thread = threading.Thread(target=_pump_loop, name="capacity-pump", daemon=True)
    pump_thread.start()

    try:
        stop_event.wait()
    finally:
        logger.info("收到停止信号，正在关闭队列服务...")
        pump_stop.set()
        httpd.shutdown()
        httpd.server_close()
        logger.info("队列服务已停止")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
