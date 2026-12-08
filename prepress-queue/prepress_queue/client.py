"""队列 HTTP API 的标准库客户端，供工作进程、接收程序和 CLI 使用。"""

from __future__ import annotations

import hashlib
import json
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, BinaryIO


class ApiError(RuntimeError):
    def __init__(self, status: int, message: str, payload: Any = None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.payload = payload


class QueueClient:
    def __init__(self, base_url: str, timeout: float = 20.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        raw: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        url = self.base_url + path
        request_headers = {"Accept": "application/json"}
        data: bytes | None = None
        if raw is not None:
            data = raw
        elif body is not None:
            data = json.dumps(body, ensure_ascii=False, sort_keys=True).encode("utf-8")
            request_headers["Content-Type"] = "application/json; charset=utf-8"
        if headers:
            request_headers.update(headers)

        request = urllib.request.Request(
            url, data=data, headers=request_headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout or self.timeout) as response:
                return (
                    response.status,
                    {k: v for k, v in response.headers.items()},
                    response.read(),
                )
        except urllib.error.HTTPError as exc:
            payload_bytes = exc.read()
            try:
                payload = json.loads(payload_bytes.decode("utf-8"))
                message = payload.get("error") or payload.get("message") or exc.reason
            except Exception:
                payload = payload_bytes.decode("utf-8", errors="replace")
                message = str(exc.reason)
            raise ApiError(exc.code, str(message), payload) from exc
        except urllib.error.URLError as exc:
            raise ApiError("NETWORK", f"无法连接队列服务 {url}: {exc.reason}") from exc

    def request_json(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        status, _headers, payload = self._request(
            method, path, body=body, headers=headers, timeout=timeout
        )
        if not payload:
            return {"status": status}
        return json.loads(payload.decode("utf-8"))

    def health(self) -> dict[str, Any]:
        return self.request_json("GET", "/api/health", timeout=5)

    def wait_healthy(self, timeout: float = 15.0, interval: float = 0.2) -> dict[str, Any]:
        import time

        deadline = time.time() + timeout
        last_error: Exception | None = None
        while time.time() < deadline:
            try:
                return self.health()
            except ApiError as exc:
                last_error = exc
                time.sleep(interval)
        raise TimeoutError(f"队列服务在 {timeout:g}s 内未就绪: {last_error}")

    # Jobs / endpoints -------------------------------------------------------

    def create_job(self, manifest: dict[str, Any]) -> dict[str, Any]:
        return self.request_json("POST", "/api/jobs", body=manifest)["job"]

    def get_job(self, job_id: str) -> dict[str, Any]:
        return self.request_json("GET", f"/api/jobs/{job_id}")["job"]

    def list_jobs(self, status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        query = f"?limit={int(limit)}"
        if status:
            query += f"&status={urllib.parse.quote(status)}"
        result = self.request_json("GET", f"/api/jobs{query}")
        return result["jobs"]

    def overview(self) -> dict[str, Any]:
        return self.request_json("GET", "/api/overview")["overview"]

    def list_endpoints(self) -> list[dict[str, Any]]:
        return self.request_json("GET", "/api/endpoints")["endpoints"]

    def set_endpoint(
        self,
        target: str,
        *,
        enabled: bool | None = None,
        max_unacked: int | None = None,
        lease_seconds: float | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if enabled is not None:
            body["enabled"] = enabled
        if max_unacked is not None:
            body["max_unacked"] = max_unacked
        if lease_seconds is not None:
            body["lease_seconds"] = lease_seconds
        return self.request_json("POST", f"/api/endpoints/{target}", body=body)["endpoint"]

    def events(self, limit: int = 100, job_id: str | None = None) -> list[dict[str, Any]]:
        query = f"?limit={int(limit)}"
        if job_id:
            query += f"&job_id={urllib.parse.quote(job_id)}"
        return self.request_json("GET", f"/api/events{query}")["events"]

    # Worker ----------------------------------------------------------------

    def claim_job(self, worker_id: str, lease_seconds: float = 10.0) -> dict[str, Any] | None:
        result = self.request_json(
            "POST",
            "/api/workers/claim",
            body={"worker_id": worker_id, "lease_seconds": lease_seconds},
        )
        return result.get("job")

    def renew_job(
        self, job_id: str, worker_id: str, token: str, lease_seconds: float = 10.0
    ) -> dict[str, Any]:
        return self.request_json(
            "POST",
            f"/api/jobs/{job_id}/renew",
            body={"worker_id": worker_id, "token": token, "lease_seconds": lease_seconds},
        )["job"]

    def submit_artifact(
        self,
        job_id: str,
        worker_id: str,
        token: str,
        data: bytes,
        artifact_name: str,
        sha256: str | None = None,
    ) -> dict[str, Any]:
        digest = sha256_hex(data) if sha256 is None else sha256
        headers = {
            "X-Worker-Id": worker_id,
            "X-Lease-Token": token,
            "X-Artifact-Name": artifact_name,
            "X-Sha256": digest,
            "X-Artifact-Size": str(len(data)),
            "Content-Type": "application/octet-stream",
        }
        _status, _headers, payload = self._request(
            "PUT",
            f"/api/jobs/{job_id}/artifact",
            raw=data,
            headers=headers,
            timeout=60,
        )
        return json.loads(payload.decode("utf-8"))

    # Receivers -------------------------------------------------------------

    def claim_delivery(
        self, target: str, receiver_id: str, lease_seconds: float = 30.0
    ) -> dict[str, Any] | None:
        result = self.request_json(
            "POST",
            "/api/receivers/claim",
            body={
                "target": target,
                "receiver_id": receiver_id,
                "lease_seconds": lease_seconds,
            },
        )
        return result.get("delivery")

    def renew_delivery(
        self, delivery_id: str, receiver_id: str, token: str, lease_seconds: float = 30.0
    ) -> dict[str, Any]:
        return self.request_json(
            "POST",
            f"/api/deliveries/{delivery_id}/renew",
            body={"receiver_id": receiver_id, "token": token, "lease_seconds": lease_seconds},
        )["delivery"]

    def ack_delivery(
        self,
        delivery_id: str,
        receiver_id: str,
        token: str,
        inbox_path: str | Path,
        sha256: str,
    ) -> dict[str, Any]:
        return self.request_json(
            "POST",
            f"/api/deliveries/{delivery_id}/ack",
            body={
                "receiver_id": receiver_id,
                "token": token,
                "inbox_path": str(inbox_path),
                "sha256": sha256,
            },
        )

    def stream_delivery_to_file(
        self, delivery: dict[str, Any], destination: str | Path
    ) -> tuple[int, str]:
        """下载交付产物并流式写入临时/目标文件，返回大小和 SHA-256。"""
        delivery_id = delivery["id"]
        token = delivery["lease_token"]
        url = f"{self.base_url}/api/deliveries/{delivery_id}/artifact"
        request = urllib.request.Request(
            url, headers={"Authorization": f"Bearer {token}", "Accept": "application/octet-stream"}
        )
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        size = 0
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            with destination.open("wb") as handle:
                while True:
                    chunk = response.read(64 * 1024)
                    if not chunk:
                        break
                    handle.write(chunk)
                    digest.update(chunk)
                    size += len(chunk)
                handle.flush()
                import os

                os.fsync(handle.fileno())
        return size, digest.hexdigest()


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
