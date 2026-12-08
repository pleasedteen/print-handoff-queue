"""SQLite 持久化队列核心。

所有跨进程状态都在同一个 SQLite 数据库中。领取、续期、提交和确认均使用
``BEGIN IMMEDIATE`` 事务，保证多工作进程/多接收端并发时的资格与配额正确。
"""

from __future__ import annotations

import json
import os
import re
import secrets
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Mapping

TARGET_PREFLIGHT = "preflight"
TARGET_PROOF = "proof"
TARGETS = (TARGET_PREFLIGHT, TARGET_PROOF)

JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
ARTIFACT_NAME_RE = re.compile(r"^[A-Za-z0-9._一-鿿-]{1,160}$")


class QueueError(RuntimeError):
    """队列业务错误。"""

    status_code = 400


class ValidationError(QueueError):
    status_code = 400


class NotFoundError(QueueError):
    status_code = 404


class LeaseInvalidError(QueueError):
    """领取资格不存在、属于其他进程、令牌不匹配或已经到期。"""

    status_code = 409


def now_ts() -> float:
    return time.time()


def fsync_file(path: str | Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_directory(path: str | Path) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(str(path), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def safe_artifact_name(name: str) -> str:
    name = Path(str(name)).name
    if name in ("", ".", "..") or not ARTIFACT_NAME_RE.fullmatch(name):
        raise ValidationError(f"非法产物文件名: {name!r}")
    return name


class QueueStore:
    """队列状态存储。每个公开操作使用独立连接，可被多个进程/线程调用。"""

    def __init__(self, db_path: str | Path, artifact_root: str | Path | None = None):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.artifact_root = Path(artifact_root) if artifact_root is not None else self.db_path.parent / "artifacts"
        self.artifact_root.mkdir(parents=True, exist_ok=True)
        (self.artifact_root / ".tmp").mkdir(parents=True, exist_ok=True)
        self.init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS endpoint_config (
                    target TEXT PRIMARY KEY CHECK (target IN ('preflight','proof')),
                    enabled INTEGER NOT NULL DEFAULT 1,
                    max_unacked INTEGER NOT NULL DEFAULT 3 CHECK (max_unacked BETWEEN 1 AND 1000),
                    lease_seconds REAL NOT NULL DEFAULT 30 CHECK (lease_seconds BETWEEN 1 AND 3600),
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    source TEXT,
                    spec_json TEXT NOT NULL,
                    targets_json TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN
                        ('queued','running','waiting_quota','completed','failed','cancelled')),
                    priority INTEGER NOT NULL DEFAULT 100,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    lease_owner TEXT,
                    lease_token TEXT,
                    lease_expires_at REAL,
                    lease_generation INTEGER NOT NULL DEFAULT 0,
                    artifact_path TEXT,
                    artifact_name TEXT,
                    artifact_sha256 TEXT,
                    artifact_size INTEGER,
                    error TEXT,
                    waiting_reason TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    completed_at REAL
                );

                CREATE INDEX IF NOT EXISTS idx_jobs_claim
                    ON jobs(status, priority, created_at);
                CREATE INDEX IF NOT EXISTS idx_jobs_waiting
                    ON jobs(status, created_at);

                CREATE TABLE IF NOT EXISTS deliveries (
                    id TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL REFERENCES jobs(id),
                    target TEXT NOT NULL CHECK (target IN ('preflight','proof')),
                    status TEXT NOT NULL CHECK (status IN ('available','claimed','acked')),
                    receiver_id TEXT,
                    lease_token TEXT,
                    lease_expires_at REAL,
                    lease_generation INTEGER NOT NULL DEFAULT 0,
                    inbox_path TEXT,
                    received_sha256 TEXT,
                    created_at REAL NOT NULL,
                    claimed_at REAL,
                    acked_at REAL,
                    UNIQUE(job_id, target)
                );

                CREATE INDEX IF NOT EXISTS idx_deliveries_claim
                    ON deliveries(target, status, created_at);
                CREATE INDEX IF NOT EXISTS idx_deliveries_job
                    ON deliveries(job_id);

                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    kind TEXT NOT NULL,
                    job_id TEXT,
                    target TEXT,
                    actor TEXT,
                    message TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts DESC);
                """
            )
            now = now_ts()
            for target in TARGETS:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO endpoint_config
                        (target, enabled, max_unacked, lease_seconds, created_at, updated_at)
                    VALUES (?, 1, 3, 30, ?, ?)
                    """,
                    (target, now, now),
                )
        finally:
            conn.close()

    # ------------------------------------------------------------------ events

    def _add_event(
        self,
        conn: sqlite3.Connection,
        kind: str,
        *,
        job_id: str | None = None,
        target: str | None = None,
        actor: str | None = None,
        message: str = "",
        ts: float | None = None,
    ) -> None:
        conn.execute(
            "INSERT INTO events(ts, kind, job_id, target, actor, message) VALUES (?,?,?,?,?,?)",
            (ts if ts is not None else now_ts(), kind, job_id, target, actor, message),
        )

    def record_event(
        self,
        kind: str,
        *,
        job_id: str | None = None,
        target: str | None = None,
        actor: str | None = None,
        message: str = "",
    ) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._add_event(
                conn, kind, job_id=job_id, target=target, actor=actor, message=message
            )
            conn.commit()
        finally:
            conn.close()

    def list_events(self, limit: int = 100, job_id: str | None = None) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        conn = self._connect()
        try:
            if job_id:
                rows = conn.execute(
                    "SELECT * FROM events WHERE job_id=? ORDER BY id DESC LIMIT ?",
                    (job_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)
                ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()

    # ------------------------------------------------------------------ jobs

    @staticmethod
    def job_to_dict(row: sqlite3.Row | Mapping[str, Any]) -> dict[str, Any]:
        data = dict(row)
        targets_raw = data.pop("targets_json", None)
        spec_raw = data.pop("spec_json", None)
        if isinstance(targets_raw, str):
            data["targets"] = json.loads(targets_raw)
        else:
            data["targets"] = targets_raw or []
        if isinstance(spec_raw, str):
            data["spec"] = json.loads(spec_raw)
        else:
            data["spec"] = spec_raw or {}
        return data

    def create_job(self, manifest: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(manifest, Mapping):
            raise ValidationError("作业清单必须是 JSON 对象")
        targets = manifest.get("targets", [TARGET_PREFLIGHT, TARGET_PROOF])
        if isinstance(targets, str):
            targets = [t.strip() for t in targets.split(",") if t.strip()]
        if not targets or any(t not in TARGETS for t in targets):
            raise ValidationError("targets 必须是 preflight/proof 的非空子集")
        # 去重并保持提交顺序。
        targets = list(dict.fromkeys(str(t) for t in targets))

        job_id = str(manifest.get("job_id") or "").strip()
        if not job_id:
            job_id = f"JOB-{time.strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"
        if not JOB_ID_RE.fullmatch(job_id):
            raise ValidationError("job_id 只能包含字母、数字、点、下划线和连字符")

        existing = self.get_job(job_id)
        if existing is not None:
            return existing

        name = str(manifest.get("name") or job_id)[:200]
        source = manifest.get("source")
        source = str(source) if source is not None else None
        priority = int(manifest.get("priority", 100) or 100)
        now = now_ts()
        spec_json = json.dumps(dict(manifest), ensure_ascii=False, sort_keys=True)

        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                INSERT INTO jobs
                    (id, name, source, spec_json, targets_json, status, priority,
                     attempts, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, 'queued', ?, 0, ?, ?)
                """,
                (job_id, name, source, spec_json, json.dumps(targets), priority, now, now),
            )
            self._add_event(
                conn,
                "job_submitted",
                job_id=job_id,
                actor=str(manifest.get("submitter", "client")),
                message=f"提交作业，选中接收端: {','.join(targets)}",
                ts=now,
            )
            conn.commit()
        except sqlite3.IntegrityError as exc:
            conn.rollback()
            if "PRIMARY KEY" in str(exc):
                return self.get_job(job_id)  # type: ignore[return-value]
            raise
        finally:
            conn.close()
        return self.get_job(job_id)  # type: ignore[return-value]

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            return self.job_to_dict(row) if row is not None else None
        finally:
            conn.close()

    def require_job(self, job_id: str) -> dict[str, Any]:
        job = self.get_job(job_id)
        if job is None:
            raise NotFoundError(f"作业不存在: {job_id}")
        return job

    def list_jobs(self, status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        conn = self._connect()
        try:
            if status:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE status=? ORDER BY created_at DESC LIMIT ?",
                    (status, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)
                ).fetchall()
            return [self.job_to_dict(row) for row in rows]
        finally:
            conn.close()

    # ------------------------------------------------------------- endpoints

    def get_endpoint(self, target: str) -> dict[str, Any]:
        if target not in TARGETS:
            raise ValidationError(f"未知接收端: {target}")
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM endpoint_config WHERE target=?", (target,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"接收端未初始化: {target}")
            result = dict(row)
            stats = conn.execute(
                """
                SELECT status, COUNT(*) AS c FROM deliveries
                WHERE target=? GROUP BY status
                """,
                (target,),
            ).fetchall()
            counts = {r["status"]: int(r["c"]) for r in stats}
            result["available_count"] = counts.get("available", 0)
            result["claimed_count"] = counts.get("claimed", 0)
            result["acked_count"] = counts.get("acked", 0)
            result["outstanding_count"] = (
                result["available_count"] + result["claimed_count"]
            )
            return result
        finally:
            conn.close()

    def list_endpoints(self) -> list[dict[str, Any]]:
        return [self.get_endpoint(target) for target in TARGETS]

    def set_endpoint(
        self,
        target: str,
        *,
        enabled: bool | None = None,
        max_unacked: int | None = None,
        lease_seconds: float | None = None,
        actor: str = "ctl",
    ) -> dict[str, Any]:
        if target not in TARGETS:
            raise ValidationError(f"未知接收端: {target}")
        if max_unacked is not None and not (1 <= int(max_unacked) <= 1000):
            raise ValidationError("max_unacked 必须在 1..1000 之间")
        if lease_seconds is not None and not (1.0 <= float(lease_seconds) <= 3600.0):
            raise ValidationError("lease_seconds 必须在 1..3600 之间")
        now = now_ts()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM endpoint_config WHERE target=?", (target,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"接收端未初始化: {target}")
            new_enabled = int(row["enabled"] if enabled is None else bool(enabled))
            new_max = int(row["max_unacked"] if max_unacked is None else max_unacked)
            new_lease = float(row["lease_seconds"] if lease_seconds is None else lease_seconds)
            conn.execute(
                """
                UPDATE endpoint_config
                SET enabled=?, max_unacked=?, lease_seconds=?, updated_at=?
                WHERE target=?
                """,
                (new_enabled, new_max, new_lease, now, target),
            )
            changes = []
            if enabled is not None and bool(row["enabled"]) != bool(enabled):
                changes.append(f"enabled={new_enabled}")
            if max_unacked is not None and int(row["max_unacked"]) != new_max:
                changes.append(f"max_unacked={new_max}")
            if lease_seconds is not None and float(row["lease_seconds"]) != new_lease:
                changes.append(f"lease_seconds={new_lease:g}")
            if changes:
                self._add_event(
                    conn,
                    "endpoint_config_changed",
                    target=target,
                    actor=actor,
                    message=", ".join(changes),
                    ts=now,
                )
            conn.commit()
        finally:
            conn.close()
        return self.get_endpoint(target)

    def overview(self) -> dict[str, Any]:
        conn = self._connect()
        try:
            job_rows = conn.execute(
                "SELECT status, COUNT(*) AS c FROM jobs GROUP BY status"
            ).fetchall()
            job_counts = {status: 0 for status in (
                "queued", "running", "waiting_quota", "completed", "failed", "cancelled"
            )}
            for row in job_rows:
                job_counts[row["status"]] = int(row["c"])
            delivery_rows = conn.execute(
                "SELECT target, status, COUNT(*) AS c FROM deliveries GROUP BY target, status"
            ).fetchall()
            delivery_counts: dict[str, dict[str, int]] = {
                target: {"available": 0, "claimed": 0, "acked": 0} for target in TARGETS
            }
            for row in delivery_rows:
                delivery_counts[row["target"]][row["status"]] = int(row["c"])
            endpoints = []
            for target in TARGETS:
                cfg = conn.execute(
                    "SELECT * FROM endpoint_config WHERE target=?", (target,)
                ).fetchone()
                stats = delivery_counts[target]
                endpoints.append(
                    {
                        "target": target,
                        "enabled": bool(cfg["enabled"]),
                        "max_unacked": int(cfg["max_unacked"]),
                        "lease_seconds": float(cfg["lease_seconds"]),
                        **stats,
                        "outstanding": stats["available"] + stats["claimed"],
                    }
                )
            return {
                "service": "prepress-queue",
                "time": now_ts(),
                "jobs": job_counts,
                "endpoints": endpoints,
            }
        finally:
            conn.close()

    # ------------------------------------------------------------- leases

    @staticmethod
    def _require_active_job_lease(
        job: sqlite3.Row, worker_id: str, token: str, now: float
    ) -> None:
        if job is None or job["status"] != "running":
            raise LeaseInvalidError(f"作业 {job['id'] if job is not None else '?'} 当前没有有效工作领取资格")
        if job["lease_owner"] != worker_id or job["lease_token"] != token:
            raise LeaseInvalidError("工作进程 ID 或领取令牌不匹配，资格可能已被其他进程接手")
        expires = job["lease_expires_at"]
        if expires is None or float(expires) <= now:
            raise LeaseInvalidError("工作领取资格已到期，其他进程可以接手")

    def claim_job(self, worker_id: str, lease_seconds: float = 10.0) -> dict[str, Any] | None:
        if not worker_id or not isinstance(worker_id, str):
            raise ValidationError("worker_id 不能为空")
        lease_seconds = float(lease_seconds)
        if not (0.05 <= lease_seconds <= 3600.0):
            raise ValidationError("lease_seconds 必须在 0.05..3600 之间")

        # 领取新作业前，尽量先把名额已恢复的等待作业重新开放交付。
        self.publish_waiting_jobs()

        now = now_ts()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT * FROM jobs
                WHERE status = 'queued'
                   OR (status = 'running'
                       AND lease_expires_at IS NOT NULL
                       AND lease_expires_at < ?)
                ORDER BY priority ASC, created_at ASC, id ASC
                LIMIT 1
                """,
                (now,),
            ).fetchone()
            if row is None:
                conn.commit()
                return None

            job_id = row["id"]
            takeover = row["status"] == "running"
            previous_owner = row["lease_owner"]
            generation = int(row["lease_generation"] or 0) + 1
            token = secrets.token_hex(16)
            expires = now + lease_seconds
            conn.execute(
                """
                UPDATE jobs
                SET status='running', lease_owner=?, lease_token=?,
                    lease_expires_at=?, lease_generation=?, attempts=attempts+1,
                    updated_at=?
                WHERE id=?
                """,
                (worker_id, token, expires, generation, now, job_id),
            )
            message = (
                f"接手到期资格: 原持有者 {previous_owner}"
                if takeover
                else "领取作业"
            )
            self._add_event(
                conn,
                "job_takeover" if takeover else "job_claimed",
                job_id=job_id,
                actor=worker_id,
                message=message,
                ts=now,
            )
            conn.commit()
        finally:
            conn.close()
        return self.get_job(job_id)

    def renew_job(
        self, job_id: str, worker_id: str, token: str, lease_seconds: float = 10.0
    ) -> dict[str, Any]:
        lease_seconds = float(lease_seconds)
        now = now_ts()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                raise NotFoundError(f"作业不存在: {job_id}")
            self._require_active_job_lease(row, worker_id, token, now)
            conn.execute(
                "UPDATE jobs SET lease_expires_at=?, updated_at=? WHERE id=?",
                (now + lease_seconds, now, job_id),
            )
            conn.commit()
        finally:
            conn.close()
        return self.require_job(job_id)

    # ------------------------------------------------------- artifact commit

    def _open_job_deliveries(
        self, conn: sqlite3.Connection, job: sqlite3.Row, now: float
    ) -> dict[str, Any]:
        """在当前事务内把同一产物同时开放给所有选中端，或转为等待名额。"""
        job_id = job["id"]
        targets = json.loads(job["targets_json"])
        reasons: list[str] = []

        for target in targets:
            cfg = conn.execute(
                "SELECT * FROM endpoint_config WHERE target=?", (target,)
            ).fetchone()
            if cfg is None or not bool(cfg["enabled"]):
                reasons.append(f"endpoint_disabled:{target}")
                continue
            count_row = conn.execute(
                """
                SELECT COUNT(*) AS c FROM deliveries
                WHERE target=? AND status IN ('available','claimed')
                """,
                (target,),
            ).fetchone()
            outstanding = int(count_row["c"])
            maximum = int(cfg["max_unacked"])
            if outstanding >= maximum:
                reasons.append(f"quota_full:{target}:{outstanding}/{maximum}")

        if reasons:
            reason = ";".join(reasons)
            conn.execute(
                """
                UPDATE jobs
                SET status='waiting_quota', waiting_reason=?,
                    lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL,
                    updated_at=?
                WHERE id=?
                """,
                (reason, now, job_id),
            )
            self._add_event(
                conn,
                "job_waiting_capacity",
                job_id=job_id,
                message=f"工作进程已释放，等待名额/端点: {reason}",
                ts=now,
            )
            return {"published": False, "reason": reason, "deliveries": []}

        opened: list[dict[str, str]] = []
        for target in targets:
            delivery_id = f"DLV-{uuid.uuid4().hex}"
            conn.execute(
                """
                INSERT INTO deliveries
                    (id, job_id, target, status, lease_generation, created_at)
                VALUES (?, ?, ?, 'available', 0, ?)
                """,
                (delivery_id, job_id, target, now),
            )
            self._add_event(
                conn,
                "delivery_opened",
                job_id=job_id,
                target=target,
                actor="queue",
                message="同一份产物已对接收端开放",
                ts=now,
            )
            opened.append({"delivery_id": delivery_id, "target": target})

        conn.execute(
            """
            UPDATE jobs
            SET status='completed', completed_at=?, waiting_reason=NULL,
                lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL,
                updated_at=?
            WHERE id=?
            """,
            (now, now, job_id),
        )
        self._add_event(
            conn,
            "job_completed",
            job_id=job_id,
            message=f"产物已持久化并开放给 {','.join(targets)}",
            ts=now,
        )
        return {"published": True, "reason": None, "deliveries": opened}

    def submit_artifact(
        self,
        job_id: str,
        worker_id: str,
        token: str,
        *,
        temp_path: str | Path,
        artifact_name: str,
        sha256: str,
        size: int,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        artifact_name = safe_artifact_name(artifact_name)
        if not JOB_ID_RE.fullmatch(job_id):
            raise ValidationError(f"非法作业 ID: {job_id}")
        if not re.fullmatch(r"[0-9a-f]{64}", str(sha256 or "")):
            raise ValidationError("sha256 必须是 64 位十六进制")
        size = int(size)
        if size < 0:
            raise ValidationError("产物大小不能为负")
        temp_path = Path(temp_path)
        if not temp_path.is_file():
            raise ValidationError(f"待提交产物临时文件不存在: {temp_path}")

        now = now_ts()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            job = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if job is None:
                raise NotFoundError(f"作业不存在: {job_id}")
            # 只有持有当前有效领取资格的进程可以提交。
            self._require_active_job_lease(job, worker_id, token, now)

            final_dir = self.artifact_root / job_id
            final_dir.mkdir(parents=True, exist_ok=True)
            final_path = final_dir / artifact_name
            os.replace(temp_path, final_path)
            fsync_file(final_path)
            fsync_directory(final_dir)

            conn.execute(
                """
                UPDATE jobs
                SET artifact_path=?, artifact_name=?, artifact_sha256=?,
                    artifact_size=?, updated_at=?
                WHERE id=?
                """,
                (str(final_path), artifact_name, sha256, size, now, job_id),
            )
            publish_info = self._open_job_deliveries(conn, job, now)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        # 提交后顺带恢复其他因名额等待的作业；资格释放不会产生新名额，但后台
        # pump/确认回调也会调用这里，保持逻辑统一。
        self.publish_waiting_jobs()
        return self.require_job(job_id), publish_info

    def publish_waiting_jobs(self) -> list[str]:
        """尝试把 waiting_quota 作业按 FIFO 重新开放交付。"""
        now = now_ts()
        conn = self._connect()
        published: list[str] = []
        try:
            conn.execute("BEGIN IMMEDIATE")
            jobs = conn.execute(
                """
                SELECT * FROM jobs WHERE status='waiting_quota'
                ORDER BY created_at ASC, id ASC
                """
            ).fetchall()
            for job in jobs:
                info = self._open_job_deliveries(conn, job, now)
                if info["published"]:
                    published.append(job["id"])
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return published

    # ------------------------------------------------------------- deliveries

    @staticmethod
    def delivery_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        data = dict(row)
        return data

    def claim_delivery(
        self, target: str, receiver_id: str, lease_seconds: float = 30.0
    ) -> dict[str, Any] | None:
        if target not in TARGETS:
            raise ValidationError(f"未知接收端: {target}")
        if not receiver_id:
            raise ValidationError("receiver_id 不能为空")
        lease_seconds = float(lease_seconds)
        now = now_ts()

        # 让刚释放名额的等待作业尽快进入可领取状态。
        self.publish_waiting_jobs()

        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT * FROM deliveries
                WHERE target=?
                  AND (
                    status='available'
                    OR (status='claimed' AND lease_expires_at IS NOT NULL
                        AND lease_expires_at < ?)
                  )
                ORDER BY created_at ASC, id ASC
                LIMIT 1
                """,
                (target, now),
            ).fetchone()
            if row is None:
                conn.commit()
                return None

            delivery_id = row["id"]
            takeover = row["status"] == "claimed"
            generation = int(row["lease_generation"] or 0) + 1
            token = secrets.token_hex(16)
            expires = now + lease_seconds
            conn.execute(
                """
                UPDATE deliveries
                SET status='claimed', receiver_id=?, lease_token=?,
                    lease_expires_at=?, lease_generation=?, claimed_at=?
                WHERE id=?
                """,
                (receiver_id, token, expires, generation, now, delivery_id),
            )
            self._add_event(
                conn,
                "delivery_takeover" if takeover else "delivery_claimed",
                job_id=row["job_id"],
                target=target,
                actor=receiver_id,
                message="接收端接手超时交付资格" if takeover else "接收端领取产物",
                ts=now,
            )
            conn.commit()
        finally:
            conn.close()

        return self.get_delivery(delivery_id)

    def renew_delivery(
        self, delivery_id: str, receiver_id: str, token: str, lease_seconds: float = 30.0
    ) -> dict[str, Any]:
        now = now_ts()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (delivery_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"交付不存在: {delivery_id}")
            if (
                row["status"] != "claimed"
                or row["receiver_id"] != receiver_id
                or row["lease_token"] != token
                or row["lease_expires_at"] is None
                or float(row["lease_expires_at"]) <= now
            ):
                raise LeaseInvalidError("接收领取资格无效或已到期")
            conn.execute(
                "UPDATE deliveries SET lease_expires_at=? WHERE id=?",
                (now + float(lease_seconds), delivery_id),
            )
            conn.commit()
        finally:
            conn.close()
        return self.get_delivery(delivery_id)  # type: ignore[return-value]

    def get_delivery(self, delivery_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT d.*, j.id AS job_id, j.artifact_path AS artifact_path,
                       j.artifact_name AS artifact_name,
                       j.artifact_sha256 AS artifact_sha256,
                       j.artifact_size AS artifact_size,
                       j.status AS job_status
                FROM deliveries d
                JOIN jobs j ON j.id = d.job_id
                WHERE d.id=?
                """,
                (delivery_id,),
            ).fetchone()
            return dict(row) if row is not None else None
        finally:
            conn.close()

    def require_delivery(self, delivery_id: str) -> dict[str, Any]:
        delivery = self.get_delivery(delivery_id)
        if delivery is None:
            raise NotFoundError(f"交付不存在: {delivery_id}")
        return delivery

    def get_delivery_artifact(self, delivery_id: str, token: str) -> dict[str, Any]:
        delivery = self.require_delivery(delivery_id)
        if delivery["status"] != "claimed" or delivery.get("lease_token") != token:
            raise LeaseInvalidError("下载令牌与当前有效接收资格不匹配")
        if not delivery.get("artifact_path") or not Path(delivery["artifact_path"]).is_file():
            raise NotFoundError(f"已保存产物不存在: {delivery.get('artifact_path')}")
        return delivery

    def ack_delivery(
        self,
        delivery_id: str,
        receiver_id: str,
        token: str,
        *,
        inbox_path: str,
        sha256: str | None = None,
    ) -> tuple[dict[str, Any], list[str]]:
        now = now_ts()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT d.*, j.artifact_sha256 AS expected_sha256
                FROM deliveries d JOIN jobs j ON j.id = d.job_id
                WHERE d.id=?
                """,
                (delivery_id,),
            ).fetchone()
            if row is None:
                raise NotFoundError(f"交付不存在: {delivery_id}")
            if (
                row["status"] != "claimed"
                or row["receiver_id"] != receiver_id
                or row["lease_token"] != token
                or row["lease_expires_at"] is None
                or float(row["lease_expires_at"]) <= now
            ):
                raise LeaseInvalidError("只有持有当前有效接收资格的进程可以确认产物")
            expected = row["expected_sha256"]
            if sha256 and expected and sha256 != expected:
                raise ValidationError(
                    f"收件箱产物校验和不一致: got={sha256} expected={expected}"
                )
            conn.execute(
                """
                UPDATE deliveries
                SET status='acked', acked_at=?, inbox_path=?,
                    received_sha256=COALESCE(?, received_sha256),
                    lease_token=NULL, lease_expires_at=NULL
                WHERE id=?
                """,
                (now, str(inbox_path), sha256, delivery_id),
            )
            self._add_event(
                conn,
                "delivery_acked",
                job_id=row["job_id"],
                target=row["target"],
                actor=receiver_id,
                message=f"产物已持久化到本地收件箱并确认: {inbox_path}",
                ts=now,
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        # 一端确认后立即释放该端名额，驱动等待作业重新开放。
        published = self.publish_waiting_jobs()
        return self.require_delivery(delivery_id), published

    def list_deliveries(
        self,
        target: str | None = None,
        job_id: str | None = None,
        status: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        clauses: list[str] = []
        params: list[Any] = []
        if target:
            clauses.append("d.target=?")
            params.append(target)
        if job_id:
            clauses.append("d.job_id=?")
            params.append(job_id)
        if status:
            clauses.append("d.status=?")
            params.append(status)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        conn = self._connect()
        try:
            rows = conn.execute(
                f"""
                SELECT d.*, j.artifact_path AS artifact_path,
                       j.artifact_name AS artifact_name,
                       j.artifact_sha256 AS artifact_sha256,
                       j.artifact_size AS artifact_size,
                       j.status AS job_status
                FROM deliveries d JOIN jobs j ON j.id=d.job_id
                {where}
                ORDER BY d.created_at DESC, d.id DESC
                LIMIT ?
                """,
                (*params, limit),
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()

    def count_outstanding(self, target: str) -> int:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT COUNT(*) AS c FROM deliveries
                WHERE target=? AND status IN ('available','claimed')
                """,
                (target,),
            ).fetchone()
            return int(row["c"])
        finally:
            conn.close()
