#!/usr/bin/env python3
"""真实多进程端到端测试。

一条命令由 run_all.py / run_all.sh 调用；本脚本会自行启动队列服务、多个工作
进程和预检/打样接收程序，覆盖：

1. 正常双端交付与同一产物哈希一致；
2. 工作领取资格到期后被其他进程接手，旧持有者迟到提交被拒；
3. 慢接收端占满单端配额时，等待作业释放 worker，其他有余量端继续推进；
4. 预检/打样分别启停、配额恢复后补发；
5. 队列服务进程重启后恢复作业、确认进度和已保存产物。

所有状态和收件箱都放在 .runtime/e2e/<时间戳>/ 下，便于失败后排查。
"""

from __future__ import annotations

import hashlib
import os
import shutil
import socket
import subprocess
import sys
import time
import traceback
import urllib.parse
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from prepress_queue.client import ApiError, QueueClient  # noqa: E402

RUN_ROOT = ROOT / ".runtime" / "e2e"
RUN_DIR = RUN_ROOT / f"{time.strftime('%Y%m%d-%H%M%S')}-pid{os.getpid()}"
LOG_DIR = RUN_DIR / "logs"


class E2EError(RuntimeError):
    pass


class Checker:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[str] = []

    def check(self, condition: bool, label: str, detail: str = "") -> bool:
        if condition:
            self.passed += 1
            print(f"  [PASS] {label}")
        else:
            self.failed += 1
            self.failures.append(label)
            print(f"  [FAIL] {label}" + (f" -- {detail}" if detail else ""))
        return condition


class Proc:
    def __init__(self, name: str, cmd: list[str], log_path: Path):
        self.name = name
        self.log_path = log_path
        self.log_file = log_path.open("wb")
        self.process = subprocess.Popen(
            cmd,
            cwd=str(ROOT),
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            env=os.environ.copy(),
        )
        print(f"  [PROC] 启动 {name} pid={self.process.pid} log={log_path.relative_to(ROOT)}")

    def poll(self) -> int | None:
        return self.process.poll()

    def wait_exit(self, timeout: float = 10.0) -> int:
        try:
            return self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            self.stop(timeout=3)
            raise E2EError(f"进程 {self.name} 在 {timeout:g}s 内未退出，已终止") from exc

    def stop(self, timeout: float = 5.0) -> int | None:
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=3)
        try:
            self.log_file.close()
        except OSError:
            pass
        return self.process.returncode

    def log_text(self) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = int(sock.getsockname()[1])
    sock.close()
    return port


def wait_until(
    predicate: Callable[[], Any],
    timeout: float = 10.0,
    interval: float = 0.1,
    description: str = "条件成立",
) -> Any:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as exc:  # noqa: BLE001
            last_error = exc
        time.sleep(interval)
    raise E2EError(f"等待超时：{description}" + (f"；最后错误={last_error}" if last_error else ""))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(64 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def get_deliveries(client: QueueClient, **params: Any) -> list[dict[str, Any]]:
    clean = {key: value for key, value in params.items() if value is not None}
    path = "/api/deliveries"
    if clean:
        path += "?" + urllib.parse.urlencode(clean)
    return client.request_json("GET", path)["deliveries"]


def manifest(job_id: str, targets: list[str], **overrides: Any) -> dict[str, Any]:
    data = {
        "job_id": job_id,
        "name": f"E2E {job_id}",
        "targets": targets,
        "conversion_seconds": 0.05,
        "imposition": {"sheets": 1, "columns": 2, "rows": 2, "bleed_mm": 3.0},
        "submitter": "run_e2e",
    }
    data.update(overrides)
    return data


class E2ERunner:
    def __init__(self) -> None:
        RUN_DIR.mkdir(parents=True, exist_ok=True)
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        self.db_path = RUN_DIR / "queue.db"
        self.artifact_root = RUN_DIR / "artifacts"
        self.inbox_root = RUN_DIR / "inboxes"
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.client = QueueClient(self.base, timeout=10)
        self.checker = Checker()
        self.procs: list[Proc] = []
        self.server: Proc | None = None
        self.scenario_results: list[tuple[str, bool, float, str]] = []
        self.started_at = time.monotonic()

    def start_proc(self, name: str, script: str, *args: str) -> Proc:
        log_path = LOG_DIR / f"{name}.log"
        cmd = [sys.executable, "-I", "-u", str(ROOT / script), *args]
        proc = Proc(name, cmd, log_path)
        self.procs.append(proc)
        return proc

    def start_server(self, name: str, log_name: str) -> Proc:
        return self.start_proc(
            name,
            "queue_server.py",
            "--db",
            str(self.db_path),
            "--artifact-root",
            str(self.artifact_root),
            "--inbox-root",
            str(self.inbox_root),
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--pump-interval",
            "0.1",
        )

    def stop_proc(self, proc: Proc | None, timeout: float = 5.0) -> None:
        if proc is None:
            return
        rc = proc.stop(timeout=timeout)
        print(f"  [PROC] 停止 {proc.name} rc={rc}")

    def wait_job_status(
        self, job_id: str, statuses: set[str], timeout: float = 12.0, description: str = ""
    ) -> dict[str, Any]:
        def predicate() -> dict[str, Any] | None:
            job = self.client.get_job(job_id)
            return job if job and job.get("status") in statuses else None

        return wait_until(
            predicate,
            timeout=timeout,
            description=description or f"作业 {job_id} 进入 {sorted(statuses)}",
        )

    def wait_acked_deliveries(self, job_id: str, timeout: float = 12.0) -> list[dict[str, Any]]:
        def predicate() -> list[dict[str, Any]] | None:
            deliveries = get_deliveries(self.client, job_id=job_id)
            if deliveries and all(d["status"] == "acked" for d in deliveries):
                return deliveries
            return None

        return wait_until(predicate, timeout=timeout, description=f"作业 {job_id} 所有交付已确认")

    def cleanup_scenario_procs(self, start_index: int) -> None:
        for proc in self.procs[start_index:]:
            if proc.process.poll() is None:
                proc.stop(timeout=3)
            else:
                try:
                    proc.log_file.close()
                except OSError:
                    pass

    def cleanup(self) -> None:
        for proc in reversed(self.procs):
            if proc.process.poll() is None:
                proc.stop(timeout=3)
            else:
                try:
                    proc.log_file.close()
                except OSError:
                    pass

    def dump_logs(self) -> None:
        print("\n" + "=" * 72)
        print("失败排查：各进程日志末尾")
        print("=" * 72)
        for log in sorted(LOG_DIR.glob("*.log")):
            lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
            print(f"\n----- {log.name} (last {min(25, len(lines))} lines) -----")
            print("\n".join(lines[-25:]))

    def run_scenario(self, name: str, fn: Callable[[], None]) -> bool:
        print("\n" + "─" * 72)
        print(f"场景：{name}")
        print("─" * 72)
        started = time.monotonic()
        start_index = len(self.procs)
        ok = True
        detail = ""
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            ok = False
            detail = f"{type(exc).__name__}: {exc}"
            traceback.print_exc()
        finally:
            # 每个场景结束后清理本场景启动的进程，避免失败时后台进程干扰后续场景。
            self.cleanup_scenario_procs(start_index)
        elapsed = time.monotonic() - started
        self.scenario_results.append((name, ok, elapsed, detail))
        if ok:
            print(f"[SCENARIO PASS] {name} ({elapsed:.1f}s)")
        else:
            print(f"[SCENARIO FAIL] {name} ({elapsed:.1f}s) {detail}")
        return ok

    # ----------------------------------------------------------- scenarios

    def scenario_normal_delivery(self) -> None:
        c = self.checker
        self.client.set_endpoint("preflight", enabled=True, max_unacked=3, lease_seconds=20)
        self.client.set_endpoint("proof", enabled=True, max_unacked=1, lease_seconds=20)

        pf = self.start_proc(
            "receiver-preflight-main",
            "receiver.py",
            "--server", self.base,
            "--target", "preflight",
            "--id", "e2e-pf-main",
            "--inbox-root", str(self.inbox_root),
            "--lease-seconds", "20",
            "--poll-interval", "0.1",
        )
        proof = self.start_proc(
            "receiver-proof-main",
            "receiver.py",
            "--server", self.base,
            "--target", "proof",
            "--id", "e2e-proof-main",
            "--inbox-root", str(self.inbox_root),
            "--lease-seconds", "20",
            "--poll-interval", "0.1",
        )
        wa = self.start_proc(
            "worker-normal-a", "worker.py",
            "--server", self.base, "--id", "e2e-worker-a",
            "--lease-seconds", "5", "--poll-interval", "0.1",
        )
        wb = self.start_proc(
            "worker-normal-b", "worker.py",
            "--server", self.base, "--id", "e2e-worker-b",
            "--lease-seconds", "5", "--poll-interval", "0.1",
        )

        job_id = "E2E-NORMAL-BOTH"
        self.client.create_job(manifest(job_id, ["preflight", "proof"]))
        job = self.wait_job_status(
            job_id, {"completed"}, timeout=12, description="正常双端作业完成"
        )
        c.check(job["artifact_sha256"] is not None, "作业产物已持久化并记录 SHA-256")

        deliveries = self.wait_acked_deliveries(job_id, timeout=12)
        by_target = {d["target"]: d for d in deliveries}
        c.check(set(by_target) == {"preflight", "proof"}, "同一份产物同时开放给预检和打样")

        expected_sha = job["artifact_sha256"]
        pf_file = self.inbox_root / "preflight" / f"{job_id}__imposed_{job_id}.pdf"
        proof_file = self.inbox_root / "proof" / f"{job_id}__imposed_{job_id}.pdf"
        c.check(pf_file.is_file(), "预检收件箱存在唯一产物", str(pf_file))
        c.check(proof_file.is_file(), "打样收件箱存在唯一产物", str(proof_file))
        c.check(sha256_file(pf_file) == expected_sha, "预检收件箱哈希与队列产物一致")
        c.check(sha256_file(proof_file) == expected_sha, "打样收件箱哈希与队列产物一致")
        c.check(pf_file.read_bytes().startswith(b"%PDF-1.4"), "产物是模拟拼版 PDF")
        c.check(len(list((self.inbox_root / "preflight").glob(f"{job_id}__*"))) == 1,
               "重启/重复领取不会在预检端产生第二份")
        c.check(len(list((self.inbox_root / "proof").glob(f"{job_id}__*"))) == 1,
               "重启/重复领取不会在打样端产生第二份")

        # 显式停止本场景组件；run_scenario 的资源清理也会兜底。
        self.stop_proc(wa)
        self.stop_proc(wb)
        self.stop_proc(pf)
        self.stop_proc(proof)

    def scenario_lease_takeover(self) -> None:
        c = self.checker
        job_id = "E2E-LEASE-TIMEOUT"
        pf_recv = self.start_proc(
            "receiver-timeout-preflight", "receiver.py",
            "--server", self.base, "--target", "preflight",
            "--id", "e2e-timeout-pf",
            "--inbox-root", str(self.inbox_root),
            "--lease-seconds", "20", "--poll-interval", "0.05",
        )
        self.client.create_job(manifest(job_id, ["preflight"], conversion_seconds=0.1))

        stall = self.start_proc(
            "worker-stall-timeout", "worker.py",
            "--server", self.base, "--id", "e2e-stall",
            "--lease-seconds", "0.8", "--stall-seconds", "2.5",
            "--once", "--poll-interval", "0.05",
        )
        wait_until(
            lambda: self.client.get_job(job_id).get("lease_owner") == "e2e-stall",
            timeout=8, description="停滞 worker 领取作业",
        )
        stale_lease = self.client.get_job(job_id)
        c.check(stale_lease["lease_generation"] == 1, "首个 worker 获得第 1 代领取资格")

        # 等资格到期并留出调度余量。
        wait_until(
            lambda: time.time() > float(self.client.get_job(job_id)["lease_expires_at"]) + 0.25,
            timeout=6, description="worker 领取资格到期",
        )
        takeover = self.start_proc(
            "worker-takeover", "worker.py",
            "--server", self.base, "--id", "e2e-takeover",
            "--lease-seconds", "5", "--once", "--poll-interval", "0.05",
        )
        completed = self.wait_job_status(
            job_id, {"completed"}, timeout=12, description="接手 worker 完成超时作业"
        )
        c.check(completed["attempts"] >= 2, "到期作业被其他进程接手且尝试次数增加",
                f"attempts={completed['attempts']}")

        deliveries = self.wait_acked_deliveries(job_id, timeout=10)
        c.check(len(deliveries) == 1 and deliveries[0]["target"] == "preflight",
               "接手产物仍只交付给选中的预检端")

        rc = stall.wait_exit(timeout=12)
        stall_log = stall.log_text()
        c.check(rc == 2, "停滞旧 worker 因迟到提交被拒而以非零状态退出", f"rc={rc}")
        c.check("409" in stall_log and "拒绝提交" in stall_log,
                "旧 worker 日志显示队列拒绝其当前无效资格提交")
        events = self.client.events(limit=100, job_id=job_id)
        kinds = [e["kind"] for e in events]
        c.check("job_takeover" in kinds, "队列记录了资格接手事件")
        c.check("submit_rejected" in kinds, "队列记录了旧资格提交被拒绝事件")
        self.stop_proc(takeover)
        self.stop_proc(pf_recv)

    def scenario_slow_receiver_quota(self) -> None:
        c = self.checker
        # proof 上限在正常场景中已设为 1；这里显式确认。
        endpoint = self.client.set_endpoint("proof", max_unacked=1, enabled=True)
        c.check(endpoint["max_unacked"] == 1, "打样端未确认份数上限设为 1")
        c.check(self.client.overview()["endpoints"][1]["outstanding"] == 0,
                "场景开始时打样端没有未确认产物")

        pf_quota_recv = self.start_proc(
            "receiver-quota-preflight", "receiver.py",
            "--server", self.base, "--target", "preflight",
            "--id", "e2e-quota-pf-recv",
            "--inbox-root", str(self.inbox_root),
            "--lease-seconds", "20", "--poll-interval", "0.05",
        )
        slow = self.start_proc(
            "receiver-proof-slow-once", "receiver.py",
            "--server", self.base, "--target", "proof",
            "--id", "e2e-proof-slow",
            "--inbox-root", str(self.inbox_root),
            "--lease-seconds", "20", "--slow-seconds", "2.0",
            "--max-deliveries", "1", "--poll-interval", "0.05",
        )

        job1 = "E2E-QUOTA-PROOF-1"
        self.client.create_job(manifest(job1, ["proof"]))
        w1 = self.start_proc(
            "worker-quota-1", "worker.py",
            "--server", self.base, "--id", "e2e-quota-w1",
            "--lease-seconds", "5", "--once", "--poll-interval", "0.05",
        )
        claimed_first = wait_until(
            lambda: any(
                d["status"] == "claimed" and d.get("receiver_id") == "e2e-proof-slow"
                for d in get_deliveries(self.client, job_id=job1)
            ),
            timeout=12, description="慢接收端领取第一份打样产物",
        )
        c.check(bool(claimed_first), "慢接收端已领取第一份打样产物")
        overview = self.client.overview()
        proof_ep = next(e for e in overview["endpoints"] if e["target"] == "proof")
        c.check(proof_ep["outstanding"] == 1 and proof_ep["claimed"] == 1,
                "claimed 但尚未确认的产物占用配额")

        # 第二份 proof：worker 完成转换后必须因满额释放，不创建交付。
        job2 = "E2E-QUOTA-PROOF-2"
        self.client.create_job(manifest(job2, ["proof"]))
        w2 = self.start_proc(
            "worker-quota-2-wait", "worker.py",
            "--server", self.base, "--id", "e2e-quota-w2",
            "--lease-seconds", "5", "--once", "--poll-interval", "0.05",
        )
        waiting = self.wait_job_status(
            job2, {"waiting_quota"}, timeout=12, description="第二份 proof 作业进入等待名额"
        )
        c.check("quota_full:proof:1/1" in (waiting.get("waiting_reason") or ""),
                "等待原因明确为 proof 配额 1/1", waiting.get("waiting_reason", ""))
        c.check(waiting.get("lease_owner") is None, "等待名额的作业已释放工作进程资格")
        c.check(bool(waiting.get("artifact_path")) and Path(waiting["artifact_path"]).is_file(),
                "等待期间已保存的产物不丢失")
        c.check(get_deliveries(self.client, job_id=job2) == [], "满额时没有提前开放第二份交付")
        rc_w2 = w2.wait_exit(timeout=10)
        c.check(rc_w2 == 0, "worker 收到 waiting_quota 后正常释放并退出", f"rc={rc_w2}")

        # 队列继续接收作业；只选择有余量的预检端时必须正常推进。
        job_pf = "E2E-QUOTA-PREFLIGHT-OK"
        self.client.create_job(manifest(job_pf, ["preflight"]))
        wpf = self.start_proc(
            "worker-preflight-while-proof-full", "worker.py",
            "--server", self.base, "--id", "e2e-quota-pf-w",
            "--lease-seconds", "5", "--once", "--poll-interval", "0.05",
        )
        self.wait_job_status(
            job_pf, {"completed"}, timeout=12, description="proof 满额时预检作业仍完成"
        )
        pf_delivery = self.wait_acked_deliveries(job_pf, timeout=12)
        c.check(len(pf_delivery) == 1 and pf_delivery[0]["target"] == "preflight",
               "只涉及有余量接收端的作业继续推进")
        self.stop_proc(wpf)
        self.stop_proc(w1)

        # 慢接收端落盘并确认第一份；确认回调立即释放名额并补发 job2。
        rc_slow = slow.wait_exit(timeout=12)
        c.check(rc_slow == 0, "慢接收端完成持久化和确认后退出", f"rc={rc_slow}")
        c.check("确认完成" in slow.log_text(), "慢接收端日志包含确认完成")

        job2_completed = self.wait_job_status(
            job2, {"completed"}, timeout=10, description="第一份确认后等待作业补发"
        )
        c.check(job2_completed["status"] == "completed", "名额可用后等待作业直接用已存产物交付")

        fast = self.start_proc(
            "receiver-proof-fast", "receiver.py",
            "--server", self.base, "--target", "proof",
            "--id", "e2e-proof-fast",
            "--inbox-root", str(self.inbox_root),
            "--lease-seconds", "20", "--poll-interval", "0.05",
        )
        d2 = self.wait_acked_deliveries(job2, timeout=12)
        c.check(len(d2) == 1 and d2[0]["target"] == "proof", "补发产物由打样端领取确认")
        self.stop_proc(fast)
        self.stop_proc(pf_quota_recv)

        f1 = self.inbox_root / "proof" / f"{job1}__imposed_{job1}.pdf"
        f2 = self.inbox_root / "proof" / f"{job2}__imposed_{job2}.pdf"
        c.check(f1.is_file() and f2.is_file(), "慢接收与补发各有一份本地收件箱产物")
        c.check(len(list((self.inbox_root / "proof").glob("E2E-QUOTA-PROOF-*__*"))) == 2,
                "打样收件箱中两个作业各只有一份可用产物")
        c.check(sha256_file(f1) == self.client.get_job(job1)["artifact_sha256"],
                "慢接收产物哈希正确")
        c.check(sha256_file(f2) == self.client.get_job(job2)["artifact_sha256"],
                "补发产物哈希与重启前保存产物一致")

    def scenario_endpoint_start_stop(self) -> None:
        c = self.checker
        # 此时没有长期接收程序；先停用 proof，提交双端作业，作业必须等待。
        self.client.set_endpoint("proof", enabled=False)
        job_id = "E2E-ENDPOINT-TOGGLE"
        self.client.create_job(manifest(job_id, ["preflight", "proof"]))
        worker = self.start_proc(
            "worker-endpoint-toggle", "worker.py",
            "--server", self.base, "--id", "e2e-toggle-w",
            "--lease-seconds", "5", "--once", "--poll-interval", "0.05",
        )
        waiting = self.wait_job_status(
            job_id, {"waiting_quota"}, timeout=12, description="proof 停用后双端作业等待"
        )
        c.check("endpoint_disabled:proof" in (waiting.get("waiting_reason") or ""),
                "队列识别打样端处于停用状态")
        c.check(get_deliveries(self.client, job_id=job_id) == [], "停用期间不开放交付")
        worker.wait_exit(timeout=10)

        self.client.set_endpoint("proof", enabled=True)
        completed = self.wait_job_status(
            job_id, {"completed"}, timeout=10, description="重新启用 proof 后作业发布"
        )
        c.check(completed["status"] == "completed", "重新启用后等待作业自动推进")
        opened = get_deliveries(self.client, job_id=job_id)
        c.check({d["target"] for d in opened} == {"preflight", "proof"},
                "重新启用后同一份产物同时开放给两端")

        pf_once = self.start_proc(
            "receiver-toggle-preflight-once", "receiver.py",
            "--server", self.base, "--target", "preflight",
            "--id", "e2e-toggle-pf", "--inbox-root", str(self.inbox_root), "--once",
        )
        proof_once = self.start_proc(
            "receiver-toggle-proof-once", "receiver.py",
            "--server", self.base, "--target", "proof",
            "--id", "e2e-toggle-proof", "--inbox-root", str(self.inbox_root), "--once",
        )
        rc_pf = pf_once.wait_exit(timeout=12)
        rc_proof = proof_once.wait_exit(timeout=12)
        c.check(rc_pf == 0 and rc_proof == 0, "预检和打样接收程序可分别启动并完成")
        self.wait_acked_deliveries(job_id, timeout=10)

    def scenario_queue_restart_recovery(self) -> None:
        c = self.checker
        job_id = "E2E-QUEUE-RESTART"
        self.client.create_job(manifest(job_id, ["preflight", "proof"]))
        worker = self.start_proc(
            "worker-before-queue-restart", "worker.py",
            "--server", self.base, "--id", "e2e-restart-w",
            "--lease-seconds", "5", "--once", "--poll-interval", "0.05",
        )
        self.wait_job_status(
            job_id, {"completed"}, timeout=12, description="重启前作业完成并保存产物"
        )
        worker.wait_exit(timeout=10)

        # 只让预检端确认，制造“一端已确认、另一端未确认”的持久进度。
        pf_once = self.start_proc(
            "receiver-restart-preflight-once", "receiver.py",
            "--server", self.base, "--target", "preflight",
            "--id", "e2e-restart-pf", "--inbox-root", str(self.inbox_root), "--once",
        )
        pf_once.wait_exit(timeout=12)
        before_deliveries = get_deliveries(self.client, job_id=job_id)
        pf_before = next(d for d in before_deliveries if d["target"] == "preflight")
        proof_before = next(d for d in before_deliveries if d["target"] == "proof")
        c.check(pf_before["status"] == "acked", "重启前预检端已持久化并确认")
        c.check(proof_before["status"] == "available", "重启前打样端仍未确认")

        before_job = self.client.get_job(job_id)
        artifact_path = Path(before_job["artifact_path"])
        artifact_sha = before_job["artifact_sha256"]
        c.check(artifact_path.is_file(), "重启前产物文件位于本地产物库")
        pf_inbox_before = Path(pf_before["inbox_path"])
        c.check(pf_inbox_before.is_file(), "重启前预检收件箱文件存在")
        pf_sha_before = sha256_file(pf_inbox_before)

        # 重启队列服务：同一 DB、同一产物/收件箱目录、同一端口。
        c.check(self.server is not None, "队列服务进程句柄存在")
        old_server = self.server
        self.stop_proc(old_server, timeout=8)
        self.server = self.start_server("queue-server-restart", "queue-server-restart.log")
        self.client.wait_healthy(timeout=15)
        print("  [PROC] 队列服务已用同一 SQLite 数据库重启")

        after_job = self.client.get_job(job_id)
        c.check(after_job["status"] == "completed", "重启后已完成作业直接保持 completed")
        c.check(after_job["artifact_path"] == str(artifact_path), "重启后仍指向同一份已保存产物")
        c.check(Path(after_job["artifact_path"]).is_file(), "重启后已保存产物仍可读取")
        c.check(after_job["artifact_sha256"] == artifact_sha, "重启后产物哈希不变")

        after_deliveries = get_deliveries(self.client, job_id=job_id)
        pf_after = next(d for d in after_deliveries if d["target"] == "preflight")
        proof_after = next(d for d in after_deliveries if d["target"] == "proof")
        c.check(pf_after["status"] == "acked" and pf_after["id"] == pf_before["id"],
                "重启后恢复预检确认进度和同一条交付记录")
        c.check(pf_after["inbox_path"] == str(pf_inbox_before), "重启后保留预检端收件箱路径")
        c.check(Path(pf_after["inbox_path"]).is_file() and sha256_file(Path(pf_after["inbox_path"])) == pf_sha_before,
                "重启后预检端同一份产物仍可用且哈希不变")
        c.check(proof_after["status"] == "available" and proof_after["id"] == proof_before["id"],
                "重启后打样端未确认交付仍开放领取")

        # 新的接收进程在重启后的队列上领取打样产物。
        proof_once = self.start_proc(
            "receiver-restart-proof-after", "receiver.py",
            "--server", self.base, "--target", "proof",
            "--id", "e2e-restart-proof", "--inbox-root", str(self.inbox_root), "--once",
        )
        rc = proof_once.wait_exit(timeout=12)
        c.check(rc == 0, "重启后新打样接收进程成功领取并确认")
        final_deliveries = self.wait_acked_deliveries(job_id, timeout=10)
        c.check(len(final_deliveries) == 2, "重启后两端确认进度完整")

        pf_file = self.inbox_root / "preflight" / f"{job_id}__imposed_{job_id}.pdf"
        proof_file = self.inbox_root / "proof" / f"{job_id}__imposed_{job_id}.pdf"
        c.check(pf_file.is_file() and proof_file.is_file(), "重启恢复后两端各有收件箱产物")
        c.check(len(list((self.inbox_root / "preflight").glob(f"{job_id}__*"))) == 1,
                "重启后预检端对该作业仍只有一份可用产物")
        c.check(len(list((self.inbox_root / "proof").glob(f"{job_id}__*"))) == 1,
                "重启后打样端对该作业仍只有一份可用产物")
        c.check(sha256_file(pf_file) == artifact_sha and sha256_file(proof_file) == artifact_sha,
                "重启后两端交付的仍是同一份产物")

    def run(self) -> int:
        print("=" * 76)
        print("本机印前作业队列 —— 真实进程端到端测试")
        print(f"项目根目录: {ROOT}")
        print(f"测试运行目录: {RUN_DIR}")
        print(f"队列地址: {self.base}")
        print("覆盖: 正常交付 / 超时接手 / 慢接收端与配额 / 端点启停 / 队列进程重启")
        print("=" * 76)

        try:
            self.server = self.start_server("queue-server", "queue-server.log")
            self.client.wait_healthy(timeout=15)
            print("[SETUP] 队列服务健康检查通过")

            self.run_scenario("正常双端交付", self.scenario_normal_delivery)
            self.run_scenario("超时领取资格到期接手", self.scenario_lease_takeover)
            self.run_scenario("慢接收端、单端配额与其他端推进", self.scenario_slow_receiver_quota)
            self.run_scenario("预检/打样端点分别启停", self.scenario_endpoint_start_stop)
            self.run_scenario("队列服务重启与确认进度恢复", self.scenario_queue_restart_recovery)
        except Exception as exc:  # noqa: BLE001
            print(f"\n[FATAL] 测试编排失败: {type(exc).__name__}: {exc}")
            traceback.print_exc()
            self.scenario_results.append(("编排/启动", False, 0.0, str(exc)))
        finally:
            elapsed = time.monotonic() - self.started_at
            self.cleanup()

        print("\n" + "=" * 76)
        print("场景汇总")
        print("=" * 76)
        scenario_ok = True
        for name, ok, elapsed_s, detail in self.scenario_results:
            marker = "PASS" if ok else "FAIL"
            print(f"[{marker}] {name:<38s} {elapsed_s:5.1f}s" + (f"  {detail}" if not ok else ""))
            scenario_ok = scenario_ok and ok
        print(f"\n断言通过 {self.checker.passed} 项，失败 {self.checker.failed} 项")
        print(f"总耗时 {elapsed:.1f}s（要求 < 80s）")
        print(f"运行目录与日志: {RUN_DIR}")

        success = scenario_ok and self.checker.failed == 0 and elapsed < 80
        if success:
            print("\nE2E RESULT: ALL COVERAGE SCENARIOS PASSED")
            return 0
        print("\nE2E RESULT: FAILED")
        self.dump_logs()
        return 1


def main() -> int:
    runner = E2ERunner()
    return runner.run()


if __name__ == "__main__":
    raise SystemExit(main())
