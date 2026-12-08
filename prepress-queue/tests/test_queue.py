"""队列核心自动化测试：资格、续期/接手、配额、重启恢复和并发提交。"""

from __future__ import annotations

import hashlib
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from prepress_queue.db import LeaseInvalidError, QueueStore  # noqa: E402
from prepress_queue.imposition import render_imposed_pdf  # noqa: E402


class QueueCoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory(prefix="prepress-test-")
        self.root = Path(self.temp_dir.name)
        self.db_path = self.root / "data" / "queue.db"
        self.artifact_root = self.root / "artifacts"
        self.inbox_root = self.root / "inboxes"
        self.store = QueueStore(self.db_path, self.artifact_root)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def manifest(self, job_id: str = "JOB-TEST-1", targets=("preflight", "proof"), **overrides):
        manifest = {
            "job_id": job_id,
            "name": f"test-{job_id}",
            "targets": list(targets),
            "conversion_seconds": 0.0,
            "imposition": {"sheets": 1, "columns": 1, "rows": 1, "bleed_mm": 3},
        }
        manifest.update(overrides)
        return manifest

    def commit_artifact(self, job: dict, data: bytes = b"%PDF-1.4 simulated", worker: str | None = None):
        temp_path = self.artifact_root / ".tmp" / f"{job['id']}.{threading.get_ident()}.part"
        temp_path.write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        return self.store.submit_artifact(
            job["id"],
            worker or job["lease_owner"],
            job["lease_token"],
            temp_path=temp_path,
            artifact_name=f"imposed_{job['id']}.pdf",
            sha256=digest,
            size=len(data),
        )

    def persist_and_ack(self, delivery: dict, data: bytes, target: str) -> dict:
        inbox = self.inbox_root / target
        inbox.mkdir(parents=True, exist_ok=True)
        final_path = inbox / f"{delivery['job_id']}__{delivery['artifact_name']}"
        final_path.write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        delivery, _published = self.store.ack_delivery(
            delivery["id"],
            delivery["receiver_id"],
            delivery["lease_token"],
            inbox_path=str(final_path),
            sha256=digest,
        )
        return delivery

    def test_pdf_renderer_is_minimal_pdf(self) -> None:
        pdf = render_imposed_pdf(self.manifest(job_id="PDF-UNIT"))
        self.assertTrue(pdf.startswith(b"%PDF-1.4"))
        self.assertIn(b"PREPRESS IMPOSITION", pdf)
        self.assertIn(b"startxref", pdf)
        self.assertTrue(pdf.rstrip().endswith(b"%%EOF"))

    def test_normal_both_targets_share_one_artifact_and_restart_recovers(self) -> None:
        self.store.create_job(self.manifest(job_id="NORMAL-BOTH"))
        job = self.store.claim_job("worker-normal", lease_seconds=10)
        self.assertIsNotNone(job)

        pdf = render_imposed_pdf(self.manifest(job_id="NORMAL-BOTH"))
        job, publish = self.commit_artifact(job, data=pdf)
        self.assertTrue(publish["published"], msg=publish)
        self.assertEqual(job["status"], "completed")
        self.assertEqual(len(publish["deliveries"]), 2)

        deliveries = self.store.list_deliveries(job_id="NORMAL-BOTH")
        self.assertEqual({d["target"] for d in deliveries}, {"preflight", "proof"})
        self.assertEqual(
            {d["artifact_sha256"] for d in deliveries}, {hashlib.sha256(pdf).hexdigest()}
        )
        artifact_path = Path(job["artifact_path"])
        self.assertTrue(artifact_path.is_file())
        self.assertEqual(artifact_path.read_bytes(), pdf)

        preflight = self.store.claim_delivery("preflight", "receiver-pf", 30)
        self.assertIsNotNone(preflight)
        artifact = self.store.get_delivery_artifact(preflight["id"], preflight["lease_token"])
        self.assertEqual(Path(artifact["artifact_path"]).read_bytes(), pdf)
        acked_pf = self.persist_and_ack(preflight, pdf, "preflight")
        self.assertEqual(acked_pf["status"], "acked")

        # 一端确认不影响另一端领取。
        proof = self.store.claim_delivery("proof", "receiver-proof", 30)
        self.assertIsNotNone(proof)
        acked_proof = self.persist_and_ack(proof, pdf, "proof")
        self.assertEqual(acked_proof["status"], "acked")

        pf_files = list((self.inbox_root / "preflight").glob("NORMAL-BOTH__*"))
        proof_files = list((self.inbox_root / "proof").glob("NORMAL-BOTH__*"))
        self.assertEqual(len(pf_files), 1)
        self.assertEqual(len(proof_files), 1)

        # 模拟队列服务重启：用同一数据库和产物目录新建 Store。
        reopened = QueueStore(self.db_path, self.artifact_root)
        recovered_job = reopened.get_job("NORMAL-BOTH")
        self.assertIsNotNone(recovered_job)
        self.assertEqual(recovered_job["status"], "completed")
        self.assertTrue(Path(recovered_job["artifact_path"]).is_file())
        recovered = reopened.list_deliveries(job_id="NORMAL-BOTH")
        by_target = {d["target"]: d for d in recovered}
        self.assertEqual(by_target["preflight"]["status"], "acked")
        self.assertEqual(by_target["proof"]["status"], "acked")
        self.assertTrue(Path(by_target["preflight"]["inbox_path"]).is_file())
        self.assertTrue(Path(by_target["proof"]["inbox_path"]).is_file())

    def test_lease_expiry_takeover_and_stale_submit_rejected(self) -> None:
        self.store.create_job(self.manifest(job_id="LEASE-TIMEOUT", targets=["preflight"]))
        first = self.store.claim_job("slow-old-worker", lease_seconds=0.2)
        assert first is not None
        old_token = first["lease_token"]
        old_generation = first["lease_generation"]

        time.sleep(0.35)
        second = self.store.claim_job("takeover-worker", lease_seconds=10)
        self.assertIsNotNone(second)
        self.assertEqual(second["id"], "LEASE-TIMEOUT")
        self.assertEqual(second["lease_owner"], "takeover-worker")
        self.assertGreater(second["lease_generation"], old_generation)
        self.assertNotEqual(second["lease_token"], old_token)
        self.assertEqual(second["attempts"], 2)

        stale_data = b"stale-worker-output"
        with self.assertRaises(LeaseInvalidError):
            self.commit_artifact(first, data=stale_data, worker="slow-old-worker")

        good_data = b"takeover-worker-output"
        completed, publish = self.commit_artifact(second, data=good_data)
        self.assertTrue(publish["published"])
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(
            Path(completed["artifact_path"]).read_bytes(), good_data
        )

        kinds = [e["kind"] for e in self.store.list_events(job_id="LEASE-TIMEOUT", limit=50)]
        self.assertIn("job_takeover", kinds)
        self.assertIn("job_completed", kinds)

    def test_renew_extends_valid_lease(self) -> None:
        self.store.create_job(self.manifest(job_id="RENEW-JOB"))
        job = self.store.claim_job("renew-worker", lease_seconds=10)
        assert job is not None
        old_expiry = float(job["lease_expires_at"])
        time.sleep(0.02)
        renewed = self.store.renew_job("RENEW-JOB", "renew-worker", job["lease_token"], 10)
        self.assertGreater(float(renewed["lease_expires_at"]), old_expiry)

    def test_quota_full_releases_worker_and_other_target_still_advances(self) -> None:
        self.store.set_endpoint("proof", max_unacked=1)

        self.store.create_job(self.manifest(job_id="Q-PROOF-1", targets=["proof"]))
        j1 = self.store.claim_job("w-proof-1", 10)
        assert j1 is not None
        q1_data = b"proof-job-1"
        j1, info1 = self.commit_artifact(j1, data=q1_data)
        self.assertTrue(info1["published"])

        d1 = self.store.claim_delivery("proof", "slow-proof-receiver", 30)
        self.assertIsNotNone(d1)
        self.assertEqual(self.store.count_outstanding("proof"), 1)

        # 第二个 proof 作业并发完成时必须受上限约束：产物保存，作业等待，worker 释放。
        self.store.create_job(self.manifest(job_id="Q-PROOF-2", targets=["proof"]))
        j2 = self.store.claim_job("w-proof-2", 10)
        assert j2 is not None
        j2, info2 = self.commit_artifact(j2, data=b"proof-job-2")
        self.assertFalse(info2["published"])
        self.assertIn("quota_full:proof:1/1", info2["reason"])
        waiting = self.store.get_job("Q-PROOF-2")
        self.assertEqual(waiting["status"], "waiting_quota")
        self.assertIsNone(waiting["lease_owner"])
        self.assertIsNone(waiting["lease_token"])
        self.assertTrue(Path(waiting["artifact_path"]).is_file())
        self.assertEqual(self.store.list_deliveries(job_id="Q-PROOF-2"), [])

        # 只涉及有余量接收端的作业仍可推进。
        self.store.create_job(self.manifest(job_id="Q-PREFLIGHT", targets=["preflight"]))
        j3 = self.store.claim_job("w-preflight", 10)
        assert j3 is not None
        j3, info3 = self.commit_artifact(j3, data=b"preflight-only-ok")
        self.assertTrue(info3["published"])
        pf_delivery = self.store.claim_delivery("preflight", "pf-receiver", 30)
        self.assertIsNotNone(pf_delivery)
        self.persist_and_ack(pf_delivery, b"preflight-only-ok", "preflight")

        # 慢接收端确认第一份后，名额释放，等待作业自动发布。
        self.persist_and_ack(d1, q1_data, "proof")
        q2_after_ack = self.store.get_job("Q-PROOF-2")
        self.assertEqual(q2_after_ack["status"], "completed")

        d2 = self.store.claim_delivery("proof", "fast-proof-receiver", 30)
        self.assertIsNotNone(d2)
        self.persist_and_ack(d2, b"proof-job-2", "proof")
        self.assertEqual(self.store.count_outstanding("proof"), 0)

    def test_disabled_endpoint_blocks_publication_until_enabled(self) -> None:
        self.store.set_endpoint("proof", enabled=False)
        self.store.create_job(self.manifest(job_id="TOGGLE-BOTH", targets=["preflight", "proof"]))
        job = self.store.claim_job("w-toggle", 10)
        assert job is not None
        _job, info = self.commit_artifact(job, data=b"toggle-both")
        self.assertFalse(info["published"])
        self.assertIn("endpoint_disabled:proof", info["reason"])
        self.assertEqual(self.store.list_deliveries(job_id="TOGGLE-BOTH"), [])

        self.store.set_endpoint("proof", enabled=True)
        published = self.store.publish_waiting_jobs()
        self.assertIn("TOGGLE-BOTH", published)
        job_after = self.store.get_job("TOGGLE-BOTH")
        self.assertEqual(job_after["status"], "completed")
        self.assertEqual(len(self.store.list_deliveries(job_id="TOGGLE-BOTH")), 2)

    def test_concurrent_completions_respect_per_endpoint_quota(self) -> None:
        cap = 2
        self.store.set_endpoint("proof", max_unacked=cap)
        job_ids = [f"CONC-{i}" for i in range(6)]
        leases: dict[str, dict] = {}
        for job_id in job_ids:
            self.store.create_job(self.manifest(job_id=job_id, targets=["proof"]))
            job = self.store.claim_job(f"worker-{job_id}", lease_seconds=30)
            assert job is not None
            leases[job_id] = job

        barrier = threading.Barrier(len(job_ids))
        outcomes: list[tuple[str, object]] = []

        def commit_one(job_id: str) -> tuple[str, object]:
            barrier.wait()
            data = f"concurrent-artifact-{job_id}".encode()
            try:
                _job, info = self.commit_artifact(leases[job_id], data=data)
                return job_id, info
            except Exception as exc:  # noqa: BLE001
                return job_id, exc

        with ThreadPoolExecutor(max_workers=len(job_ids)) as pool:
            outcomes = list(pool.map(commit_one, job_ids))

        errors = [(jid, result) for jid, result in outcomes if isinstance(result, Exception)]
        self.assertEqual(errors, [])
        published = [jid for jid, info in outcomes if isinstance(info, dict) and info["published"]]
        waiting = [jid for jid, info in outcomes if isinstance(info, dict) and not info["published"]]
        self.assertEqual(len(published), cap)
        self.assertEqual(len(waiting), len(job_ids) - cap)
        self.assertLessEqual(self.store.count_outstanding("proof"), cap)

        # 模拟多个接收进程陆续领取、落盘、确认；每次确认后队列补发等待作业。
        acked = 0
        for _ in range(30):
            delivery = self.store.claim_delivery("proof", f"drainer-{acked}", lease_seconds=30)
            if delivery is None:
                break
            artifact = self.store.get_delivery_artifact(delivery["id"], delivery["lease_token"])
            data = Path(artifact["artifact_path"]).read_bytes()
            self.persist_and_ack(delivery, data, "proof")
            acked += 1
            self.assertLessEqual(self.store.count_outstanding("proof"), cap)

        self.assertEqual(acked, len(job_ids))
        acked_deliveries = self.store.list_deliveries(target="proof", status="acked", limit=100)
        self.assertEqual(len(acked_deliveries), len(job_ids))
        for job_id in job_ids:
            self.assertEqual(self.store.get_job(job_id)["status"], "completed")
            files = list((self.inbox_root / "proof").glob(f"{job_id}__*"))
            self.assertEqual(len(files), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
