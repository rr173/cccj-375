"""按批次预算派工：真实线程打 HTTP 的端到端与并发用例。

运行：python -m unittest tests.test_batch_http -v

验证：
- 建批次/派工/终报/查询全链路状态码与 JSON 口径；
- 并发派工在预算上限处精确截止，不多放预算、不产生重复凭证；
- 非零用量终报先 202 处理中，后台结算器结清后可查实际金额与回执；
- 短租约到期换人重试、过期终报不结束任务；
- 请求号/终报幂等、冲突、鉴权与参数错误码；
- 模拟进程重启后 processing 终报被续结且只收一次费。
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from billing import batch_service
from billing.httpapp import make_server
from billing.store import connect

LOW = 10
HIGH = 30
QUOTA = 5
MONTH = "2026-12"


class BatchHttpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.TemporaryDirectory()
        cls.db = os.path.join(cls.tmp.name, "http-batch.db")
        cls.server = make_server(cls.db, "127.0.0.1", 0)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(
            target=cls.server.serve_forever, daemon=True
        )
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)
        cls.tmp.cleanup()

    def call(self, method: str, path: str, body=None):
        url = f"http://127.0.0.1:{self.port}{path}"
        data = None
        headers = {}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def setUp(self) -> None:
        self.cid = f"HC-{self._testMethodName}"
        self.bid = f"HB-{self._testMethodName}"
        status, _ = self.call("POST", "/contracts", {
            "contract_id": self.cid,
            "low_price": LOW,
            "high_price": HIGH,
            "low_quota": QUOTA,
        })
        self.assertEqual(status, 201)
        # 上限 300：每个 1 分钟派工预留 30，最多恰好 10 个未结清
        status, _ = self.call("POST", "/batches", {
            "batch_id": self.bid,
            "contract_id": self.cid,
            "usage_month": MONTH,
            "budget_cap": 300,
        })
        self.assertEqual(status, 201)

    def _wait_status(self, path: str, key_chain, expected, timeout=5):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            status, body = self.call("GET", path)
            self.assertEqual(status, 200)
            cur = body
            for key in key_chain:
                cur = cur[key]
            last = cur
            if cur == expected:
                return body
            time.sleep(0.02)
        self.fail(f"等待 {key_chain}={expected} 超时，最后值={last}")

    # -- 全链路：派工 -> 202 处理中 -> 结清可查金额与回执 -----------------

    def test_01_full_lifecycle_and_settlement_query(self) -> None:
        status, d = self.call("POST", "/dispatches", {
            "batch_id": self.bid, "task_id": "t1", "request_no": "q1",
            "executor_id": "ex1", "minute_limit": 4, "lease_seconds": 3600,
        })
        self.assertEqual(status, 201)
        self.assertEqual(d["reserved_amount"], 120)
        self.assertTrue(d["credential_valid"])
        dp_id = d["dispatch_id"]

        # 非零用量终报：先处理中
        status, report = self.call(
            "POST", f"/dispatches/{dp_id}/terminal-report",
            {"executor_id": "ex1", "minutes": 4, "result": "success"},
        )
        self.assertEqual(status, 202)
        self.assertEqual(report["status"], "processing")

        # 后台结算器自动结清
        self._wait_status(
            f"/dispatches/{dp_id}",
            ["terminal_report", "status"],
            "settled",
        )
        status, d2 = self.call("GET", f"/dispatches/{dp_id}")
        self.assertEqual(status, 200)
        # 5 个低价档可用：4 分钟全部低价 = 40
        self.assertEqual(d2["terminal_report"]["settled_amount"], 40)
        receipt_id = d2["terminal_report"]["receipt_id"]
        self.assertTrue(receipt_id)

        # 回执可经旧接口查到，金额一致
        status, receipts = self.call(
            "GET", f"/receipts?contract_id={self.cid}&usage_month={MONTH}"
        )
        self.assertEqual(status, 200)
        receipt = next(r for r in receipts["receipts"]
                       if r["receipt_id"] == receipt_id)
        self.assertEqual(receipt["total_amount"], 40)

        # 批次预算：预留 120 被实际 40 替代
        status, batch = self.call("GET", f"/batches/{self.bid}")
        self.assertEqual(status, 200)
        self.assertEqual(batch["confirmed_amount"], 40)
        self.assertEqual(batch["reserved_outstanding"], 0)
        self.assertEqual(batch["available_budget"], 260)

        # 任务已结束，任务与批次查询口径一致
        status, task = self.call(
            "GET", f"/tasks?batch_id={self.bid}&task_id=t1"
        )
        self.assertEqual(status, 200)
        self.assertEqual(task["status"], "succeeded")
        self.assertEqual(task["attempts"][0]["terminal_report"]["receipt_id"],
                         receipt_id)
        self.assertEqual(batch["tasks"][0]["task_id"], "t1")
        self.assertEqual(batch["tasks"][0]["status"], "succeeded")

    # -- 零用量终报：200 当场结清、无回执、不收费 --------------------------

    def test_02_zero_usage_settles_immediately_without_receipt(self) -> None:
        status, d = self.call("POST", "/dispatches", {
            "batch_id": self.bid, "task_id": "tz", "request_no": "qz",
            "executor_id": "ex", "minute_limit": 2, "lease_seconds": 3600,
        })
        self.assertEqual(status, 201)
        status, report = self.call(
            "POST", f"/dispatches/{d['dispatch_id']}/terminal-report",
            {"executor_id": "ex", "minutes": 0, "result": "failure"},
        )
        self.assertEqual(status, 200)
        self.assertEqual(report["status"], "settled")
        self.assertEqual(report["settled_amount"], 0)
        self.assertIsNone(report["receipt_id"])
        status, receipts = self.call(
            "GET", f"/receipts?contract_id={self.cid}&usage_month={MONTH}"
        )
        self.assertEqual(receipts["receipts"], [])
        status, batch = self.call("GET", f"/batches/{self.bid}")
        self.assertEqual(batch["confirmed_amount"], 0)
        self.assertEqual(batch["reserved_outstanding"], 0)

    # -- 并发派工：预算上限精确截止，不多放、不重复 -----------------------

    def test_03_concurrent_dispatch_budget_cutoff(self) -> None:
        def apply(i: int):
            return self.call("POST", "/dispatches", {
                "batch_id": self.bid,
                "task_id": f"task-{i}",       # 每任务一个凭证
                "request_no": f"req-{i}",
                "executor_id": f"ex-{i}",
                "minute_limit": 1,             # 预留 30
                "lease_seconds": 3600,
            })

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(apply, range(20)))

        accepted = [b for s, b in results if s == 201]
        rejected = [s for s, _ in results if s == 409]
        # 300 / 30 = 恰好 10 个获准，其余预算不足
        self.assertEqual(len(accepted), 10)
        self.assertEqual(len(rejected), 10)
        ids = [b["dispatch_id"] for b in accepted]
        self.assertEqual(len(ids), len(set(ids)))

        status, batch = self.call("GET", f"/batches/{self.bid}")
        self.assertEqual(status, 200)
        self.assertEqual(batch["reserved_outstanding"], 300)
        self.assertEqual(batch["available_budget"], 0)
        self.assertEqual(batch["task_count"], 10)

        # 再申请任何派工都被预算挡住
        status, _ = self.call("POST", "/dispatches", {
            "batch_id": self.bid, "task_id": "extra", "request_no": "req-x",
            "executor_id": "ex", "minute_limit": 1, "lease_seconds": 60,
        })
        self.assertEqual(status, 409)

    # -- 同任务并发派工：只有一个有效凭证 ---------------------------------

    def test_04_concurrent_same_task_single_credential(self) -> None:
        def apply(i: int):
            return self.call("POST", "/dispatches", {
                "batch_id": self.bid, "task_id": "hot",
                "request_no": f"same-{i}",
                "executor_id": f"ex-{i}",
                "minute_limit": 1,
                "lease_seconds": 3600,
            })

        with ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(apply, range(12)))

        accepted = [s for s, _ in results if s == 201]
        conflict = [s for s, _ in results if s == 409]
        self.assertEqual(len(accepted), 1)
        self.assertEqual(len(conflict), 11)

        status, task = self.call(
            "GET", f"/tasks?batch_id={self.bid}&task_id=hot"
        )
        self.assertEqual(task["attempt_count"], 1)
        self.assertTrue(task["attempts"][0]["credential_valid"])

    # -- 到期换人重试与过期终报语义 ---------------------------------------

    def test_05_lease_expiry_retry_and_late_report(self) -> None:
        status, d1 = self.call("POST", "/dispatches", {
            "batch_id": self.bid, "task_id": "flaky", "request_no": "r1",
            "executor_id": "old-ex", "minute_limit": 2, "lease_seconds": 1,
        })
        self.assertEqual(status, 201)
        time.sleep(1.1)
        status, got = self.call("GET", f"/dispatches/{d1['dispatch_id']}")
        self.assertFalse(got["credential_valid"])

        # 换人重试成功（旧预留 60 + 新预留 30 = 90）
        status, d2 = self.call("POST", "/dispatches", {
            "batch_id": self.bid, "task_id": "flaky", "request_no": "r2",
            "executor_id": "new-ex", "minute_limit": 1, "lease_seconds": 3600,
        })
        self.assertEqual(status, 201)
        status, batch = self.call("GET", f"/batches/{self.bid}")
        self.assertEqual(batch["reserved_outstanding"], 90)

        # 旧执行器迟到终报：过期，只结算不结束任务
        status, late = self.call(
            "POST", f"/dispatches/{d1['dispatch_id']}/terminal-report",
            {"executor_id": "old-ex", "minutes": 2, "result": "success"},
        )
        self.assertEqual(status, 202)
        self.assertFalse(late["accepted_when_valid"])
        self._wait_status(
            f"/dispatches/{d1['dispatch_id']}",
            ["terminal_report", "status"], "settled",
        )
        status, task = self.call(
            "GET", f"/tasks?batch_id={self.bid}&task_id=flaky"
        )
        self.assertEqual(task["status"], "running")
        self.assertEqual(len(task["attempts"]), 2)

        # 接手者成功结束任务
        status, ok = self.call(
            "POST", f"/dispatches/{d2['dispatch_id']}/terminal-report",
            {"executor_id": "new-ex", "minutes": 1, "result": "success"},
        )
        self.assertEqual(status, 202)
        self.assertTrue(ok["accepted_when_valid"])
        self._wait_status(
            f"/tasks?batch_id={self.bid}&task_id=flaky",
            ["status"], "succeeded",
        )
        # 结束后再派工被拒
        status, _ = self.call("POST", "/dispatches", {
            "batch_id": self.bid, "task_id": "flaky", "request_no": "r3",
            "executor_id": "x", "minute_limit": 1, "lease_seconds": 60,
        })
        self.assertEqual(status, 409)

    # -- 幂等、冲突、鉴权与错误码 -----------------------------------------

    def test_06_idempotency_conflict_forbidden_and_errors(self) -> None:
        payload = {
            "batch_id": self.bid, "task_id": "t", "request_no": "dup",
            "executor_id": "ex", "minute_limit": 2, "lease_seconds": 600,
        }
        status, first = self.call("POST", "/dispatches", payload)
        self.assertEqual(status, 201)
        # 原样重发：200 取回原凭证
        status, again = self.call("POST", "/dispatches", payload)
        self.assertEqual(status, 200)
        self.assertEqual(again["dispatch_id"], first["dispatch_id"])
        # 改参数重用请求号：409
        changed = dict(payload, minute_limit=3)
        status, body = self.call("POST", "/dispatches", changed)
        self.assertEqual(status, 409)
        self.assertIn("请求号", body["error"])

        # 非正整数分钟/租期：400
        status, _ = self.call("POST", "/dispatches", dict(
            payload, request_no="bad1", minute_limit=0))
        self.assertEqual(status, 400)
        status, _ = self.call("POST", "/dispatches", dict(
            payload, request_no="bad2", lease_seconds=-5))
        self.assertEqual(status, 400)
        # 小数/布尔不得被静默截断或接受：400
        status, _ = self.call("POST", "/dispatches", dict(
            payload, request_no="bad-f", lease_seconds=1.5))
        self.assertEqual(status, 400)
        status, _ = self.call("POST", "/dispatches", dict(
            payload, request_no="bad-b", minute_limit=True))
        self.assertEqual(status, 400)
        status, _ = self.call("POST", "/batches", {
            "batch_id": "bad-cap", "contract_id": self.cid,
            "usage_month": MONTH, "budget_cap": 1.5,
        })
        self.assertEqual(status, 400)
        # 未知批次：404
        status, _ = self.call("POST", "/dispatches", dict(
            payload, batch_id="nope", request_no="bad3"))
        self.assertEqual(status, 404)

        dp_id = first["dispatch_id"]
        # 他人提交终报：403
        status, body = self.call(
            "POST", f"/dispatches/{dp_id}/terminal-report",
            {"executor_id": "thief", "minutes": 1, "result": "success"},
        )
        self.assertEqual(status, 403)
        # 超量：400
        status, _ = self.call(
            "POST", f"/dispatches/{dp_id}/terminal-report",
            {"executor_id": "ex", "minutes": 9, "result": "success"},
        )
        self.assertEqual(status, 400)
        # 正确受理
        status, r1 = self.call(
            "POST", f"/dispatches/{dp_id}/terminal-report",
            {"executor_id": "ex", "minutes": 1, "result": "failure"},
        )
        self.assertEqual(status, 202)
        # 原样重发：同进度
        status, r2 = self.call(
            "POST", f"/dispatches/{dp_id}/terminal-report",
            {"executor_id": "ex", "minutes": 1, "result": "failure"},
        )
        self.assertEqual(status, 202)
        self.assertEqual(r2["status"], r1["status"])
        # 内容冲突：409
        status, _ = self.call(
            "POST", f"/dispatches/{dp_id}/terminal-report",
            {"executor_id": "ex", "minutes": 0, "result": "failure"},
        )
        self.assertEqual(status, 409)
        # 未知凭证：404
        status, _ = self.call(
            "POST", "/dispatches/dp-nope/terminal-report",
            {"executor_id": "ex", "minutes": 1, "result": "success"},
        )
        self.assertEqual(status, 404)

    # -- 模拟进程重启：processing 终报续结且只收费一次 ---------------------

    def test_07_restart_resumes_processing_without_double_charge(self) -> None:
        # 先停掉服务器与结算线程，构造"进程在结算前退出"的确定现场
        self.server.shutdown()
        self.server.settlement_worker.stop()
        self.thread.join(timeout=5)

        dp_id = "dp-restart-case"
        conn = connect(self.db)
        try:
            now = "2026-12-01T00:00:00+00:00"
            later = "2026-12-01T01:00:00+00:00"
            conn.execute(
                "INSERT INTO task(batch_id, task_id, status, created_at,"
                " updated_at) VALUES (?, ?, 'running', ?, ?)",
                (self.bid, "rt", now, now),
            )
            conn.execute(
                "INSERT INTO dispatch(dispatch_id, request_no, batch_id,"
                " task_id, executor_id, minute_limit, lease_seconds,"
                " expires_at, reserved_amount, status, created_at)"
                " VALUES (?, ?, ?, ?, ?, 3, 3600, ?, 90, 'reported', ?)",
                (dp_id, "r-restart", self.bid, "rt", "ex", later, now),
            )
            # 已受理但尚未入账的终报
            conn.execute(
                "INSERT INTO terminal_report(dispatch_id, executor_id,"
                " minutes, result, status, accepted_when_valid, created_at)"
                " VALUES (?, 'ex', 3, 'success', 'processing', 1, ?)",
                (dp_id, now),
            )
            conn.commit()
            # 新进程首轮兜底续结，且重复执行不重复收费
            self.assertEqual(batch_service.settle_processing_reports(conn), 1)
            self.assertEqual(batch_service.settle_processing_reports(conn), 0)
            row = conn.execute(
                "SELECT status, settled_amount, receipt_id FROM terminal_report"
                " WHERE dispatch_id = ?",
                (dp_id,),
            ).fetchone()
            self.assertEqual(row["status"], "settled")
            # 3 低价分钟 = 30
            self.assertEqual(row["settled_amount"], 30)
            count = conn.execute(
                "SELECT COUNT(*) AS c FROM receipt WHERE receipt_id = ?",
                (row["receipt_id"],),
            ).fetchone()["c"]
            self.assertEqual(count, 1)
        finally:
            conn.close()

        # 重新启动服务，HTTP 查询可见结清结果与任务终态
        self.server = make_server(self.db, "127.0.0.1", 0)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(
            target=self.server.serve_forever, daemon=True
        )
        self.thread.start()
        status, body = self.call("GET", f"/dispatches/{dp_id}")
        self.assertEqual(status, 200)
        self.assertEqual(body["terminal_report"]["status"], "settled")
        self.assertEqual(body["terminal_report"]["settled_amount"], 30)
        status, task = self.call(
            "GET", f"/tasks?batch_id={self.bid}&task_id=rt"
        )
        self.assertEqual(status, 200)
        self.assertEqual(task["attempt_count"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
