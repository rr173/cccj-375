"""对公汇款核销：真实线程打 HTTP 的端到端、并发、重启与旧库开通用例。

运行：python -m unittest tests.test_remittance_http -v

验证：
- 到账/冲回/三类查询/一致快照的状态码与 JSON 口径；
- 流水号原样重发幂等（200 不再动账）、异参重用 409、参数校验 400/404；
- 冲回 LIFO 部分撤回在 HTTP 全链路的金额与查询结果；
- 并发到账不重复、并发同流水号只受理一次、并发冲回在累计上限处精确截止；
- 旧接口（回执/封账/撤销/批次终报结算/模拟退款）产生的应收变动即时进入
  同一份核销查询，模拟退款不被当作汇款冲回；
- 进程重启后核销台账与余额完整；旧库文件经新服务启动自动回填并可核销。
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
from contextlib import contextmanager

from billing import remittance
from billing.httpapp import make_server
from billing.store import connect

SIMPLE = dict(low_price=1, high_price=1, low_quota=0)
MONTH = "2026-12"


def http_call(port: int, method: str, path: str, body=None):
    url = f"http://127.0.0.1:{port}{path}"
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


@contextmanager
def standalone_server(db_path: str):
    """在独立端口上启动/停止一个完整服务（含结算线程），用于重启场景。"""
    server = make_server(db_path, "127.0.0.1", 0)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield port
    finally:
        server.shutdown()
        server.server_close()  # 包装器会同时停止结算线程
        thread.join(timeout=5)


def write_legacy_db(path: str) -> None:
    """构造旧版本数据库（无核销表），含应回填/应排除的各类回执。"""
    import sqlite3

    old = sqlite3.connect(path)
    try:
        old.executescript(
            """
            CREATE TABLE contract (
                contract_id TEXT PRIMARY KEY,
                low_price INTEGER NOT NULL,
                high_price INTEGER NOT NULL,
                low_quota INTEGER NOT NULL
            );
            CREATE TABLE bill (
                contract_id TEXT NOT NULL,
                usage_month TEXT NOT NULL,
                closed_at TEXT NOT NULL,
                low_minutes INTEGER NOT NULL,
                high_minutes INTEGER NOT NULL,
                total_amount INTEGER NOT NULL,
                PRIMARY KEY (contract_id, usage_month)
            );
            CREATE TABLE receipt (
                receipt_id TEXT PRIMARY KEY,
                contract_id TEXT NOT NULL,
                usage_month TEXT NOT NULL,
                minutes INTEGER NOT NULL,
                low_allocated INTEGER NOT NULL DEFAULT 0,
                high_allocated INTEGER NOT NULL DEFAULT 0,
                low_amount INTEGER NOT NULL DEFAULT 0,
                high_amount INTEGER NOT NULL DEFAULT 0,
                total_amount INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'open',
                cancel_kind TEXT NOT NULL DEFAULT 'none',
                cancelled_at TEXT,
                refund_draft_id TEXT,
                created_at TEXT NOT NULL
            );
            INSERT INTO contract VALUES ('LEG', 1, 1, 0);
            INSERT INTO bill VALUES ('LEG','2026-08','2026-08-31T00:00:00+00:00',0,10,10);
            INSERT INTO bill VALUES ('LEG','2026-09','2026-09-30T00:00:00+00:00',0,20,20);
            INSERT INTO receipt VALUES ('leg-a','LEG','2026-08',10,0,10,0,10,10,'open','none',NULL,NULL,'2026-08-01T00:00:00+00:00');
            INSERT INTO receipt VALUES ('leg-b','LEG','2026-09',20,0,20,0,20,20,'open','none',NULL,NULL,'2026-09-01T00:00:00+00:00');
            INSERT INTO receipt VALUES ('leg-c','LEG','2026-09',30,0,30,0,30,30,'cancelled','unbilled','2026-09-15T00:00:00+00:00',NULL,'2026-09-01T00:00:00+00:00');
            INSERT INTO receipt VALUES ('leg-d','LEG','2026-10',5,0,5,0,5,5,'open','none',NULL,NULL,'2026-10-01T00:00:00+00:00');
            """
        )
        old.commit()
    finally:
        old.close()


class RemittanceHttpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.TemporaryDirectory()
        cls.db = os.path.join(cls.tmp.name, "rem-http.db")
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
        return http_call(self.port, method, path, body)

    def setUp(self) -> None:
        self.cid = f"RH-{self._testMethodName}"
        status, _ = self.call("POST", "/contracts", {
            "contract_id": self.cid, **SIMPLE,
        })
        self.assertEqual(status, 201)

    def assert_invariants(self, cid: str) -> None:
        conn = connect(self.db)
        try:
            problems = remittance.check_invariants(conn, cid)
            self.assertEqual(problems, [], f"不变量被破坏: {problems}")
        finally:
            conn.close()

    def wait_dispatch_settled(self, dispatch_id: str, timeout: float = 10.0):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            status, body = self.call("GET", f"/dispatches/{dispatch_id}")
            self.assertEqual(status, 200)
            last = body
            if body["terminal_report"]["status"] == "settled":
                return body
            time.sleep(0.02)
        self.fail(f"终报未结清，最后状态: {last}")

    # -- 1. 到账全链路、三类查询、幂等与参数错误码 ------------------------

    def test_01_arrival_queries_idempotency_and_validation(self) -> None:
        for rid, minutes in (("h-r1", 10), ("h-r2", 20)):
            status, body = self.call("POST", "/usage-receipts", {
                "receipt_id": rid, "contract_id": self.cid,
                "usage_month": "2026-11", "minutes": minutes,
            })
            self.assertEqual(status, 201, body)
        status, _ = self.call("POST", "/months/close", {
            "contract_id": self.cid, "usage_month": "2026-11",
        })
        self.assertEqual(status, 201)

        status, d = self.call("POST", "/remittances", {
            "contract_id": self.cid, "bank_serial": "HS1", "amount": 25,
        })
        self.assertEqual(status, 201, d)
        self.assertFalse(d["idempotent_replay"])
        self.assertEqual(
            sorted((e["receivable_id"], e["amount"]) for e in d["new_entries"]),
            [("h-r1", 10), ("h-r2", 15)],
        )

        status, snap = self.call(
            "GET", f"/reconciliation?contract_id={self.cid}"
        )
        self.assertEqual(status, 200)
        t = snap["totals"]
        self.assertEqual(t["remittance_net"], 25)
        self.assertEqual(t["written_off_active"], 25)
        self.assertEqual(t["available_balance"], 0)
        self.assertEqual((t["receivable_face_active"],
                          t["receivable_covered"],
                          t["receivable_outstanding"]), (30, 25, 5))

        status, rems = self.call(
            "GET", f"/remittances?contract_id={self.cid}"
        )
        self.assertEqual(status, 200)
        m = rems["remittances"][0]
        self.assertEqual(m["bank_serial"], "HS1")
        self.assertEqual(m["net_amount"], 25)
        self.assertEqual(m["available_balance"], 0)
        self.assertEqual(
            [(a["receivable_id"], a["amount"]) for a in m["allocations"]],
            [("h-r1", 10), ("h-r2", 15)],
        )

        status, recvs = self.call(
            "GET", f"/receivables?contract_id={self.cid}"
        )
        self.assertEqual(status, 200)
        rm = {r["receipt_id"]: r for r in recvs["receivables"]}
        self.assertEqual(rm["h-r1"]["outstanding_amount"], 0)
        self.assertEqual(rm["h-r1"]["funding_sources"],
                         [{"remittance_serial": "HS1", "amount": 10}])
        self.assertEqual(rm["h-r2"]["outstanding_amount"], 5)
        self.assertEqual(rm["h-r2"]["funding_sources"],
                         [{"remittance_serial": "HS1", "amount": 15}])

        status, entries = self.call(
            "GET", f"/recon-entries?contract_id={self.cid}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(len(entries["entries"]), 2)
        for e in entries["entries"]:
            self.assertEqual(e["entry_type"], "writeoff")
            self.assertEqual(e["reason"], "remittance_arrival")
            self.assertTrue(e["reason_desc"])
            self.assertEqual(e["remittance_serial"], "HS1")

        # 原样重发：200 取回、不再动账
        status, replay = self.call("POST", "/remittances", {
            "contract_id": self.cid, "bank_serial": "HS1", "amount": 25,
        })
        self.assertEqual(status, 200, replay)
        self.assertTrue(replay["idempotent_replay"])
        status, entries2 = self.call(
            "GET", f"/recon-entries?contract_id={self.cid}"
        )
        self.assertEqual(len(entries2["entries"]), 2)

        # 异参重用流水号：409（改金额；换合约）
        status, body = self.call("POST", "/remittances", {
            "contract_id": self.cid, "bank_serial": "HS1", "amount": 26,
        })
        self.assertEqual(status, 409)
        status, _ = self.call("POST", "/contracts", {
            "contract_id": f"{self.cid}-2", **SIMPLE,
        })
        self.assertEqual(status, 201)
        status, body = self.call("POST", "/remittances", {
            "contract_id": f"{self.cid}-2", "bank_serial": "HS1", "amount": 25,
        })
        self.assertEqual(status, 409)
        self.assertIn("HS1", body["error"])

        # 参数校验
        for bad in (
            {"contract_id": self.cid, "bank_serial": "BAD1", "amount": 0},
            {"contract_id": self.cid, "bank_serial": "BAD2", "amount": -5},
            {"contract_id": self.cid, "bank_serial": "BAD3", "amount": 1.5},
            {"contract_id": self.cid, "bank_serial": "BAD4", "amount": True},
            {"contract_id": self.cid, "bank_serial": "BAD5", "amount": "10"},
        ):
            status, _ = self.call("POST", "/remittances", bad)
            self.assertEqual(status, 400, bad)
        status, _ = self.call("POST", "/remittances", {
            "contract_id": self.cid, "amount": 10,
        })
        self.assertEqual(status, 400)
        status, _ = self.call("POST", "/remittances", {
            "contract_id": "NO-CONTRACT", "bank_serial": "BAD6", "amount": 10,
        })
        self.assertEqual(status, 404)
        status, _ = self.call("GET", "/reconciliation")
        self.assertEqual(status, 400)
        status, _ = self.call("GET", "/remittances?contract_id=NO-CONTRACT")
        self.assertEqual(status, 404)

        # 路径别名可用
        status, _ = self.call("POST", "/remittance-arrivals", {
            "contract_id": self.cid, "bank_serial": "HS2", "amount": 5,
        })
        self.assertEqual(status, 201)
        status, _ = self.call("GET", f"/recon-ledger?contract_id={self.cid}")
        self.assertEqual(status, 200)
        self.assert_invariants(self.cid)

    # -- 2. 冲回全链路：LIFO 部分撤回、幂等、冲突与错误码 -----------------

    def test_02_reversal_lifo_idempotency_and_errors(self) -> None:
        for rid, minutes in (("v-a", 10), ("v-b", 20)):
            status, _ = self.call("POST", "/usage-receipts", {
                "receipt_id": rid, "contract_id": self.cid,
                "usage_month": "2026-11", "minutes": minutes,
            })
            self.assertEqual(status, 201)
        self.call("POST", "/months/close", {
            "contract_id": self.cid, "usage_month": "2026-11",
        })
        status, _ = self.call("POST", "/remittances", {
            "contract_id": self.cid, "bank_serial": "HM", "amount": 30,
        })
        self.assertEqual(status, 201)

        # 冲回 12：未核销余额 0 => 从最新核销 v-b(20) 撤回 12
        status, rv = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HR1", "original_serial": "HM", "amount": 12,
        })
        self.assertEqual(status, 201, rv)
        self.assertFalse(rv["idempotent_replay"])
        self.assertEqual(
            [(e["entry_type"], e["receivable_id"], e["amount"])
             for e in rv["entries"]],
            [("withdraw", "v-b", 12)],
        )
        self.assertEqual(rv["entries"][0]["reason"], "bank_reversal")

        status, snap = self.call(
            "GET", f"/reconciliation?contract_id={self.cid}"
        )
        m = next(r for r in snap["remittances"] if r["bank_serial"] == "HM")
        self.assertEqual(
            (m["gross_amount"], m["reversed_amount"], m["net_amount"],
             m["written_off_amount"], m["available_balance"]),
            (30, 12, 18, 18, 0),
        )
        rm = {r["receipt_id"]: r for r in snap["receivables"]}
        self.assertEqual((rm["v-a"]["covered_amount"],
                          rm["v-a"]["outstanding_amount"]), (10, 0))
        self.assertEqual((rm["v-b"]["covered_amount"],
                          rm["v-b"]["outstanding_amount"]), (8, 12))

        # 原样重发冲回：200，台账不再增长
        status, replay = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HR1", "original_serial": "HM", "amount": 12,
        })
        self.assertEqual(status, 200)
        self.assertTrue(replay["idempotent_replay"])
        status, entries = self.call(
            "GET", f"/recon-entries?contract_id={self.cid}"
        )
        self.assertEqual(len(entries["entries"]), 3)  # 2 核销 + 1 撤回

        # 异参重用 / 超累计上限 / 原流水不存在 / 原流水是冲回 / 参数缺失
        status, _ = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HR1", "original_serial": "HM", "amount": 13,
        })
        self.assertEqual(status, 409)
        status, _ = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HR1", "original_serial": "OTHER", "amount": 12,
        })
        self.assertEqual(status, 409)
        status, body = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HR2", "original_serial": "HM", "amount": 20,
        })
        self.assertEqual(status, 409)  # 12 + 20 > 30
        self.assertIn("超过", body["error"])
        status, _ = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HRX", "original_serial": "NO-SERIAL", "amount": 1,
        })
        self.assertEqual(status, 404)
        status, _ = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HRY", "original_serial": "HR1", "amount": 1,
        })
        self.assertEqual(status, 400)
        status, _ = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HZ", "amount": 1,
        })
        self.assertEqual(status, 400)
        status, _ = self.call("POST", "/remittance-reversals", {
            "bank_serial": "HZ2", "original_serial": "HM", "amount": 0,
        })
        self.assertEqual(status, 400)

        # 别名路径再冲 8：恰好撤完 v-b 剩余 8
        status, rv2 = self.call("POST", "/remittance-reversal", {
            "bank_serial": "HR2OK", "original_serial": "HM", "amount": 8,
        })
        self.assertEqual(status, 201, rv2)
        self.assertEqual(
            [(e["amount"], e["reverses_entry_id"] is not None)
             for e in rv2["withdrawals"]],
            [(8, True)],
        )
        status, snap = self.call(
            "GET", f"/reconciliation?contract_id={self.cid}"
        )
        m = next(r for r in snap["remittances"] if r["bank_serial"] == "HM")
        self.assertEqual((m["reversed_amount"], m["net_amount"],
                          m["written_off_amount"], m["available_balance"]),
                         (20, 10, 10, 0))
        rm = {r["receipt_id"]: r for r in snap["receivables"]}
        self.assertEqual(rm["v-b"]["covered_amount"], 0)
        self.assertEqual(rm["v-b"]["outstanding_amount"], 20)
        self.assertEqual(rm["v-b"]["funding_sources"], [])
        self.assert_invariants(self.cid)

    # -- 3. 并发到账：不重复、合计精确；同流水号并发只受理一次 -------------

    def test_03_concurrent_arrivals_and_same_serial_replay(self) -> None:
        for i in range(10):
            status, _ = self.call("POST", "/usage-receipts", {
                "receipt_id": f"c-{i}", "contract_id": self.cid,
                "usage_month": MONTH, "minutes": 10,
            })
            self.assertEqual(status, 201)
        self.call("POST", "/months/close", {
            "contract_id": self.cid, "usage_month": MONTH,
        })

        def arrive(i: int):
            return self.call("POST", "/remittances", {
                "contract_id": self.cid,
                "bank_serial": f"CA-{i}",
                "amount": 7,
            })

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(arrive, range(30)))
        self.assertTrue(all(s == 201 for s, _ in results))

        status, snap = self.call(
            "GET", f"/reconciliation?contract_id={self.cid}"
        )
        self.assertEqual(status, 200)
        t = snap["totals"]
        self.assertEqual(t["remittance_net"], 210)
        self.assertEqual(t["written_off_active"], 100)  # 账项总额 100 封顶
        self.assertEqual(t["available_balance"], 110)
        self.assertEqual(len(snap["remittances"]), 30)
        serials = [m["bank_serial"] for m in snap["remittances"]]
        self.assertEqual(len(serials), len(set(serials)))
        self.assert_invariants(self.cid)

        # 同一流水号 8 个并发请求：恰好 1 个 201，其余 200 幂等重发
        def dup(_i: int):
            return self.call("POST", "/remittances", {
                "contract_id": self.cid, "bank_serial": "DUP", "amount": 50,
            })

        with ThreadPoolExecutor(max_workers=8) as pool:
            dup_results = list(pool.map(dup, range(8)))
        self.assertEqual(sum(1 for s, _ in dup_results if s == 201), 1)
        self.assertEqual(sum(1 for s, _ in dup_results if s == 200), 7)
        status, rems = self.call(
            "GET", f"/remittances?contract_id={self.cid}"
        )
        self.assertEqual(
            sum(1 for m in rems["remittances"] if m["bank_serial"] == "DUP"), 1
        )
        self.assert_invariants(self.cid)

    # -- 4. 并发冲回同一汇款：累计上限处精确截止，LIFO 撤完所有核销 --------

    def test_04_concurrent_reversals_cut_at_cap(self) -> None:
        for i in range(10):
            status, _ = self.call("POST", "/usage-receipts", {
                "receipt_id": f"rcv-{i}", "contract_id": self.cid,
                "usage_month": MONTH, "minutes": 10,
            })
            self.assertEqual(status, 201)
        self.call("POST", "/months/close", {
            "contract_id": self.cid, "usage_month": MONTH,
        })
        status, _ = self.call("POST", "/remittances", {
            "contract_id": self.cid, "bank_serial": "CM", "amount": 100,
        })
        self.assertEqual(status, 201)

        def reverse(i: int):
            return self.call("POST", "/remittance-reversals", {
                "bank_serial": f"CR-{i}",
                "original_serial": "CM",
                "amount": 10,
            })

        with ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(reverse, range(20)))
        ok = [s for s, _ in results if s == 201]
        conflict = [s for s, _ in results if s == 409]
        self.assertEqual(len(ok), 10)
        self.assertEqual(len(conflict), 10)

        status, snap = self.call(
            "GET", f"/reconciliation?contract_id={self.cid}"
        )
        m = next(r for r in snap["remittances"] if r["bank_serial"] == "CM")
        self.assertEqual(
            (m["gross_amount"], m["reversed_amount"], m["net_amount"],
             m["written_off_amount"], m["available_balance"]),
            (100, 100, 0, 0, 0),
        )
        self.assertEqual(snap["totals"]["writeoff_entries"], 10)
        self.assertEqual(snap["totals"]["withdraw_entries"], 10)
        self.assertEqual(snap["totals"]["receivable_outstanding"], 100)
        for r in snap["receivables"]:
            self.assertEqual(r["outstanding_amount"], 10)
            self.assertEqual(r["funding_sources"], [])
        self.assert_invariants(self.cid)

    # -- 5. 旧接口应收变动即时进入核销；批次结算回执同口径；退款非冲回 ----

    def test_05_legacy_interfaces_batch_and_refund_reflect_in_recon(self) -> None:
        real_cid = f"RR-{self._testMethodName}"
        status, _ = self.call("POST", "/contracts", {
            "contract_id": real_cid,
            "low_price": 10, "high_price": 30, "low_quota": 3,
        })
        self.assertEqual(status, 201)

        # 封账前回执 old-1：3 低价 + 1 高价 = 60
        status, old = self.call("POST", "/usage-receipts", {
            "receipt_id": "old-1", "contract_id": real_cid,
            "usage_month": MONTH, "minutes": 4,
        })
        self.assertEqual(status, 201)
        self.assertEqual(old["total_amount"], 60)
        self.call("POST", "/months/close", {
            "contract_id": real_cid, "usage_month": MONTH,
        })

        # 汇款 100：核销 old-1 60，余 40
        status, _ = self.call("POST", "/remittances", {
            "contract_id": real_cid, "bank_serial": "M-OLD", "amount": 100,
        })
        self.assertEqual(status, 201)

        # 封账后迟到回执 late-1：档位已满 => 2 高价 = 60；立即成账，
        # 当场用 M-OLD 剩余 40 核销
        status, late = self.call("POST", "/usage-receipts", {
            "receipt_id": "late-1", "contract_id": real_cid,
            "usage_month": MONTH, "minutes": 2,
        })
        self.assertEqual(status, 201)
        self.assertEqual(late["total_amount"], 60)

        # 撤销 old-1：账项撤销，退回 60 并补核销 late-1 欠的 20
        status, cancel = self.call("POST", "/receipts/old-1/cancel")
        self.assertEqual(status, 200)
        self.assertEqual(cancel["cancel_kind"], "deducted")
        draft_id = cancel["refund_draft_id"]
        self.assertTrue(draft_id)

        status, recvs = self.call(
            "GET", f"/receivables?contract_id={real_cid}"
        )
        rm = {r["receipt_id"]: r for r in recvs["receivables"]}
        self.assertEqual(rm["old-1"]["status"], "cancelled")
        self.assertEqual(rm["late-1"]["outstanding_amount"], 0)
        self.assertEqual(
            sorted(rm["late-1"]["funding_sources"],
                   key=lambda x: x["remittance_serial"]),
            [{"remittance_serial": "M-OLD", "amount": 60}],
        )

        # 批次派工 + 非零终报：后台结算按旧规则生成回执并自动成账/核销
        batch_id = f"B-{self._testMethodName}"
        status, _ = self.call("POST", "/batches", {
            "batch_id": batch_id, "contract_id": real_cid,
            "usage_month": MONTH, "budget_cap": 1000,
        })
        self.assertEqual(status, 201)
        status, dp = self.call("POST", "/dispatches", {
            "batch_id": batch_id, "task_id": "t1", "request_no": "q1",
            "executor_id": "ex1", "minute_limit": 1, "lease_seconds": 3600,
        })
        self.assertEqual(status, 201)
        dp_id = dp["dispatch_id"]
        status, report = self.call(
            "POST", f"/dispatches/{dp_id}/terminal-report",
            {"executor_id": "ex1", "minutes": 1, "result": "success"},
        )
        self.assertEqual(status, 202)
        settled = self.wait_dispatch_settled(dp_id)
        rcpt_id = settled["terminal_report"]["receipt_id"]
        self.assertTrue(rcpt_id)
        # old-1 的 3 个低价档处于 pending_release，late-1 全走高价，
        # 故批次 1 分钟按高价 30 入账
        self.assertEqual(settled["terminal_report"]["settled_amount"], 30)

        status, recvs = self.call(
            "GET", f"/receivables?contract_id={real_cid}"
        )
        rm = {r["receipt_id"]: r for r in recvs["receivables"]}
        self.assertIn(rcpt_id, rm)
        self.assertEqual(rm[rcpt_id]["amount"], 30)
        self.assertEqual(rm[rcpt_id]["outstanding_amount"], 0)
        self.assertEqual(rm[rcpt_id]["funding_sources"],
                         [{"remittance_serial": "M-OLD", "amount": 30}])

        # 旧应付口径 = 原账 60 + 迟到 60 + 撤销 -60 + 批次迟到 30 = 90，
        # 与活跃账项面额合计一致
        status, payable = self.call(
            "GET", f"/payable?contract_id={real_cid}&usage_month={MONTH}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(payable["payable_amount"], 90)
        status, snap = self.call(
            "GET", f"/reconciliation?contract_id={real_cid}"
        )
        self.assertEqual(snap["totals"]["receivable_face_active"], 90)
        self.assertEqual(snap["totals"]["receivable_outstanding"], 0)
        m = next(r for r in snap["remittances"]
                 if r["bank_serial"] == "M-OLD")
        self.assertEqual(m["available_balance"], 10)  # 100 - 60(late) - 30(批次)

        # 模拟退款到账（逐编号释放低价档）：不是汇款冲回，核销台账不变
        status, before = self.call(
            "GET", f"/reconciliation?contract_id={real_cid}"
        )
        self.assertEqual(status, 200)
        entry_count = before["totals"]["writeoff_entries"] + \
            before["totals"]["withdraw_entries"]
        status, arr = self.call("POST", "/refund-arrivals", {
            "arrival_id": "ARR-REFUND-1",
            "draft_id": draft_id,
            "slot_nos": [1, 2, 3],
        })
        self.assertEqual(status, 201, arr)
        self.assertEqual(arr["arrived_amount"], 30)
        status, after = self.call(
            "GET", f"/reconciliation?contract_id={real_cid}"
        )
        self.assertEqual(after["totals"], before["totals"])
        self.assertEqual(
            len(after["entries"]), entry_count,
        )
        self.assert_invariants(real_cid)

    # -- 6. 进程重启：核销状态、台账与余额完整，重发仍幂等 ----------------

    def test_06_restart_preserves_reconciliation_state(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        db = os.path.join(tmp.name, "restart-rem.db")
        cid = "CR"
        try:
            with standalone_server(db) as port:
                st, _ = http_call(port, "POST", "/contracts",
                                  {"contract_id": cid, **SIMPLE})
                self.assertEqual(st, 201)
                for rid, minutes in (("r1", 10), ("r2", 20)):
                    st, _ = http_call(port, "POST", "/usage-receipts", {
                        "receipt_id": rid, "contract_id": cid,
                        "usage_month": "2026-01", "minutes": minutes,
                    })
                    self.assertEqual(st, 201)
                st, _ = http_call(port, "POST", "/months/close", {
                    "contract_id": cid, "usage_month": "2026-01",
                })
                self.assertEqual(st, 201)
                st, _ = http_call(port, "POST", "/remittances", {
                    "contract_id": cid, "bank_serial": "M", "amount": 30,
                })
                self.assertEqual(st, 201)
                st, _ = http_call(port, "POST", "/remittance-reversals", {
                    "bank_serial": "RV-A", "original_serial": "M", "amount": 5,
                })
                self.assertEqual(st, 201)
                st, _ = http_call(port, "POST", "/receipts/r1/cancel")
                self.assertEqual(st, 200)

                st, snap = http_call(
                    port, "GET", f"/reconciliation?contract_id={cid}"
                )
                self.assertEqual(st, 200)
                self.assertEqual(snap["totals"]["remittance_net"], 25)
                self.assertEqual(snap["totals"]["written_off_active"], 20)
                self.assertEqual(snap["totals"]["available_balance"], 5)
                rm = {r["receipt_id"]: r for r in snap["receivables"]}
                self.assertEqual(rm["r1"]["status"], "cancelled")
                self.assertEqual(rm["r2"]["outstanding_amount"], 0)
                self.assertEqual(len(snap["entries"]), 5)

            # 停服后用直连核对持久化与不变量
            conn = connect(db)
            try:
                self.assertEqual(remittance.check_invariants(conn, cid), [])
                self.assertEqual(
                    conn.execute(
                        "SELECT COUNT(*) AS c FROM recon_ledger"
                    ).fetchone()["c"], 5
                )
            finally:
                conn.close()

            # 新进程（新服务）打开同一库：状态原样可见，流水重发不重复动账
            with standalone_server(db) as port2:
                st, snap2 = http_call(
                    port2, "GET", f"/reconciliation?contract_id={cid}"
                )
                self.assertEqual(st, 200)
                self.assertEqual(snap2["totals"], snap["totals"])
                self.assertEqual(len(snap2["entries"]), 5)
                st, replay = http_call(port2, "POST", "/remittances", {
                    "contract_id": cid, "bank_serial": "M", "amount": 30,
                })
                self.assertEqual(st, 200)
                self.assertTrue(replay["idempotent_replay"])
                st, replay_rv = http_call(
                    port2, "POST", "/remittance-reversals", {
                        "bank_serial": "RV-A", "original_serial": "M",
                        "amount": 5,
                    }
                )
                self.assertEqual(st, 200)
                self.assertTrue(replay_rv["idempotent_replay"])
                st, snap3 = http_call(
                    port2, "GET", f"/reconciliation?contract_id={cid}"
                )
                self.assertEqual(len(snap3["entries"]), 5)
        finally:
            tmp.cleanup()

    # -- 7. 旧库文件启动新服务：自动回填历史账项并可立即核销 ---------------

    def test_07_legacy_database_boot_backfills_and_writes_off(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        db = os.path.join(tmp.name, "legacy-http.db")
        try:
            write_legacy_db(db)
            with standalone_server(db) as port:
                status, recvs = http_call(
                    port, "GET", "/receivables?contract_id=LEG"
                )
                self.assertEqual(status, 200)
                items = recvs["receivables"]
                self.assertEqual(
                    [(r["receipt_id"], r["amount"], r["created_reason"])
                     for r in items],
                    [("leg-a", 10, "legacy_backfill"),
                     ("leg-b", 20, "legacy_backfill")],
                )

                status, d = http_call(port, "POST", "/remittances", {
                    "contract_id": "LEG", "bank_serial": "M-LEG", "amount": 25,
                })
                self.assertEqual(status, 201, d)
                self.assertEqual(
                    [(e["receivable_id"], e["amount"])
                     for e in d["new_entries"]],
                    [("leg-a", 10), ("leg-b", 15)],
                )
                status, snap = http_call(
                    port, "GET", "/reconciliation?contract_id=LEG"
                )
                self.assertEqual(status, 200)
                self.assertEqual(snap["totals"]["receivable_outstanding"], 5)

            # 再次重启：回填与核销都不重复
            with standalone_server(db) as port2:
                status, snap2 = http_call(
                    port2, "GET", "/reconciliation?contract_id=LEG"
                )
                self.assertEqual(status, 200)
                self.assertEqual(snap2["totals"]["remittance_net"], 25)
                self.assertEqual(
                    snap2["totals"]["writeoff_entries"], 2
                )
                self.assertEqual(len(snap2["receivables"]), 2)
        finally:
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main(verbosity=2)
