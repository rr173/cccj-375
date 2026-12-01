"""并发与 HTTP 用例。

运行：python -m unittest tests.test_concurrency -v

验证：
- 多线程并发记账时，每个低价分钟全局只卖出一次；
- 并发退款到账竞争同一分钟编号，只有一笔成功；
- 撤销后释放档可被并发的迟来使用重新占用，且不超卖；
- HTTP 状态码与查询接口端到端可用。
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from billing.httpapp import make_server

LOW = 10
HIGH = 30
QUOTA = 20
MONTH = "2026-12"
CONTRACT = "CC"


class HttpBillingTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.TemporaryDirectory()
        cls.db = os.path.join(cls.tmp.name, "conc.db")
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
        # 每个用例独立合约，避免相互干扰
        self.cid = f"C-{self._testMethodName}"
        status, _ = self.call("POST", "/contracts", {
            "contract_id": self.cid,
            "low_price": LOW,
            "high_price": HIGH,
            "low_quota": QUOTA,
        })
        self.assertEqual(status, 201)

    # -- 并发记账：低价分钟全局不双卖 ------------------------------------

    def test_concurrent_booking_no_double_sell(self) -> None:
        n_clients = 50
        minutes_each = 1

        def book(i: int):
            return self.call("POST", "/usage-receipts", {
                "receipt_id": f"rc-{i}",
                "contract_id": self.cid,
                "usage_month": MONTH,
                "minutes": minutes_each,
            })

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(book, range(n_clients)))

        self.assertTrue(all(s == 201 for s, _ in results))
        low_total = sum(b["low_allocated"] for _, b in results)
        high_total = sum(b["high_allocated"] for _, b in results)
        # 关键断言：卖出的低价分钟数恰好等于配额，一个都不会多卖
        self.assertEqual(low_total, QUOTA)
        self.assertEqual(high_total, n_clients - QUOTA)

        status, slots = self.call(
            "GET", f"/slots?contract_id={self.cid}&usage_month={MONTH}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(slots["summary"]["occupied"], QUOTA)
        self.assertEqual(slots["summary"]["available"], 0)
        self.assertEqual(slots["summary"]["pending_release"], 0)
        # 每个 occupied 档归属唯一回执，无重复归属
        owners = [
            s["receipt_id"] for s in slots["slots"] if s["status"] == "occupied"
        ]
        self.assertEqual(len(owners), len(set(owners)))

        status, payable = self.call(
            "GET", f"/payable?contract_id={self.cid}&usage_month={MONTH}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(
            payable["payable_amount"],
            QUOTA * LOW + (n_clients - QUOTA) * HIGH,
        )

    # -- 并发到账竞争同一分钟：仅一笔成功，其余冲突 -----------------------

    def test_concurrent_refund_arrival_contention(self) -> None:
        status, r = self.call("POST", "/usage-receipts", {
            "receipt_id": "rx", "contract_id": self.cid,
            "usage_month": MONTH, "minutes": 3,
        })
        self.assertEqual(status, 201)
        self.assertEqual(r["low_slot_numbers"], [1, 2, 3])
        self.call("POST", "/months/close", {
            "contract_id": self.cid, "usage_month": MONTH
        })
        status, cancel = self.call("POST", "/receipts/rx/cancel")
        self.assertEqual(status, 200)
        draft_id = cancel["refund_draft_id"]

        def arrive(i: int):
            return self.call("POST", "/refund-arrivals", {
                "arrival_id": f"ar-{i}",
                "draft_id": draft_id,
                "slot_nos": [1],  # 所有人都抢 1 号分钟
            })

        with ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(arrive, range(12)))

        ok = [s for s, _ in results if s == 201]
        conflict = [s for s, _ in results if s == 409]
        self.assertEqual(len(ok), 1)
        self.assertEqual(len(conflict), 11)

        status, pending = self.call(
            "GET", f"/refunds/pending?contract_id={self.cid}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(len(pending["drafts"]), 1)
        self.assertEqual(pending["drafts"][0]["pending_slot_nos"], [2, 3])

    # -- 撤销释放后，并发迟来使用抢占释放档不超卖 -------------------------

    def test_released_slots_reused_under_concurrency(self) -> None:
        # 占满 20 个低价档
        for i in range(QUOTA):
            status, _ = self.call("POST", "/usage-receipts", {
                "receipt_id": f"fill-{i}", "contract_id": self.cid,
                "usage_month": MONTH, "minutes": 1,
            })
            self.assertEqual(status, 201)
        # 封账后撤销 fill-0..fill-4，释放 5 个档（未模拟退款前为挂起）
        self.call("POST", "/months/close", {
            "contract_id": self.cid, "usage_month": MONTH
        })
        draft_ids = []
        for i in range(5):
            status, c = self.call("POST", f"/receipts/fill-{i}/cancel")
            self.assertEqual(status, 200)
            draft_ids.append(c["refund_draft_id"])
        # 全部到账 => 5 个低价档恢复 available
        for i, draft_id in enumerate(draft_ids):
            status, _ = self.call("POST", "/refund-arrivals", {
                "arrival_id": f"rel-{i}",
                "draft_id": draft_id,
                "slot_nos": [i + 1],
            })
            self.assertEqual(status, 201)

        def late_book(i: int):
            return self.call("POST", "/usage-receipts", {
                "receipt_id": f"late-{i}", "contract_id": self.cid,
                "usage_month": MONTH, "minutes": 1,
            })

        with ThreadPoolExecutor(max_workers=10) as pool:
            results = list(pool.map(late_book, range(10)))

        low_wins = sum(1 for _, b in results if b["low_allocated"] == 1)
        # 恰好 5 笔迟来使用抢到释放档，其余走高价
        self.assertEqual(low_wins, 5)
        status, slots = self.call(
            "GET", f"/slots?contract_id={self.cid}&usage_month={MONTH}"
        )
        self.assertEqual(slots["summary"]["occupied"], QUOTA)
        self.assertEqual(slots["summary"]["available"], 0)

        # 结账单与查询
        status, bills = self.call(
            "GET", f"/bills?contract_id={self.cid}&usage_month={MONTH}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(len(bills["bills"]), 1)
        self.assertGreaterEqual(len(bills["bills"][0]["adjustments"]), 10)

    # -- 端到端错误码 -----------------------------------------------------

    def test_http_error_codes_and_idempotency(self) -> None:
        status, body = self.call("POST", "/usage-receipts", {
            "receipt_id": "dup", "contract_id": self.cid,
            "usage_month": MONTH, "minutes": 1,
        })
        self.assertEqual(status, 201)
        status, _ = self.call("POST", "/usage-receipts", {
            "receipt_id": "dup", "contract_id": self.cid,
            "usage_month": MONTH, "minutes": 1,
        })
        self.assertEqual(status, 409)
        status, _ = self.call("POST", "/usage-receipts", {
            "receipt_id": "bad", "contract_id": self.cid,
            "usage_month": MONTH, "minutes": -2,
        })
        self.assertEqual(status, 400)
        status, _ = self.call("GET", "/no-such-path")
        self.assertEqual(status, 404)
        status, _ = self.call("GET", "/health")
        self.assertEqual(status, 200)


if __name__ == "__main__":
    unittest.main(verbosity=2)
