"""精金额可复跑用例：直接调用领域服务，覆盖全部业务规则。

运行：python -m unittest tests.test_exact_amount -v
所有分钟、价格、金额均为整数；断言只针对确定性语义字段，
因此用例可反复重跑、结果一致。
"""
from __future__ import annotations

import os
import tempfile
import unittest

from billing import service
from billing.store import connect, init_db

LOW = 10
HIGH = 30
QUOTA = 3
MONTH = "2026-11"
CONTRACT = "C1"


class ExactAmountTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "test.db")
        self.conn = connect(self.db)
        init_db(self.conn)
        service.create_contract(
            self.conn, CONTRACT, low_price=LOW, high_price=HIGH, low_quota=QUOTA
        )

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    # -- 1. 首次受理时分配：先低价后高价，金额精确 ------------------------

    def test_01_book_and_exact_amounts(self) -> None:
        r1 = service.book_usage(self.conn, "r1", CONTRACT, MONTH, 4)
        # 3 低价 + 1 高价 = 3*10 + 1*30 = 60
        self.assertEqual(r1["low_allocated"], 3)
        self.assertEqual(r1["high_allocated"], 1)
        self.assertEqual(r1["low_amount"], 30)
        self.assertEqual(r1["high_amount"], 30)
        self.assertEqual(r1["total_amount"], 60)
        self.assertEqual(r1["low_slot_numbers"], [1, 2, 3])
        self.assertFalse(r1["already_closed"])

        r2 = service.book_usage(self.conn, "r2", CONTRACT, MONTH, 2)
        # 无低价档：0 + 2 高价 = 60
        self.assertEqual((r2["low_allocated"], r2["high_allocated"]), (0, 2))
        self.assertEqual(r2["total_amount"], 60)
        self.assertEqual(r2["low_slot_numbers"], [])

        payable = service.get_current_payable(self.conn, CONTRACT, MONTH)
        self.assertFalse(payable["is_closed"])
        self.assertEqual(payable["payable_amount"], 120)

        slots = service.get_slots(self.conn, CONTRACT, MONTH)
        self.assertEqual(slots["summary"], {
            "available": 0, "occupied": 3, "pending_release": 0
        })

    # -- 2. 未扣款月份撤销：高价优先、低价立即释放、不重排他人 ------------

    def test_02_cancel_unbilled_releases_low_immediately(self) -> None:
        service.book_usage(self.conn, "r1", CONTRACT, MONTH, 4)  # 低1,2,3 + 高1
        service.book_usage(self.conn, "r2", CONTRACT, MONTH, 1)  # 高1

        cancel = service.cancel_receipt(self.conn, "r1")
        # 先撤高价分钟
        self.assertEqual(cancel["high_minutes_released"], 1)
        self.assertEqual(cancel["high_refund"], 30)
        # 未扣款：低价分钟立即释放
        self.assertEqual(cancel["cancel_kind"], "unbilled")
        self.assertEqual(cancel["low_minutes_released_now"], 3)
        self.assertEqual(cancel["released_slot_numbers"], [1, 2, 3])
        self.assertIsNone(cancel["refund_draft_id"])

        # r2 未被重新排档：它仍然是纯高价回执
        r2 = next(
            r for r in service.list_receipts(self.conn, CONTRACT, MONTH)
            if r["receipt_id"] == "r2"
        )
        self.assertEqual((r2["low_allocated"], r2["high_allocated"]), (0, 1))

        # 新使用可立刻占用释放档（同合约同月）
        r3 = service.book_usage(self.conn, "r3", CONTRACT, MONTH, 2)
        self.assertEqual(r3["low_allocated"], 2)
        self.assertEqual(r3["high_allocated"], 0)
        self.assertEqual(r3["low_slot_numbers"], [1, 2])
        self.assertEqual(r3["total_amount"], 20)

        # 重复撤销被拒
        with self.assertRaises(service.Conflict):
            service.cancel_receipt(self.conn, "r1")

    # -- 3. 封账后迟来回执：原账不变，只出调整单 --------------------------

    def test_03_close_then_late_receipt_makes_adjustment_only(self) -> None:
        service.book_usage(self.conn, "r1", CONTRACT, MONTH, 4)  # 60
        bill = service.close_month(self.conn, CONTRACT, MONTH)
        self.assertEqual(bill["total_amount"], 60)
        self.assertEqual((bill["low_minutes"], bill["high_minutes"]), (3, 1))

        # 封账后重复封账被拒
        with self.assertRaises(service.Conflict):
            service.close_month(self.conn, CONTRACT, MONTH)

        # 低价档已满，迟来 2 分钟全部高价 = 60
        late = service.book_usage(self.conn, "r-late", CONTRACT, MONTH, 2)
        self.assertTrue(late["already_closed"])
        self.assertEqual(late["total_amount"], 60)
        self.assertIsNotNone(late["adjustment_id"])

        bills = service.list_bills(self.conn, CONTRACT, MONTH)
        self.assertEqual(len(bills), 1)
        # 原账单快照金额永不改变
        self.assertEqual(bills[0]["total_amount"], 60)
        kinds = [(a["kind"], a["amount"]) for a in bills[0]["adjustments"]]
        self.assertIn(("late_usage", 60), kinds)
        # 最新应付 = 原账 + 调整
        self.assertEqual(bills[0]["latest_payable"], 120)

        payable = service.get_current_payable(self.conn, CONTRACT, MONTH)
        self.assertTrue(payable["is_closed"])
        self.assertEqual(payable["payable_amount"], 120)
        self.assertEqual(payable["components"]["bill_total"], 60)
        self.assertEqual(payable["components"]["adjustments_total"], 60)

    # -- 4. 已扣款撤销 + 模拟退款：逐分钟到账、部分到账、禁止折算 ---------

    def test_04_deducted_cancel_refund_gating_and_mapped_arrivals(self) -> None:
        service.book_usage(self.conn, "r1", CONTRACT, MONTH, 4)  # 低1,2,3 + 高1 = 60
        service.book_usage(self.conn, "r2", CONTRACT, MONTH, 1)  # 高1 = 30
        service.close_month(self.conn, CONTRACT, MONTH)          # 账单 90

        cancel = service.cancel_receipt(self.conn, "r1")
        self.assertEqual(cancel["cancel_kind"], "deducted")
        # 先撤高价
        self.assertEqual(cancel["high_minutes_released"], 1)
        self.assertEqual(cancel["high_refund"], 30)
        # 低价分钟挂起，不能被新使用占用
        self.assertEqual(cancel["low_minutes_pending_refund"], 3)
        self.assertEqual(cancel["pending_slot_numbers"], [1, 2, 3])

        slots = service.get_slots(self.conn, CONTRACT, MONTH)
        self.assertEqual(slots["summary"]["pending_release"], 3)
        self.assertEqual(slots["summary"]["available"], 0)

        # 挂起期间新使用拿不到低价档
        r3 = service.book_usage(self.conn, "r3", CONTRACT, MONTH, 2)
        self.assertEqual(r3["low_allocated"], 0)
        self.assertEqual(r3["high_allocated"], 2)

        pending = service.list_pending_refunds(self.conn, CONTRACT)
        self.assertEqual(len(pending), 1)
        draft_id = pending[0]["draft_id"]
        self.assertEqual(pending[0]["pending_slot_nos"], [1, 2, 3])
        self.assertEqual(pending[0]["high_refund"], 30)

        # 部分到账：只到草案指定的 2 号分钟 => 只释放 2 号，金额 10
        arr1 = service.register_refund_arrival(
            self.conn, "arr1", draft_id, [2]
        )
        self.assertEqual(arr1["arrived_amount"], 10)
        self.assertEqual(arr1["arrived_slot_numbers"], [2])
        self.assertEqual(arr1["remaining_pending_slots"], 2)
        self.assertEqual(arr1["draft_status"], "pending")

        slots = service.get_slots(self.conn, CONTRACT, MONTH)
        by_no = {s["slot_no"]: s["status"] for s in slots["slots"]}
        self.assertEqual(by_no[1], "pending_release")
        self.assertEqual(by_no[2], "available")          # 仅指定编号被释放
        self.assertEqual(by_no[3], "pending_release")

        # 禁止任意折算：草案外编号拒绝
        with self.assertRaises(service.BillingError):
            service.register_refund_arrival(
                self.conn, "arr-bad", draft_id, [99]
            )
        # 已到账编号重复到账拒绝
        with self.assertRaises(service.Conflict):
            service.register_refund_arrival(
                self.conn, "arr-dup", draft_id, [2]
            )
        # 到账回执 ID 幂等
        with self.assertRaises(service.Conflict):
            service.register_refund_arrival(
                self.conn, "arr1", draft_id, [1]
            )

        # 迟来的新使用只能占用已释放的 2 号档（同合约同月限制由档位键保证）
        r4 = service.book_usage(self.conn, "r4", CONTRACT, MONTH, 1)
        self.assertEqual(r4["low_allocated"], 1)
        self.assertEqual(r4["low_slot_numbers"], [2])

        # 剩余分钟到账，草案完成
        arr2 = service.register_refund_arrival(
            self.conn, "arr2", draft_id, [1, 3]
        )
        self.assertEqual(arr2["arrived_amount"], 20)
        self.assertEqual(arr2["draft_status"], "completed")
        self.assertEqual(
            service.list_pending_refunds(self.conn, CONTRACT), []
        )

        # 账单与调整核对：原账 90；r1 撤销 -60；r3 迟来 +60；r4 迟来 +10
        bills = service.list_bills(self.conn, CONTRACT, MONTH)
        self.assertEqual(bills[0]["total_amount"], 90)
        adj_by_kind: dict[str, int] = {}
        for a in bills[0]["adjustments"]:
            adj_by_kind[a["kind"]] = adj_by_kind.get(a["kind"], 0) + a["amount"]
        self.assertEqual(adj_by_kind["cancellation"], -60)
        self.assertEqual(adj_by_kind["late_usage"], 70)
        self.assertEqual(bills[0]["latest_payable"], 90 - 60 + 70)

        payable = service.get_current_payable(self.conn, CONTRACT, MONTH)
        self.assertEqual(payable["payable_amount"], 100)
        # 在途低价退款已清零（高价退款随撤销确认，不挂在 pending_refund）
        self.assertEqual(payable["pending_refund"]["low_refund_amount"], 0)

    # -- 5. 幂等与参数校验 ------------------------------------------------

    def test_05_idempotency_and_validation(self) -> None:
        service.book_usage(self.conn, "r1", CONTRACT, MONTH, 1)
        with self.assertRaises(service.Conflict):
            service.book_usage(self.conn, "r1", CONTRACT, MONTH, 1)
        with self.assertRaises(service.BillingError):
            service.book_usage(self.conn, "r9", CONTRACT, MONTH, 0)
        with self.assertRaises(service.BillingError):
            service.book_usage(self.conn, "r9", CONTRACT, "2026/11", 1)
        with self.assertRaises(service.NotFound):
            service.book_usage(self.conn, "r9", "NOPE", MONTH, 1)
        with self.assertRaises(service.NotFound):
            service.cancel_receipt(self.conn, "missing")

    # -- 6. 跨合约互不干扰 ------------------------------------------------

    def test_06_contract_isolation(self) -> None:
        service.create_contract(
            self.conn, "C2", low_price=5, high_price=9, low_quota=2
        )
        a = service.book_usage(self.conn, "a1", CONTRACT, MONTH, 5)
        b = service.book_usage(self.conn, "b1", "C2", MONTH, 5)
        self.assertEqual((a["low_allocated"], a["high_allocated"]), (3, 2))
        self.assertEqual((b["low_allocated"], b["high_allocated"]), (2, 3))
        self.assertEqual(a["total_amount"], 3 * 10 + 2 * 30)
        self.assertEqual(b["total_amount"], 2 * 5 + 3 * 9)


if __name__ == "__main__":
    unittest.main(verbosity=2)
