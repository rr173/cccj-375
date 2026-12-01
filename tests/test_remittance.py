"""对公汇款核销：服务层精规则可复跑用例。

运行：python -m unittest tests.test_remittance -v

覆盖需求逐条：
- 正金额回执封账成账项；封账后迟到回执立即成账；撤销回执撤销账项；
- 核销顺序：汇款按首次登记顺序、账项按使用月+回执编号升序，可拆分；
- 已有核销不因更早月份账项后出现而重排；
- 冲回指向原汇款、累计上限、先用未核销余额、不足 LIFO 撤回最新核销、可部分；
- 流水号原样重发幂等不动账、异参重用 409；
- 账项撤销把占用分别退回原汇款并再核销其他账项；
- 旧库回填（已封账/未撤销/正金额回执）且重复执行幂等、重启不重复；
- 恒等式与跨合约隔离。
所有金额为整数，断言只针对确定性语义字段，可任意重跑。
"""
from __future__ import annotations

import os
import sqlite3
import tempfile
import unittest

from billing import remittance, service
from billing.store import connect, init_db

# 价格均为 1、低价配额 0：每张回执金额恰好等于分钟数，便于精确构造金额。
SIMPLE = dict(low_price=1, high_price=1, low_quota=0)


def book_close(conn, cid: str, month: str, receipts: list[tuple[str, int]]):
    """按 (receipt_id, minutes) 记账后封账。"""
    for rid, minutes in receipts:
        service.book_usage(conn, rid, cid, month, minutes)
    service.close_month(conn, cid, month)


def recv_map(conn, cid: str) -> dict[str, dict]:
    return {r["receipt_id"]: r for r in remittance.get_receivables(conn, cid)}


def rem_map(conn, cid: str) -> dict[str, dict]:
    return {r["bank_serial"]: r for r in remittance.get_remittances(conn, cid)}


def build_legacy_db(path: str) -> None:
    """构造一个"旧版本服务"留下的数据库：只有旧表与历史数据，无核销新表。"""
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
            INSERT INTO contract VALUES ('ZERO', 0, 0, 0);
            -- 已封账月份的在册正金额回执：应被回填为账项
            INSERT INTO bill VALUES ('LEG','2026-08','2026-08-31T00:00:00+00:00',0,10,10);
            INSERT INTO bill VALUES ('LEG','2026-09','2026-09-30T00:00:00+00:00',0,20,20);
            INSERT INTO bill VALUES ('ZERO','2026-08','2026-08-31T00:00:00+00:00',0,3,0);
            INSERT INTO receipt VALUES ('leg-a','LEG','2026-08',10,0,10,0,10,10,'open','none',NULL,NULL,'2026-08-01T00:00:00+00:00');
            INSERT INTO receipt VALUES ('leg-b','LEG','2026-09',20,0,20,0,20,20,'open','none',NULL,NULL,'2026-09-01T00:00:00+00:00');
            -- 已撤销回执：不回填
            INSERT INTO receipt VALUES ('leg-c','LEG','2026-09',30,0,30,0,30,30,'cancelled','unbilled','2026-09-15T00:00:00+00:00',NULL,'2026-09-01T00:00:00+00:00');
            -- 未封账月份的回执：不回填
            INSERT INTO receipt VALUES ('leg-d','LEG','2026-10',5,0,5,0,5,5,'open','none',NULL,NULL,'2026-10-01T00:00:00+00:00');
            -- 零金额回执：正金额口径，不回填
            INSERT INTO receipt VALUES ('leg-z','ZERO','2026-08',3,0,0,0,0,0,'open','none',NULL,NULL,'2026-08-01T00:00:00+00:00');
            """
        )
        old.commit()
    finally:
        old.close()


class RemittanceServiceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "rem.db")
        self.conn = connect(self.db)
        init_db(self.conn)

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    # -- 1. 封账成账项；到账按月份+回执编号顺序拆分核销 --------------------

    def test_01_close_makes_receivables_and_greedy_order(self) -> None:
        service.create_contract(self.conn, "C1", **SIMPLE)
        book_close(self.conn, "C1", "2026-09", [
            ("r09a", 10), ("r09b", 10),
        ])
        book_close(self.conn, "C1", "2026-10", [("r10a", 60)])

        before = remittance.get_reconciliation_snapshot(self.conn, "C1")
        self.assertEqual(
            [r["receipt_id"] for r in before["receivables"]],
            ["r09a", "r09b", "r10a"],
        )
        self.assertEqual(before["totals"]["receivable_face_active"], 80)
        self.assertEqual(before["totals"]["receivable_outstanding"], 80)

        d = remittance.register_arrival(self.conn, "C1", "B001", 50)
        self.assertFalse(d["idempotent_replay"])
        self.assertEqual(
            [(e["receivable_id"], e["amount"], e["reason"])
             for e in d["new_entries"]],
            [
                ("r09a", 10, "remittance_arrival"),
                ("r09b", 10, "remittance_arrival"),
                ("r10a", 30, "remittance_arrival"),
            ],
        )

        m = rem_map(self.conn, "C1")["B001"]
        self.assertEqual(
            (m["gross_amount"], m["reversed_amount"], m["net_amount"]),
            (50, 0, 50),
        )
        self.assertEqual(
            (m["written_off_amount"], m["available_balance"]), (50, 0)
        )
        self.assertEqual(
            [(a["receivable_id"], a["amount"]) for a in m["allocations"]],
            [("r09a", 10), ("r09b", 10), ("r10a", 30)],
        )

        rm = recv_map(self.conn, "C1")
        self.assertEqual(rm["r09a"]["outstanding_amount"], 0)
        self.assertEqual(rm["r09a"]["funding_sources"],
                         [{"remittance_serial": "B001", "amount": 10}])
        self.assertEqual(rm["r09b"]["outstanding_amount"], 0)
        self.assertEqual(rm["r10a"]["amount"], 60)
        self.assertEqual(rm["r10a"]["covered_amount"], 30)
        self.assertEqual(rm["r10a"]["outstanding_amount"], 30)
        self.assertEqual(rm["r10a"]["funding_sources"],
                         [{"remittance_serial": "B001", "amount": 30}])

        snap = remittance.get_reconciliation_snapshot(self.conn, "C1")
        t = snap["totals"]
        self.assertEqual(
            (t["remittance_net"], t["written_off_active"],
             t["available_balance"]),
            (50, 50, 0),
        )
        self.assertEqual(
            (t["receivable_covered"], t["receivable_outstanding"]), (50, 30)
        )
        self.assertEqual(remittance.check_invariants(self.conn, "C1"), [])

    # -- 2. 更早月份账项后出现：已有核销继续有效，新钱优先补早月 -----------

    def test_02_existing_writeoffs_preserved_when_earlier_month_appears(
        self,
    ) -> None:
        service.create_contract(self.conn, "C2", **SIMPLE)
        # 只有 10 月账项时，两笔汇款把它全额核销
        book_close(self.conn, "C2", "2026-10", [("r-oct", 100)])
        remittance.register_arrival(self.conn, "C2", "B1", 60)
        remittance.register_arrival(self.conn, "C2", "B2", 40)

        entries_before = remittance.list_ledger_entries(self.conn, "C2")
        self.assertEqual(len(entries_before), 2)
        self.assertEqual(
            sorted((e["remittance_serial"], e["amount"]) for e in entries_before),
            [("B1", 60), ("B2", 40)],
        )

        # 9 月（更早）此时才封账出账项；没有可用余额 => 不产生新分录，
        # 既有 B1/B2 -> r-oct 核销原样保留
        book_close(self.conn, "C2", "2026-09", [("r-sep", 50)])
        entries_after_close = remittance.list_ledger_entries(self.conn, "C2")
        self.assertEqual(len(entries_after_close), 2)
        rm = recv_map(self.conn, "C2")
        self.assertEqual(rm["r-sep"]["status"], "active")
        self.assertEqual(rm["r-sep"]["outstanding_amount"], 50)
        self.assertEqual(rm["r-sep"]["funding_sources"], [])
        self.assertEqual(rm["r-oct"]["outstanding_amount"], 0)
        self.assertEqual(
            {s["remittance_serial"]: s["amount"]
             for s in rm["r-oct"]["funding_sources"]},
            {"B1": 60, "B2": 40},
        )

        # 新汇款 B3=80：按汇款顺序 B1/B2 已无余额，B3 先核销更早的 r-sep 50，
        # r-oct 已全额 => 剩余 30 留作未核销余额
        remittance.register_arrival(self.conn, "C2", "B3", 80)
        rm = recv_map(self.conn, "C2")
        self.assertEqual(rm["r-sep"]["funding_sources"],
                         [{"remittance_serial": "B3", "amount": 50}])
        self.assertEqual(rm["r-sep"]["outstanding_amount"], 0)
        # 旧核销分毫未动
        self.assertEqual(
            {s["remittance_serial"]: s["amount"]
             for s in rm["r-oct"]["funding_sources"]},
            {"B1": 60, "B2": 40},
        )
        m3 = rem_map(self.conn, "C2")["B3"]
        self.assertEqual((m3["written_off_amount"], m3["available_balance"]),
                         (50, 30))
        self.assertEqual(remittance.check_invariants(self.conn, "C2"), [])

    # -- 3. 冲回：先吃未核销余额；不足 LIFO 撤回最新核销、可部分 -----------

    def test_03_reversal_lifo_partial_cap_and_serial_idempotency(self) -> None:
        service.create_contract(self.conn, "C3", **SIMPLE)
        book_close(self.conn, "C3", "2026-01", [
            ("r-a", 10), ("r-b", 20), ("r-c", 30),
        ])
        remittance.register_arrival(self.conn, "C3", "B-M", 60)
        ledger = remittance.list_ledger_entries(self.conn, "C3")
        w_c = next(e for e in ledger
                   if e["receivable_id"] == "r-c" and e["entry_type"] == "writeoff")
        w_b = next(e for e in ledger
                   if e["receivable_id"] == "r-b" and e["entry_type"] == "writeoff")
        w_a = next(e for e in ledger
                   if e["receivable_id"] == "r-a" and e["entry_type"] == "writeoff")
        self.assertEqual(
            [e["seq"] for e in ledger], [1, 2, 3]
        )  # 核销顺序即账项顺序

        # RV1=10：未核销余额 0 => 从最新核销 W_c(30) 部分撤回 10
        rv1 = remittance.register_reversal(self.conn, "RV1", "B-M", 10)
        self.assertFalse(rv1["idempotent_replay"])
        wd1 = rv1["withdrawals"]
        self.assertEqual(len(wd1), 1)
        self.assertEqual((wd1[0]["amount"], wd1[0]["reverses_entry_id"],
                          wd1[0]["reason"], wd1[0]["trigger_serial"]),
                         (10, w_c["entry_id"], "bank_reversal", "RV1"))
        rm = recv_map(self.conn, "C3")
        self.assertEqual(rm["r-c"]["covered_amount"], 20)
        self.assertEqual(rm["r-c"]["outstanding_amount"], 10)
        m = rem_map(self.conn, "C3")["B-M"]
        self.assertEqual((m["reversed_amount"], m["net_amount"],
                          m["written_off_amount"], m["available_balance"]),
                         (10, 50, 50, 0))

        # RV2=5：继续从 W_c 剩余 20 中撤回 5
        rv2 = remittance.register_reversal(self.conn, "RV2", "B-M", 5)
        self.assertEqual(
            [(w["amount"], w["reverses_entry_id"]) for w in rv2["withdrawals"]],
            [(5, w_c["entry_id"])],
        )
        self.assertEqual(
            recv_map(self.conn, "C3")["r-c"]["outstanding_amount"], 15
        )

        # RV3=40：LIFO 跨分录撤回：W_c 剩 15 全撤、W_b 20 全撤、W_a 剩 10 撤 5
        rv3 = remittance.register_reversal(self.conn, "RV3", "B-M", 40)
        self.assertEqual(
            [(w["amount"], w["reverses_entry_id"])
             for w in rv3["withdrawals"]],
            [(15, w_c["entry_id"]), (20, w_b["entry_id"]),
             (5, w_a["entry_id"])],
        )
        rm = recv_map(self.conn, "C3")
        self.assertEqual(
            {rid: rm[rid]["outstanding_amount"]
             for rid in ("r-a", "r-b", "r-c")},
            {"r-a": 5, "r-b": 20, "r-c": 30},
        )
        m = rem_map(self.conn, "C3")["B-M"]
        self.assertEqual(
            (m["reversed_amount"], m["net_amount"],
             m["written_off_amount"], m["available_balance"]),
            (55, 5, 5, 0),
        )
        # r-a 仍保留 B-M 的 5 元有效核销（其他有效核销继续保留的体现）
        self.assertEqual(rm["r-a"]["funding_sources"],
                         [{"remittance_serial": "B-M", "amount": 5}])
        self.assertEqual(remittance.check_invariants(self.conn, "C3"), [])

        # 累计冲回 65 > 原金额 60 => 冲突，且事务回滚不产生任何分录
        with self.assertRaises(service.Conflict):
            remittance.register_reversal(self.conn, "RV4", "B-M", 10)
        # 原汇款不存在 => 404；指向冲回流水 => 400
        with self.assertRaises(service.NotFound):
            remittance.register_reversal(self.conn, "RVX", "NO-SUCH", 1)
        with self.assertRaises(service.BillingError):
            remittance.register_reversal(self.conn, "RVY", "RV1", 1)
        # 非法金额
        with self.assertRaises(service.BillingError):
            remittance.register_reversal(self.conn, "RVZ", "B-M", 0)

        # 原样重发 RV1：200 语义（服务层 idempotent_replay=True），不再动账
        count_before = len(remittance.list_ledger_entries(self.conn, "C3"))
        replay = remittance.register_reversal(self.conn, "RV1", "B-M", 10)
        self.assertTrue(replay["idempotent_replay"])
        self.assertEqual(len(remittance.list_ledger_entries(self.conn, "C3")),
                         count_before)
        # 异参重用同一冲回流水号 => 冲突
        with self.assertRaises(service.Conflict):
            remittance.register_reversal(self.conn, "RV1", "B-M", 11)
        with self.assertRaises(service.Conflict):
            remittance.register_reversal(self.conn, "RV1", "RV2", 10)

        # 到账流水同样幂等/冲突
        ar = remittance.register_arrival(self.conn, "C3", "B-M", 60)
        self.assertTrue(ar["idempotent_replay"])
        self.assertEqual(len(remittance.list_ledger_entries(self.conn, "C3")),
                         count_before)
        with self.assertRaises(service.Conflict):
            remittance.register_arrival(self.conn, "C3", "B-M", 61)
        service.create_contract(self.conn, "C3-OTHER", **SIMPLE)
        with self.assertRaises(service.Conflict):
            remittance.register_arrival(self.conn, "C3-OTHER", "B-M", 60)

        # 台账完整：3 笔核销 + 5 笔撤回（RV1/RV2/RV3 共 1+1+3）
        entries = remittance.list_ledger_entries(self.conn, "C3")
        self.assertEqual(len(entries), 8)
        self.assertEqual(
            [e["entry_type"] for e in entries].count("withdraw"), 5
        )
        # 每条撤回都带原汇款、账项、原因
        for e in entries:
            self.assertTrue(e["remittance_serial"])
            self.assertTrue(e["receivable_id"])
            self.assertTrue(e["reason"])
            self.assertTrue(e["reason_desc"])
        self.assertEqual(remittance.check_invariants(self.conn, "C3"), [])

    # -- 4. 冲回先吃未核销余额、边界恰好不撤回 ----------------------------

    def test_04_reversal_first_consumes_unwritten_balance(self) -> None:
        service.create_contract(self.conn, "C4", **SIMPLE)
        book_close(self.conn, "C4", "2026-01", [("r-x", 30)])
        remittance.register_arrival(self.conn, "C4", "M", 100)
        self.assertEqual(
            rem_map(self.conn, "C4")["M"]["available_balance"], 70
        )

        # 40 <= 未核销 70：不撤回任何核销
        remittance.register_reversal(self.conn, "RA", "M", 40)
        entries = remittance.list_ledger_entries(self.conn, "C4")
        self.assertEqual([e["entry_type"] for e in entries], ["writeoff"])
        m = rem_map(self.conn, "C4")["M"]
        self.assertEqual(
            (m["reversed_amount"], m["net_amount"],
             m["written_off_amount"], m["available_balance"]),
            (40, 60, 30, 30),
        )
        # 再冲 30，恰好把剩余未核销余额吃完，仍无需撤回
        remittance.register_reversal(self.conn, "RB", "M", 30)
        entries = remittance.list_ledger_entries(self.conn, "C4")
        self.assertEqual([e["entry_type"] for e in entries], ["writeoff"])
        m = rem_map(self.conn, "C4")["M"]
        self.assertEqual((m["net_amount"], m["available_balance"]), (30, 0))

        # 再冲 1：未核销为 0，必须从唯一核销撤回 1（部分）
        remittance.register_reversal(self.conn, "RC", "M", 1)
        wd = [e for e in remittance.list_ledger_entries(self.conn, "C4")
              if e["entry_type"] == "withdraw"]
        self.assertEqual(len(wd), 1)
        self.assertEqual(wd[0]["amount"], 1)
        rm = recv_map(self.conn, "C4")["r-x"]
        self.assertEqual((rm["covered_amount"], rm["outstanding_amount"]),
                         (29, 1))
        self.assertEqual(remittance.check_invariants(self.conn, "C4"), [])
        # 累计 71，再冲 30 => 101 > 100
        with self.assertRaises(service.Conflict):
            remittance.register_reversal(self.conn, "RD", "M", 30)

    # -- 5. 撤销账项：金额退回原汇款，再按顺序核销其他账项 ----------------

    def test_05_cancel_receivable_returns_to_remittances_and_reallocates(
        self,
    ) -> None:
        service.create_contract(self.conn, "C5", **SIMPLE)
        book_close(self.conn, "C5", "2026-01", [("r1", 10), ("r2", 20)])
        book_close(self.conn, "C5", "2026-02", [("r3", 50)])
        # B1=40：r1 10 + r2 20 + r3 10；B2=5：r3 再 5（r3 欠 35）
        remittance.register_arrival(self.conn, "C5", "B1", 40)
        remittance.register_arrival(self.conn, "C5", "B2", 5)

        cancel = service.cancel_receipt(self.conn, "r2")
        self.assertEqual(cancel["cancel_kind"], "deducted")  # 已封账
        recon = cancel["reconciliation"]
        self.assertEqual(recon["receivable_id"], "r2")
        self.assertEqual(recon["withdrawn_amount"], 20)
        self.assertEqual(len(recon["withdrawals"]), 1)
        self.assertEqual(
            (recon["withdrawals"][0]["remittance_serial"],
             recon["withdrawals"][0]["amount"],
             recon["withdrawals"][0]["reason"],
             recon["withdrawals"][0]["trigger_serial"]),
            ("B1", 20, "receivable_cancelled", "r2"),
        )
        # 退回 B1 的 20 立即按顺序补核销：r1 已满 => 全部给最早欠款 r3
        self.assertEqual(
            [(e["receivable_id"], e["amount"], e["reason"])
             for e in recon["new_writeoffs"]],
            [("r3", 20, "receivable_cancelled")],
        )

        rm = recv_map(self.conn, "C5")
        self.assertEqual(rm["r2"]["status"], "cancelled")
        self.assertEqual(rm["r2"]["outstanding_amount"], 0)
        self.assertEqual(rm["r2"]["funding_sources"], [])
        self.assertEqual(rm["r1"]["funding_sources"],
                         [{"remittance_serial": "B1", "amount": 10}])
        # r3 资金来源按汇款聚合：B1 = 原 10 + 退回后补 20 = 30；B2 = 5
        self.assertEqual(
            sorted(rm["r3"]["funding_sources"], key=lambda x: x["remittance_serial"]),
            [{"remittance_serial": "B1", "amount": 30},
             {"remittance_serial": "B2", "amount": 5}],
        )
        self.assertEqual(
            (rm["r3"]["covered_amount"], rm["r3"]["outstanding_amount"]),
            (35, 15),
        )
        mm = rem_map(self.conn, "C5")
        self.assertEqual(
            (mm["B1"]["written_off_amount"], mm["B1"]["available_balance"]),
            (40, 0),
        )
        self.assertEqual(
            [(a["receivable_id"], a["amount"]) for a in mm["B1"]["allocations"]],
            [("r1", 10), ("r3", 30)],
        )
        self.assertEqual(
            (mm["B2"]["written_off_amount"], mm["B2"]["available_balance"]),
            (5, 0),
        )

        # 没有产生任何银行冲回登记；模拟退款草案按旧规则独立存在
        reversals = [
            e for e in remittance.list_ledger_entries(self.conn, "C5")
            if e["entry_type"] == "withdraw"
        ]
        self.assertEqual(len(reversals), 1)
        self.assertEqual(reversals[0]["reason"], "receivable_cancelled")
        drafts = service.list_pending_refunds(self.conn, "C5")
        self.assertEqual(len(drafts), 1)
        self.assertEqual(drafts[0]["draft_id"], "draft-r2")
        self.assertEqual(drafts[0]["high_refund"], 20)
        self.assertEqual(drafts[0]["items"], [])  # 配额 0，无低价分钟条目

        # 旧应付口径与活跃账项面额恒等：1 月 30-20=10（只剩 r1），2 月 50
        p1 = service.get_current_payable(self.conn, "C5", "2026-01")
        p2 = service.get_current_payable(self.conn, "C5", "2026-02")
        self.assertEqual(p1["payable_amount"], 10)
        self.assertEqual(p2["payable_amount"], 50)
        self.assertEqual(remittance.check_invariants(self.conn, "C5"), [])

    # -- 6. 未被核销的账项撤销 / 未封账回执撤销：无台账动作 ---------------

    def test_06_cancel_unfunded_receivable_and_unclosed_receipt(self) -> None:
        service.create_contract(self.conn, "C6", **SIMPLE)
        book_close(self.conn, "C6", "2026-05", [("r-a", 10)])
        cancel = service.cancel_receipt(self.conn, "r-a")
        self.assertEqual(cancel["cancel_kind"], "deducted")
        self.assertEqual(cancel["reconciliation"]["withdrawn_amount"], 0)
        self.assertEqual(cancel["reconciliation"]["withdrawal_count"], 0)
        self.assertEqual(cancel["reconciliation"]["new_writeoffs"], [])
        rm = recv_map(self.conn, "C6")
        self.assertEqual(rm["r-a"]["status"], "cancelled")
        self.assertEqual(remittance.list_ledger_entries(self.conn, "C6"), [])

        # 未封账月份的回执根本没有账项：撤销走 unbilled，核销钩子返回 None
        service.book_usage(self.conn, "r-u", "C6", "2026-06", 5)
        cancel2 = service.cancel_receipt(self.conn, "r-u")
        self.assertEqual(cancel2["cancel_kind"], "unbilled")
        self.assertIsNone(cancel2["reconciliation"])
        self.assertEqual(
            [r["receipt_id"] for r in remittance.get_receivables(self.conn, "C6")],
            ["r-a"],
        )
        self.assertEqual(remittance.check_invariants(self.conn, "C6"), [])

    # -- 7. 封账后迟到回执立即成账，且可用汇款当场核销（原因可审计） -------

    def test_07_late_receipt_immediate_receivable_and_funded(self) -> None:
        service.create_contract(self.conn, "C7", **SIMPLE)
        book_close(self.conn, "C7", "2026-03", [("r01-old", 10)])
        # 封账后先登记汇款 30：r01-old 核销 10，余 20
        remittance.register_arrival(self.conn, "C7", "M1", 30)
        self.assertEqual(rem_map(self.conn, "C7")["M1"]["available_balance"], 20)

        # 迟到 25 分钟回执：立即成账 r02-late=25，并当场用 M1 余额核销 20
        late = service.book_usage(self.conn, "r02-late", "C7", "2026-03", 25)
        self.assertTrue(late["already_closed"])
        self.assertEqual(late["total_amount"], 25)
        self.assertEqual(late["adjustment_id"], "adj-r02-late")

        entries = remittance.list_ledger_entries(self.conn, "C7")
        late_w = [e for e in entries
                  if e["receivable_id"] == "r02-late" and e["entry_type"] == "writeoff"]
        self.assertEqual(len(late_w), 1)
        self.assertEqual(late_w[0]["amount"], 20)
        self.assertEqual(late_w[0]["reason"], "late_after_close")
        self.assertEqual(late_w[0]["trigger_serial"], "r02-late")

        rm = recv_map(self.conn, "C7")
        self.assertEqual(rm["r02-late"]["outstanding_amount"], 5)
        self.assertEqual(rm["r02-late"]["funding_sources"],
                         [{"remittance_serial": "M1", "amount": 20}])

        # 新汇款 5 补清欠款；同月按回执编号升序 r01-old 已清，r02-late 得 5
        remittance.register_arrival(self.conn, "C7", "M2", 5)
        rm = recv_map(self.conn, "C7")
        self.assertEqual(rm["r02-late"]["outstanding_amount"], 0)
        self.assertEqual(
            rm["r02-late"]["funding_sources"],
            [{"remittance_serial": "M1", "amount": 20},
             {"remittance_serial": "M2", "amount": 5}],
        )
        payable = service.get_current_payable(self.conn, "C7", "2026-03")
        self.assertEqual(payable["payable_amount"], 35)  # 10 原账 + 25 迟到调整
        snap = remittance.get_reconciliation_snapshot(self.conn, "C7")
        self.assertEqual(snap["totals"]["receivable_outstanding"], 0)
        self.assertEqual(remittance.check_invariants(self.conn, "C7"), [])

    # -- 8. 旧库开通：回填历史账项、按序核销、重复初始化/重启不重复 -------

    def test_08_legacy_database_backfill_and_restart_idempotent(self) -> None:
        legacy_db = os.path.join(self.tmp.name, "legacy.db")
        build_legacy_db(legacy_db)

        conn = connect(legacy_db)
        try:
            init_db(conn)  # 建新表 + 自动回填
            items = conn.execute(
                "SELECT receipt_id, amount, created_reason FROM receivable_item"
                " ORDER BY receipt_id"
            ).fetchall()
            self.assertEqual(
                [(r["receipt_id"], r["amount"], r["created_reason"])
                 for r in items],
                [("leg-a", 10, "legacy_backfill"),
                 ("leg-b", 20, "legacy_backfill")],
            )
            # 直接再跑回填：幂等，新增 0 行
            self.assertEqual(remittance.backfill_legacy_receivables(conn), 0)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) AS c FROM receivable_item")
                .fetchone()["c"], 2
            )

            # 视为此前从未登记汇款：首笔汇款 25 按月份顺序核销
            d = remittance.register_arrival(conn, "LEG", "M-LEG", 25)
            self.assertEqual(
                [(e["receivable_id"], e["amount"]) for e in d["new_entries"]],
                [("leg-a", 10), ("leg-b", 15)],
            )
            self.assertEqual(remittance.check_invariants(conn, "LEG"), [])
        finally:
            conn.close()

        # 模拟进程重启：新连接 + init_db（再次回填/建表），状态不丢不重
        conn2 = connect(legacy_db)
        try:
            init_db(conn2)
            self.assertEqual(
                conn2.execute("SELECT COUNT(*) AS c FROM receivable_item")
                .fetchone()["c"], 2
            )
            self.assertEqual(
                conn2.execute("SELECT COUNT(*) AS c FROM recon_ledger")
                .fetchone()["c"], 2
            )
            snap = remittance.get_reconciliation_snapshot(conn2, "LEG")
            self.assertEqual(snap["totals"]["remittance_net"], 25)
            self.assertEqual(snap["totals"]["written_off_active"], 25)
            rm = {r["receipt_id"]: r for r in snap["receivables"]}
            self.assertEqual(rm["leg-a"]["outstanding_amount"], 0)
            self.assertEqual(rm["leg-b"]["outstanding_amount"], 5)
            self.assertEqual(remittance.check_invariants(conn2, "LEG"), [])
        finally:
            conn2.close()

    # -- 10. 冲回撤回后，其他汇款的剩余可用余额填补重新出现的欠款 ---------

    def test_10_reversal_reopened_debt_filled_by_other_remittance(self) -> None:
        service.create_contract(self.conn, "C10", **SIMPLE)
        book_close(self.conn, "C10", "2026-01", [("r1", 10), ("r2", 30)])
        # M1=40 全额核销 r1/r2；M2=20 到账时无欠款，全部留作未核销余额
        remittance.register_arrival(self.conn, "C10", "M1", 40)
        remittance.register_arrival(self.conn, "C10", "M2", 20)
        self.assertEqual(rem_map(self.conn, "C10")["M2"]["available_balance"], 20)

        # M1 冲回 20：未核销余额 0 => LIFO 从最新核销 M1->r2(30) 撤回 20，
        # r2 被 M1 覆盖的部分降为 10，重新出现 20 欠款
        rv = remittance.register_reversal(self.conn, "RV1", "M1", 20)
        self.assertEqual(
            [(e["entry_type"], e["remittance_serial"], e["receivable_id"],
              e["amount"], e["reason"]) for e in rv["entries"]],
            [
                ("withdraw", "M1", "r2", 20, "bank_reversal"),
                ("writeoff", "M2", "r2", 20, "bank_reversal"),
            ],
        )

        rm = recv_map(self.conn, "C10")
        # r2 的当前来源：M1 残留 10 + M2 补核 20 = 30，恰好结清
        self.assertEqual(
            sorted(rm["r2"]["funding_sources"],
                   key=lambda x: x["remittance_serial"]),
            [{"remittance_serial": "M1", "amount": 10},
             {"remittance_serial": "M2", "amount": 20}],
        )
        self.assertEqual(rm["r2"]["outstanding_amount"], 0)
        self.assertEqual(rm["r1"]["funding_sources"],
                         [{"remittance_serial": "M1", "amount": 10}])
        mm = rem_map(self.conn, "C10")
        self.assertEqual(
            (mm["M1"]["reversed_amount"], mm["M1"]["net_amount"],
             mm["M1"]["written_off_amount"], mm["M1"]["available_balance"]),
            (20, 20, 20, 0),
        )
        self.assertEqual(
            (mm["M2"]["written_off_amount"], mm["M2"]["available_balance"]),
            (20, 0),
        )
        snap = remittance.get_reconciliation_snapshot(self.conn, "C10")
        self.assertEqual(snap["totals"]["remittance_net"], 40)
        self.assertEqual(snap["totals"]["written_off_active"], 40)
        self.assertEqual(snap["totals"]["available_balance"], 0)
        self.assertEqual(snap["totals"]["receivable_outstanding"], 0)
        self.assertEqual(remittance.check_invariants(self.conn, "C10"), [])

    # -- 9. 跨合约隔离 + 全量台账 -----------------------------------------

    def test_09_contract_isolation_and_global_ledger(self) -> None:
        service.create_contract(self.conn, "A", **SIMPLE)
        service.create_contract(self.conn, "B", **SIMPLE)
        book_close(self.conn, "A", "2026-01", [("a1", 10)])
        book_close(self.conn, "B", "2026-01", [("b1", 20)])
        remittance.register_arrival(self.conn, "A", "SA", 10)
        remittance.register_arrival(self.conn, "B", "SB", 20)

        snap_a = remittance.get_reconciliation_snapshot(self.conn, "A")
        snap_b = remittance.get_reconciliation_snapshot(self.conn, "B")
        self.assertEqual([r["bank_serial"] for r in snap_a["remittances"]], ["SA"])
        self.assertEqual([r["bank_serial"] for r in snap_b["remittances"]], ["SB"])
        self.assertEqual(
            [e["remittance_serial"] for e in snap_a["entries"]], ["SA"]
        )
        all_entries = remittance.list_ledger_entries(self.conn)
        self.assertEqual(
            sorted((e["contract_id"], e["remittance_serial"]) for e in all_entries),
            [("A", "SA"), ("B", "SB")],
        )
        self.assertEqual(remittance.check_invariants(self.conn, "A"), [])
        self.assertEqual(remittance.check_invariants(self.conn, "B"), [])

        # 未知合约查询 404
        with self.assertRaises(service.NotFound):
            remittance.get_reconciliation_snapshot(self.conn, "NOPE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
