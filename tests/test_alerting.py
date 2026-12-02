"""合约订阅欠款告警：服务层规则用例（无 HTTP、无投递线程）。

运行：python -m unittest tests.test_alerting -v

覆盖：
- 建订阅参数校验与"启用初态"（当时欠款 >= 上限即 alert，否则 normal），初始化不发通知；
- 边界判定（>= 上限告警、<= 下限恢复、下限可为 0）与迟滞带不重复通知；
- 封账/迟到/撤销/到账/冲回各事务路径触发，原因码正确；
- 相邻两次提交快速跨两阈值保留两条通知；
- 同一提交内先撤回再补核销只按最终欠款判定（不产生中间态假跃迁）；
- 停用停止新通知但保留已入队通知；重新启用按当时欠款重置初态；
- 同合约不同订阅独立状态机与序号；
- 投递认领的跨连接互斥与租约过期回收原语。
"""
from __future__ import annotations

import os
import tempfile
import unittest
from datetime import timedelta

from billing import alerting, remittance, service
from billing.store import connect, init_db


class AlertingServiceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "alert-service.db")
        self.conn = connect(self.db)
        init_db(self.conn)
        service.create_contract(self.conn, "C1", low_price=1, high_price=1, low_quota=0)
        service.create_contract(self.conn, "C2", low_price=10, high_price=30, low_quota=3)

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    # -- 辅助 ---------------------------------------------------------------

    def close_with_receipt(self, cid: str, rid: str, minutes: int,
                           month: str = "2026-12") -> dict:
        booked = service.book_usage(
            self.conn, rid, cid, month, minutes
        )
        closed = service.close_month(self.conn, cid, month)
        return {"booked": booked, "closed": closed}

    def notifications(self, sub_id: str) -> list[dict]:
        return alerting.list_notifications(
            self.conn, subscription_id=sub_id
        )["notifications"]

    def assert_invariants(self, cid: str = "C1") -> None:
        self.assertEqual(remittance.check_invariants(self.conn, cid), [])

    # -- 1. 创建校验与初态（初始化不通知） ----------------------------------

    def test_01_create_validation_and_initial_state_silent(self) -> None:
        # 合约尚无应收：欠款 0，上限 80/下限 20 -> normal，零通知
        sub = alerting.create_subscription(
            self.conn, "S-NORMAL", "C1", "http://127.0.0.1:9090/cb", 80, 20
        )
        self.assertEqual(sub["state"], "normal")
        self.assertEqual(sub["status"], "active")
        self.assertEqual(sub["current_arrears"], 0)
        self.assertEqual(sub["notification_total"], 0)
        self.assertEqual(self.notifications("S-NORMAL"), [])

        # 先形成 100 欠款再建订阅：初态 alert，但同样不发通知
        self.close_with_receipt("C1", "r-init", 100)
        self.assertEqual(alerting.compute_contract_arrears(self.conn, "C1"), 100)
        sub2 = alerting.create_subscription(
            self.conn, "S-ALERT", "C1", "http://127.0.0.1:9090/cb2", 80, 20
        )
        self.assertEqual(sub2["state"], "alert")
        self.assertEqual(sub2["current_arrears"], 100)
        self.assertEqual(sub2["notification_total"], 0)
        self.assertEqual(self.notifications("S-ALERT"), [])

        # 重复订阅编号 -> 409
        with self.assertRaises(service.Conflict):
            alerting.create_subscription(
                self.conn, "S-NORMAL", "C1", "http://x/cb", 10, 0
            )
        # 阈值：上限必须严格大于下限
        for upper, lower in ((10, 10), (10, 11), (0, 0)):
            with self.assertRaises(service.BillingError):
                alerting.create_subscription(
                    self.conn, f"S-BAD-{upper}-{lower}", "C1",
                    "http://x/cb", upper, lower,
                )
        # 下限不可为负；类型必须是整数（拒绝浮点/布尔/字符串）
        for kw in (
            dict(upper_threshold=10, lower_threshold=-1),
            dict(upper_threshold=10.5, lower_threshold=0),
            dict(upper_threshold=True, lower_threshold=0),
            dict(upper_threshold="10", lower_threshold=0),
        ):
            with self.assertRaises(service.BillingError):
                alerting.create_subscription(
                    self.conn, "S-BAD-TYPE", "C1", "http://x/cb", **kw
                )
        # 地址与合约校验
        with self.assertRaises(service.BillingError):
            alerting.create_subscription(
                self.conn, "S-URL", "C1", "ftp://127.0.0.1/cb", 10, 0
            )
        with self.assertRaises(service.BillingError):
            alerting.create_subscription(
                self.conn, "S-URL2", "C1", "not-a-url", 10, 0
            )
        with self.assertRaises(service.NotFound):
            alerting.create_subscription(
                self.conn, "S-NO-CONTRACT", "NOPE", "http://x/cb", 10, 0
            )

    # -- 2. 边界跃迁、迟滞带、原因码与载荷 ----------------------------------

    def test_02_alert_recovery_boundaries_and_payload(self) -> None:
        alerting.create_subscription(
            self.conn, "S1", "C1", "http://recv/cb", upper_threshold=100,
            lower_threshold=20,
        )
        # 欠款恰好 100：>= 上限 -> alert（边界含等号），触发原因 month_closed
        self.close_with_receipt("C1", "r1", 100)
        ns = self.notifications("S1")
        self.assertEqual(len(ns), 1)
        n1 = ns[0]
        self.assertEqual(n1["type"], "alert")
        self.assertEqual(n1["sub_seq"], 1)
        self.assertEqual(n1["arrears_amount"], 100)
        self.assertEqual(n1["reason"], "month_closed")
        self.assertEqual(n1["trigger_ref"], "2026-12")
        self.assertTrue(n1["reason_desc"])
        self.assertRegex(n1["notification_id"], r"^NTF-\d{10}$")
        p = n1["payload"]
        for key, value in (
            ("notification_id", n1["notification_id"]),
            ("subscription_id", "S1"),
            ("contract_id", "C1"),
            ("type", "alert"),
            ("arrears_amount", 100),
            ("upper_threshold", 100),
            ("lower_threshold", 20),
            ("reason", "month_closed"),
            ("sequence", 1),
        ):
            self.assertEqual(p[key], value, key)
        # 载荷 JSON 与持久化字节一致（重试将原样重发）
        import json

        raw = self.conn.execute(
            "SELECT payload_json FROM alert_notification WHERE notification_id = ?",
            (n1["notification_id"],),
        ).fetchone()["payload_json"]
        self.assertEqual(json.loads(raw), p)
        self.assertEqual(json.dumps(p, ensure_ascii=False, separators=(",", ":")), raw)

        # 到账 99：核销 r1 99，欠款 1 <= 下限 20 -> recovery（边界含等号）
        remittance.register_arrival(self.conn, "C1", "B1", 99)
        ns = self.notifications("S1")
        self.assertEqual([n["type"] for n in ns], ["alert", "recovery"])
        n2 = ns[1]
        self.assertEqual(n2["sub_seq"], 2)
        self.assertEqual(n2["arrears_amount"], 1)
        self.assertEqual(n2["reason"], "remittance_arrival")
        self.assertEqual(n2["trigger_ref"], "B1")
        self.assertEqual(
            alerting.get_subscription(self.conn, "S1")["state"], "normal"
        )

        # 封账后迟到 100：新账项 r2=100，B1 已耗尽 -> 总欠款 101 -> 再告警
        late = service.book_usage(self.conn, "r2", "C1", "2026-12", 100)
        self.assertTrue(late["already_closed"])
        ns = self.notifications("S1")
        self.assertEqual([n["type"] for n in ns],
                         ["alert", "recovery", "alert"])
        self.assertEqual(ns[2]["reason"], "late_after_close")
        self.assertEqual(ns[2]["trigger_ref"], "r2")
        self.assertEqual(ns[2]["arrears_amount"], 101)

        # 到账 50：按顺序先补 r1 欠 1，再核 r2 49 -> 总欠款 51，
        # 落在 (20,100) 迟滞带内：状态仍 alert，不产生通知
        remittance.register_arrival(self.conn, "C1", "B2", 50)
        self.assertEqual(alerting.compute_contract_arrears(self.conn, "C1"), 51)
        self.assertEqual(len(self.notifications("S1")), 3)
        self.assertEqual(
            alerting.get_subscription(self.conn, "S1")["state"], "alert"
        )

        # 再到账 31：r2 剩余 51 被核 31 -> 欠款恰好 20 <= 下限 -> 恢复
        remittance.register_arrival(self.conn, "C1", "B3", 31)
        self.assertEqual(alerting.compute_contract_arrears(self.conn, "C1"), 20)
        ns = self.notifications("S1")
        self.assertEqual([n["type"] for n in ns],
                         ["alert", "recovery", "alert", "recovery"])
        self.assertEqual(ns[3]["arrears_amount"], 20)
        self.assert_invariants()

    # -- 3. 下限为 0：欠款归零才恢复 ----------------------------------------

    def test_03_lower_zero_recovers_only_at_zero(self) -> None:
        alerting.create_subscription(
            self.conn, "S0", "C1", "http://recv/cb", upper_threshold=10,
            lower_threshold=0,
        )
        self.close_with_receipt("C1", "r0", 10)
        self.assertEqual([n["type"] for n in self.notifications("S0")], ["alert"])
        remittance.register_arrival(self.conn, "C1", "B0a", 9)
        # 欠款 1 > 0：不满足 <= 0，仍告警态
        self.assertEqual(len(self.notifications("S0")), 1)
        self.assertEqual(
            alerting.get_subscription(self.conn, "S0")["state"], "alert"
        )
        remittance.register_arrival(self.conn, "C1", "B0b", 1)
        self.assertEqual(alerting.compute_contract_arrears(self.conn, "C1"), 0)
        self.assertEqual([n["type"] for n in self.notifications("S0")],
                         ["alert", "recovery"])
        self.assertEqual(self.notifications("S0")[1]["arrears_amount"], 0)

    # -- 4. 相邻两次提交快速跨两阈值：两条通知都保留 -------------------------

    def test_04_two_adjacent_commits_cross_both_thresholds(self) -> None:
        alerting.create_subscription(
            self.conn, "SFAST", "C1", "http://recv/cb", 100, 20
        )
        # 提交一：封账 150 元回执 -> 欠款 150，normal->alert
        self.close_with_receipt("C1", "r-big", 150)
        # 提交二：同一合约登记 150 汇款 -> 欠款 0，alert->recovery
        remittance.register_arrival(self.conn, "C1", "B-BIG", 150)

        ns = self.notifications("SFAST")
        self.assertEqual(
            [(n["sub_seq"], n["type"], n["arrears_amount"], n["reason"])
             for n in ns],
            [(1, "alert", 150, "month_closed"),
             (2, "recovery", 0, "remittance_arrival")],
        )
        # 稳定编号全局唯一且按产生顺序
        self.assertEqual(len({n["notification_id"] for n in ns}), 2)
        self.assertLess(ns[0]["seq"], ns[1]["seq"])

    # -- 5. 同一提交内先撤回再补核销：只看最终欠款 ---------------------------

    def test_05_withdraw_and_rewrite_in_one_commit_uses_final_arrears(self) -> None:
        # r1=100 封账；订阅在欠款 100 时建立 -> 初态 alert（静默）
        self.close_with_receipt("C1", "r1", 100)
        alerting.create_subscription(
            self.conn, "S-FINAL", "C1", "http://recv/cb", 50, 20
        )
        # M1=100 全额核销 r1 -> 欠款 0 -> recovery（唯一一条通知）
        remittance.register_arrival(self.conn, "C1", "M1", 100)
        self.assertEqual(
            [(n["type"], n["arrears_amount"]) for n in self.notifications("S-FINAL")],
            [("recovery", 0)],
        )
        # M2=100 到账但无欠款可核，成为未核销余额
        remittance.register_arrival(self.conn, "C1", "M2", 100)
        self.assertEqual(len(self.notifications("S-FINAL")), 1)

        # 一个冲回提交内：冲 M1 100 -> LIFO 撤回 r1 上的 100 核销；
        # 引擎随即用 M2 的 100 可用余额补核 r1。最终欠款仍为 0。
        rv = remittance.register_reversal(
            self.conn, "RV1", "M1", 100
        )
        self.assertEqual([e["entry_type"] for e in rv["withdrawals"]],
                         ["withdraw"])
        self.assertEqual(len(rv["new_writeoffs"]), 1)
        self.assertEqual(rv["new_writeoffs"][0]["remittance_serial"], "M2")
        self.assertEqual(alerting.compute_contract_arrears(self.conn, "C1"), 0)

        # 关键断言：中间态（撤回后欠款 100）没有触发 alert，最终态也没有新通知
        ns = self.notifications("S-FINAL")
        self.assertEqual(len(ns), 1)
        self.assertEqual(ns[0]["type"], "recovery")
        self.assertEqual(
            alerting.get_subscription(self.conn, "S-FINAL")["state"], "normal"
        )
        self.assert_invariants()

    # -- 6. 撤销回执触发恢复（原因码 receivable_cancelled） -----------------

    def test_06_receipt_cancel_triggers_recovery_with_reason(self) -> None:
        self.close_with_receipt("C1", "r1", 100)
        # 欠款 100 时建订阅 -> 初态 alert 静默
        alerting.create_subscription(
            self.conn, "S-CAN", "C1", "http://recv/cb", 50, 20
        )
        # 汇款 60：r1 核销 60，欠 40，仍在 alert 态（40 > 20）
        remittance.register_arrival(self.conn, "C1", "M", 60)
        self.assertEqual(alerting.compute_contract_arrears(self.conn, "C1"), 40)
        self.assertEqual(len(self.notifications("S-CAN")), 0)
        # 撤销 r1：账项撤销、60 核销全部退回；无其他活跃账项 -> 欠款 0 -> 恢复
        result = service.cancel_receipt(self.conn, "r1")
        self.assertEqual(result["reconciliation"]["withdrawn_amount"], 60)
        ns = self.notifications("S-CAN")
        self.assertEqual(len(ns), 1)
        self.assertEqual(ns[0]["type"], "recovery")
        self.assertEqual(ns[0]["reason"], "receivable_cancelled")
        self.assertEqual(ns[0]["trigger_ref"], "r1")
        self.assertEqual(ns[0]["arrears_amount"], 0)
        self.assert_invariants()

    # -- 7. 停用语义与重新启用 ----------------------------------------------

    def test_07_disable_stops_new_notifications_keeps_queue(self) -> None:
        alerting.create_subscription(
            self.conn, "S-OFF", "C1", "http://recv/cb", 100, 20
        )
        self.close_with_receipt("C1", "r1", 150)
        ns = self.notifications("S-OFF")
        self.assertEqual(len(ns), 1)  # alert 已落库（投递由 worker 负责）
        queued_id = ns[0]["notification_id"]
        queued_url = alerting.get_notification(self.conn, queued_id)["callback_url"]
        self.assertEqual(queued_url, "http://recv/cb")

        # 停用：幂等
        dto = alerting.disable_subscription(self.conn, "S-OFF")
        self.assertEqual(dto["status"], "disabled")
        self.assertIsNotNone(dto["disabled_at"])
        dto_again = alerting.disable_subscription(self.conn, "S-OFF")
        self.assertEqual(dto_again["status"], "disabled")

        # 停用后汇款 150 使欠款归零：评估跳过 -> 不产生 recovery
        remittance.register_arrival(self.conn, "C1", "B1", 150)
        ns = self.notifications("S-OFF")
        self.assertEqual(len(ns), 1)
        self.assertEqual(ns[0]["notification_id"], queued_id)

        # 停用不存在的订阅 -> 404
        with self.assertRaises(service.NotFound):
            alerting.disable_subscription(self.conn, "NO-SUB")

        # 重新启用：按当前欠款 0 重置为 normal，不发通知
        dto = alerting.enable_subscription(self.conn, "S-OFF")
        self.assertEqual(dto["status"], "active")
        self.assertEqual(dto["state"], "normal")
        self.assertEqual(len(self.notifications("S-OFF")), 1)

        # 封账后迟到 150（立即成账，无可用汇款）-> 重新产生 alert
        service.book_usage(self.conn, "r2", "C1", "2026-12", 150)
        ns = self.notifications("S-OFF")
        self.assertEqual([n["type"] for n in ns], ["alert", "alert"])
        self.assertEqual(ns[1]["sub_seq"], 2)
        self.assertEqual(ns[1]["reason"], "late_after_close")

    # -- 8. 同合约多订阅独立 ------------------------------------------------

    def test_08_multiple_subscriptions_independent(self) -> None:
        alerting.create_subscription(
            self.conn, "SA", "C1", "http://recv/a", 100, 20
        )
        alerting.create_subscription(
            self.conn, "SB", "C1", "http://recv/b", 50, 0
        )
        self.close_with_receipt("C1", "r1", 100)
        na = self.notifications("SA")
        nb = self.notifications("SB")
        self.assertEqual([(n["type"], n["arrears_amount"], n["callback_url"])
                          for n in na],
                         [("alert", 100, "http://recv/a")])
        self.assertEqual([(n["type"], n["arrears_amount"], n["callback_url"])
                          for n in nb],
                         [("alert", 100, "http://recv/b")])

        # 欠款降到 10：SA 满足 <=20 恢复；SB 下限 0 不恢复
        remittance.register_arrival(self.conn, "C1", "B1", 90)
        self.assertEqual(
            [(n["type"]) for n in self.notifications("SA")],
            ["alert", "recovery"],
        )
        self.assertEqual(
            [(n["type"]) for n in self.notifications("SB")],
            ["alert"],
        )
        self.assertEqual(
            alerting.get_subscription(self.conn, "SA")["state"], "normal"
        )
        self.assertEqual(
            alerting.get_subscription(self.conn, "SB")["state"], "alert"
        )
        # 列表过滤
        listed = alerting.list_subscriptions(self.conn, contract_id="C1")
        self.assertEqual({s["subscription_id"] for s in listed["subscriptions"]},
                         {"SA", "SB"})
        self.assertEqual(
            alerting.list_subscriptions(self.conn, status="disabled")["subscriptions"],
            [],
        )

    # -- 9. 无订阅合约的账务路径不受影响 ------------------------------------

    def test_09_contract_without_subscriptions_still_reconciles(self) -> None:
        # C2：low_price=10 high=30 quota=3；4 分钟 -> 3 低价*10 + 1 高价*30 = 60
        booked = service.book_usage(self.conn, "c2-r1", "C2", "2026-12", 4)
        self.assertEqual(booked["total_amount"], 60)
        service.close_month(self.conn, "C2", "2026-12")
        snap = remittance.get_reconciliation_snapshot(self.conn, "C2")
        self.assertEqual(snap["totals"]["receivable_face_active"], 60)
        self.assertEqual(snap["totals"]["receivable_outstanding"], 60)
        self.assertEqual(remittance.check_invariants(self.conn, "C2"), [])
        # 该合约没有任何订阅 -> 通知表为空，评估返回空且不报错
        self.assertEqual(
            alerting.evaluate_contract_tx(self.conn, "C2", "month_closed", "2026-12"),
            [],
        )

    # -- 10. 投递认领原语：跨连接互斥 + 租约过期回收 ------------------------

    def test_10_claim_mutex_and_stale_reclaim(self) -> None:
        alerting.create_subscription(
            self.conn, "S-CLAIM", "C1", "http://recv/cb", 10, 0
        )
        self.close_with_receipt("C1", "r1", 10)
        nid = self.notifications("S-CLAIM")[0]["notification_id"]

        w1 = alerting.AlertDeliveryWorker(
            self.db, poll_interval=999, retry_base_seconds=0.01,
            lock_stale_seconds=0.01, worker_id="worker-A",
        )
        w2 = alerting.AlertDeliveryWorker(
            self.db, poll_interval=999, retry_base_seconds=0.01,
            lock_stale_seconds=0.01, worker_id="worker-B",
        )
        conn1 = connect(self.db)
        conn2 = connect(self.db)
        try:
            now_iso = alerting._now()
            # 租约截止时刻在 30s 前：刚认领的锁远未过期
            fresh_cutoff = (
                alerting._now_dt() - timedelta(seconds=30)
            ).isoformat()
            self.assertTrue(w1._claim(conn1, nid, now_iso, fresh_cutoff))
            # 同一条队首在锁新鲜时不能被第二个投递者认领
            self.assertFalse(w2._claim(conn2, nid, now_iso, fresh_cutoff))
            row = conn1.execute(
                "SELECT locked_by, delivery_status, attempts FROM alert_notification"
                " WHERE notification_id=?", (nid,)
            ).fetchone()
            self.assertEqual(row["locked_by"], "worker-A")
            self.assertEqual(row["delivery_status"], "delivering")
            self.assertEqual(row["attempts"], 1)

            # 模拟持有者崩溃：把 locked_at 改到很久以前，租约过期后 w2 可接管
            old = "2000-01-01T00:00:00+00:00"
            conn1.execute(
                "UPDATE alert_notification SET locked_at=? WHERE notification_id=?",
                (old, nid),
            )
            # 截止时刻取当前：旧锁必然满足 locked_at < cutoff
            stale_cutoff = alerting._now_dt().isoformat()
            self.assertTrue(w2._claim(conn2, nid, now_iso, stale_cutoff))
            row = conn2.execute(
                "SELECT locked_by, attempts FROM alert_notification"
                " WHERE notification_id=?", (nid,)
            ).fetchone()
            self.assertEqual(row["locked_by"], "worker-B")
            self.assertEqual(row["attempts"], 2)
        finally:
            conn1.close()
            conn2.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
