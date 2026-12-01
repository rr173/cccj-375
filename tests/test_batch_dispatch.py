"""按批次预算派工：服务层精规则可复跑用例。

运行：python -m unittest tests.test_batch_dispatch -v

覆盖：
- 预留按高价档计算且不占低价档、预算上限（含并发口径）；
- 请求号幂等（原样取回 / 改参数冲突）、同任务同时只有一个有效凭证；
- 成功终报结束任务、失败终报不结束；
- 到期换人重试，旧尝试预留保留；过期终报只结算不结束任务；
- 非零用量按现有计费规则入账，预留由实际金额替代；零用量无回执；
- 终报幂等与冲突、执行器鉴权、参数校验；
- 旧接口回执与退款不进批次预算；
- 处理中终报可在新连接（模拟进程重启）后续结且不重复收费。
"""
from __future__ import annotations

import os
import tempfile
import time
import unittest

from billing import batch_service as bs
from billing import service
from billing.store import connect, init_db

LOW = 10
HIGH = 30
QUOTA = 3
MONTH = "2026-12"
CONTRACT = "BC"
BATCH = "B1"
CAP = 1000


class BatchDispatchTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "batch.db")
        self.conn = connect(self.db)
        init_db(self.conn)
        service.create_contract(
            self.conn, CONTRACT, low_price=LOW, high_price=HIGH,
            low_quota=QUOTA,
        )
        bs.create_batch(self.conn, BATCH, CONTRACT, MONTH, CAP)

    def tearDown(self) -> None:
        self.conn.close()
        self.tmp.cleanup()

    def _settle(self) -> int:
        return bs.settle_processing_reports(self.conn)

    # -- 1. 预留口径与预算上限 --------------------------------------------

    def test_01_reservation_uses_high_price_and_cap_enforced(self) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "task1", "req1", "ex1", 5, 3600
        )
        # 预留 = 5 * max(10, 30) = 150
        self.assertEqual(d1["reserved_amount"], 150)
        self.assertTrue(d1["credential_valid"])
        self.assertTrue(d1["authorization_open"])
        self.assertFalse(d1["idempotent_replay"])

        batch = bs.get_batch(self.conn, BATCH)
        self.assertEqual(batch["confirmed_amount"], 0)
        self.assertEqual(batch["reserved_outstanding"], 150)
        self.assertEqual(batch["available_budget"], CAP - 150)

        # 预留不占用低价档位：派工阶段没有任何档位行被占用
        slots = service.get_slots(self.conn, CONTRACT, MONTH)
        self.assertEqual(slots["summary"]["occupied"], 0)
        self.assertEqual(slots["summary"]["pending_release"], 0)

        # 再申请 30 分钟 => 预留 900；150 + 900 = 1050 > 1000，拒绝
        with self.assertRaises(service.Conflict):
            bs.request_dispatch(
                self.conn, BATCH, "task2", "req2", "ex2", 30, 3600
            )
        # 28 分钟 => 840，合计 990，可以
        d2 = bs.request_dispatch(
            self.conn, BATCH, "task2", "req2", "ex2", 28, 3600
        )
        self.assertEqual(d2["reserved_amount"], 840)
        batch = bs.get_batch(self.conn, BATCH)
        self.assertEqual(batch["reserved_outstanding"], 990)
        self.assertEqual(batch["available_budget"], 10)

        # 零上限批次：任何派工都被拒绝
        bs.create_batch(self.conn, "B0", CONTRACT, MONTH, 0)
        with self.assertRaises(service.Conflict):
            bs.request_dispatch(
                self.conn, "B0", "t", "r", "ex", 1, 60
            )

        # 不存在的批次/合约
        with self.assertRaises(service.NotFound):
            bs.request_dispatch(
                self.conn, "NOPE", "t", "r", "ex", 1, 60
            )
        with self.assertRaises(service.NotFound):
            bs.create_batch(self.conn, "BX", "NOPE", MONTH, 10)

    # -- 2. 请求号幂等与单有效凭证 ----------------------------------------

    def test_02_request_idempotency_and_single_active_credential(self) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskA", "rq1", "ex1", 4, 3600
        )
        # 原样重发：取回同一凭证
        again = bs.request_dispatch(
            self.conn, BATCH, "taskA", "rq1", "ex1", 4, 3600
        )
        self.assertTrue(again["idempotent_replay"])
        self.assertEqual(again["dispatch_id"], d1["dispatch_id"])
        self.assertEqual(again["reserved_amount"], d1["reserved_amount"])
        # 重发不会多放预算
        batch = bs.get_batch(self.conn, BATCH)
        self.assertEqual(batch["reserved_outstanding"], 120)

        # 改参数重用请求号 => 冲突（逐个字段验证）
        for kwargs in (
            dict(batch_id=BATCH, task_id="taskA", request_no="rq1",
                 executor_id="ex2", minute_limit=4, lease_seconds=3600),
            dict(batch_id=BATCH, task_id="taskB", request_no="rq1",
                 executor_id="ex1", minute_limit=4, lease_seconds=3600),
            dict(batch_id=BATCH, task_id="taskA", request_no="rq1",
                 executor_id="ex1", minute_limit=5, lease_seconds=3600),
            dict(batch_id=BATCH, task_id="taskA", request_no="rq1",
                 executor_id="ex1", minute_limit=4, lease_seconds=60),
        ):
            with self.assertRaises(service.Conflict):
                bs.request_dispatch(self.conn, **kwargs)

        # 同任务存在有效凭证时，新请求号也不能派工
        with self.assertRaises(service.Conflict):
            bs.request_dispatch(
                self.conn, BATCH, "taskA", "rq2", "ex9", 1, 600
            )

        # 不同任务互不影响
        other = bs.request_dispatch(
            self.conn, BATCH, "taskC", "rq3", "ex3", 1, 600
        )
        self.assertEqual(other["reserved_amount"], 30)

    # -- 3. 成功终报结束任务（含零用量） ----------------------------------

    def test_03_success_report_ends_task_zero_usage_no_receipt(self) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskS", "r1", "ex1", 5, 3600
        )
        report = bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 0, "success"
        )
        # 零用量当场结清，金额 0，无回执
        self.assertEqual(report["status"], "settled")
        self.assertEqual(report["settled_amount"], 0)
        self.assertIsNone(report["receipt_id"])
        self.assertTrue(report["accepted_when_valid"])

        # 终报受理即停止授权
        d1_after = bs.get_dispatch(self.conn, d1["dispatch_id"])
        self.assertEqual(d1_after["dispatch_status"], "reported")
        self.assertFalse(d1_after["credential_valid"])
        self.assertFalse(d1_after["authorization_open"])

        task = bs.get_task(self.conn, BATCH, "taskS")
        self.assertEqual(task["status"], "succeeded")
        self.assertEqual(task["succeeded_dispatch_id"], d1["dispatch_id"])

        # 任务结束后不得再派工
        with self.assertRaises(service.Conflict):
            bs.request_dispatch(
                self.conn, BATCH, "taskS", "r2", "ex2", 1, 600
            )

        batch = bs.get_batch(self.conn, BATCH)
        self.assertEqual(batch["confirmed_amount"], 0)
        self.assertEqual(batch["reserved_outstanding"], 0)
        self.assertEqual(batch["available_budget"], CAP)

    # -- 4. 失败终报不结束任务，可再次派工 --------------------------------

    def test_04_failure_report_keeps_task_running(self) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskF", "r1", "ex1", 3, 3600
        )
        report = bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 2, "failure"
        )
        self.assertEqual(report["status"], "processing")
        self._settle()

        task = bs.get_task(self.conn, BATCH, "taskF")
        self.assertEqual(task["status"], "running")
        self.assertIsNone(task["succeeded_dispatch_id"])

        # 授权已停止，可以立即换人重试（同任务新凭证）
        d2 = bs.request_dispatch(
            self.conn, BATCH, "taskF", "r2", "ex2", 3, 3600
        )
        self.assertNotEqual(d2["dispatch_id"], d1["dispatch_id"])
        self.assertTrue(d2["credential_valid"])

    # -- 5. 到期换人重试：旧预留保留，过期终报不结束任务 ------------------

    def test_05_expired_lease_retry_keeps_old_reservation(self) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskX", "r1", "ex1", 4, 1
        )
        self.assertEqual(d1["reserved_amount"], 120)
        time.sleep(1.1)
        # 凭证实时判定为过期
        self.assertFalse(
            bs.get_dispatch(self.conn, d1["dispatch_id"])["credential_valid"]
        )

        # 旧执行器失联，换人重试；旧尝试预留仍在，新预留也须通过预算检查
        d2 = bs.request_dispatch(
            self.conn, BATCH, "taskX", "r2", "ex2", 2, 3600
        )
        batch = bs.get_batch(self.conn, BATCH)
        self.assertEqual(batch["reserved_outstanding"], 120 + 60)

        # 旧执行器迟到的终报：过期凭证，只结算，不能结束任务
        late = bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 3, "success"
        )
        self.assertFalse(late["accepted_when_valid"])
        self.assertEqual(late["status"], "processing")
        self._settle()
        late = bs.get_dispatch(
            self.conn, d1["dispatch_id"]
        )["terminal_report"]
        self.assertEqual(late["status"], "settled")

        task = bs.get_task(self.conn, BATCH, "taskX")
        self.assertEqual(task["status"], "running")  # 过期成功不结束任务
        # 接手者的凭证不受影响
        self.assertTrue(
            bs.get_dispatch(self.conn, d2["dispatch_id"])["credential_valid"]
        )

        # 接手者在有效期内成功 => 任务结束
        ok = bs.submit_terminal_report(
            self.conn, d2["dispatch_id"], "ex2", 1, "success"
        )
        self.assertTrue(ok["accepted_when_valid"])
        self._settle()
        task = bs.get_task(self.conn, BATCH, "taskX")
        self.assertEqual(task["status"], "succeeded")
        self.assertEqual(task["succeeded_dispatch_id"], d2["dispatch_id"])

    # -- 6. 非零用量入账：现有计费规则、预留由实际金额替代 ----------------

    def test_06_settlement_books_under_existing_rules_and_replaces_reserve(
        self,
    ) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskM", "r1", "ex1", 5, 3600
        )
        self.assertEqual(d1["reserved_amount"], 150)

        report = bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 4, "success"
        )
        self.assertEqual(report["status"], "processing")
        self.assertIsNone(report["receipt_id"])

        # 处理中：预留仍按 150 冻结
        batch = bs.get_batch(self.conn, BATCH)
        self.assertEqual(batch["reserved_outstanding"], 150)
        self.assertEqual(batch["confirmed_amount"], 0)

        n = self._settle()
        self.assertEqual(n, 1)
        # 重复结算为零操作，不会重复收费
        self.assertEqual(self._settle(), 0)

        settled = bs.get_dispatch(
            self.conn, d1["dispatch_id"]
        )["terminal_report"]
        self.assertEqual(settled["status"], "settled")
        # 真正入账按现有规则：3 低价 *10 + 1 高价 *30 = 60
        self.assertEqual(settled["settled_amount"], 60)
        receipt_id = settled["receipt_id"]
        self.assertEqual(receipt_id, f"rcpt-{d1['dispatch_id']}")
        receipt = next(
            r for r in service.list_receipts(self.conn, CONTRACT, MONTH)
            if r["receipt_id"] == receipt_id
        )
        self.assertEqual(receipt["total_amount"], 60)
        self.assertEqual(receipt["low_allocated"], 3)
        self.assertEqual(receipt["high_allocated"], 1)

        # 预算口径：预留 150 被实际金额 60 替代
        batch = bs.get_batch(self.conn, BATCH)
        self.assertEqual(batch["confirmed_amount"], 60)
        self.assertEqual(batch["reserved_outstanding"], 0)
        self.assertEqual(batch["available_budget"], CAP - 60)

        # 应付口径与旧接口完全一致
        payable = service.get_current_payable(self.conn, CONTRACT, MONTH)
        self.assertEqual(payable["payable_amount"], 60)

    # -- 7. 终报幂等、冲突与鉴权、参数校验 --------------------------------

    def test_07_report_idempotency_conflict_and_validation(self) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskV", "r1", "ex1", 3, 3600
        )
        first = bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 2, "failure"
        )
        # 原样重发：返回同一进度（仍 processing）
        again = bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 2, "failure"
        )
        self.assertEqual(again["status"], first["status"])
        self._settle()
        # 结清后原样重发：返回同一结算结果（2 低价分钟 = 20）
        again2 = bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 2, "failure"
        )
        self.assertEqual(again2["status"], "settled")
        self.assertEqual(again2["settled_amount"], 20)
        self.assertEqual(again2["receipt_id"], f"rcpt-{d1['dispatch_id']}")

        # 内容冲突 => 409
        with self.assertRaises(service.Conflict):
            bs.submit_terminal_report(
                self.conn, d1["dispatch_id"], "ex1", 1, "failure"
            )
        with self.assertRaises(service.Conflict):
            bs.submit_terminal_report(
                self.conn, d1["dispatch_id"], "ex1", 2, "success"
            )

        # 非授权执行器 => 403
        with self.assertRaises(service.Forbidden):
            bs.submit_terminal_report(
                self.conn, d1["dispatch_id"], "intruder", 2, "failure"
            )
        # 用量超过获准分钟 => 400
        d2 = bs.request_dispatch(
            self.conn, BATCH, "taskV", "r2", "ex2", 2, 3600
        )
        with self.assertRaises(service.BillingError):
            bs.submit_terminal_report(
                self.conn, d2["dispatch_id"], "ex2", 3, "success"
            )
        # 负用量 / 非法结果
        with self.assertRaises(service.BillingError):
            bs.submit_terminal_report(
                self.conn, d2["dispatch_id"], "ex2", -1, "success"
            )
        with self.assertRaises(service.BillingError):
            bs.submit_terminal_report(
                self.conn, d2["dispatch_id"], "ex2", 1, "maybe"
            )
        # 未知凭证 => 404
        with self.assertRaises(service.NotFound):
            bs.submit_terminal_report(
                self.conn, "dp-nope", "ex2", 1, "success"
            )

    # -- 8. 旧接口回执与退款不进批次预算 ----------------------------------

    def test_08_legacy_receipts_and_refunds_excluded_from_batch_budget(
        self,
    ) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskL", "r1", "ex1", 2, 3600
        )
        bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 1, "success"
        )
        self._settle()
        # 批次确认 1 低价分钟 = 10
        self.assertEqual(bs.get_batch(self.conn, BATCH)["confirmed_amount"], 10)

        # 旧接口直接提交的回执不计入批次预算
        service.book_usage(self.conn, "legacy-1", CONTRACT, MONTH, 5)
        batch = bs.get_batch(self.conn, BATCH)
        self.assertEqual(batch["confirmed_amount"], 10)
        self.assertEqual(batch["reserved_outstanding"], 0)

        # 封账后撤销批次回执（走模拟退款）：批次确认金额不改变
        service.close_month(self.conn, CONTRACT, MONTH)
        receipt_id = f"rcpt-{d1['dispatch_id']}"
        cancel = service.cancel_receipt(self.conn, receipt_id)
        self.assertEqual(cancel["cancel_kind"], "deducted")
        self.assertEqual(
            bs.get_batch(self.conn, BATCH)["confirmed_amount"], 10
        )
        # 退款到账后仍不变
        service.register_refund_arrival(
            self.conn, "ar1", cancel["refund_draft_id"], [1]
        )
        self.assertEqual(
            bs.get_batch(self.conn, BATCH)["confirmed_amount"], 10
        )

    # -- 9. 进程重启后续结：已受理终报不丢、不重复收费 --------------------

    def test_09_processing_survives_restart_and_settles_once(self) -> None:
        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskR", "r1", "ex1", 2, 3600
        )
        bs.submit_terminal_report(
            self.conn, d1["dispatch_id"], "ex1", 2, "success"
        )
        # 不结算，直接关闭连接，模拟进程退出
        self.conn.close()

        # 新连接 = 进程重启：终报仍在且为 processing
        conn2 = connect(self.db)
        try:
            report = bs.get_dispatch(
                conn2, d1["dispatch_id"]
            )["terminal_report"]
            self.assertEqual(report["status"], "processing")
            self.assertEqual(bs.settle_processing_reports(conn2), 1)
            report = bs.get_dispatch(
                conn2, d1["dispatch_id"]
            )["terminal_report"]
            self.assertEqual(report["status"], "settled")
            self.assertEqual(report["settled_amount"], 20)  # 2*10 低价
            # 再开一个连接重复续结：零操作，回执只有一张
            conn3 = connect(self.db)
            try:
                self.assertEqual(bs.settle_processing_reports(conn3), 0)
            finally:
                conn3.close()
            receipts = [
                r["receipt_id"]
                for r in service.list_receipts(conn2, CONTRACT, MONTH)
            ]
            self.assertEqual(
                receipts.count(f"rcpt-{d1['dispatch_id']}"), 1
            )
            # 任务结束事实同样持久
            self.assertEqual(
                bs.get_task(conn2, BATCH, "taskR")["status"], "succeeded"
            )
        finally:
            conn2.close()

    # -- 10. 派工参数校验 --------------------------------------------------

    def test_10_dispatch_validation(self) -> None:
        ok = dict(
            batch_id=BATCH, task_id="t", request_no="r", executor_id="e",
            minute_limit=1, lease_seconds=60,
        )
        for bad_field, bad_value in (
            ("minute_limit", 0),
            ("minute_limit", -3),
            ("minute_limit", True),
            ("lease_seconds", 0),
            ("executor_id", ""),
        ):
            kwargs = dict(ok, **{bad_field: bad_value})
            with self.assertRaises(service.BillingError):
                bs.request_dispatch(self.conn, **kwargs)
        with self.assertRaises(service.BillingError):
            bs.create_batch(self.conn, "BBAD", CONTRACT, "2026/12", 10)
        with self.assertRaises(service.BillingError):
            bs.create_batch(self.conn, "BBAD", CONTRACT, MONTH, -1)
        with self.assertRaises(service.Conflict):
            bs.create_batch(self.conn, BATCH, CONTRACT, MONTH, 10)

    # -- 11. 并发终报：每次尝试只受理一份，终报表至多一行 -----------------

    def test_11_concurrent_terminal_reports_only_one_accepted(self) -> None:
        from concurrent.futures import ThreadPoolExecutor

        d1 = bs.request_dispatch(
            self.conn, BATCH, "taskC", "r1", "ex1", 5, 3600
        )
        dp_id = d1["dispatch_id"]
        self.conn.close()  # 强制每个线程使用独立连接

        def submit(i: int):
            conn = connect(self.db)
            try:
                return bs.submit_terminal_report(
                    conn, dp_id, "ex1", i + 1,
                    "success" if i == 0 else "failure",
                )
            except Exception as exc:  # noqa: BLE001 - 并发下分类计数
                return type(exc).__name__
            finally:
                conn.close()

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(submit, range(5)))
        accepted = [r for r in results if isinstance(r, dict)]
        self.assertEqual(len(accepted), 1)
        self.assertEqual(
            sum(1 for r in results if r == "Conflict"), 4
        )

        conn = connect(self.db)
        try:
            count = conn.execute(
                "SELECT COUNT(*) AS c FROM terminal_report"
                " WHERE dispatch_id = ?",
                (dp_id,),
            ).fetchone()["c"]
            self.assertEqual(count, 1)
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
