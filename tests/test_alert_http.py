"""合约订阅欠款告警：真实 HTTP + 本地接收端的端到端与投递可靠性用例。

运行：python -m unittest tests.test_alert_http -v

验证（对应需求逐条）：
- 订阅/停用 HTTP 调用、参数与状态码；创建初态不通知；
- 封账/汇款/迟到(含批次后台结算) 等提交后产生 alert/recovery 回调，
  载荷含稳定编号、订阅/合约标识、类型、触发欠款与业务原因；
- 本地接收端对 500/超时/连接失败按间隔重试**同一编号同一内容**，
  接收方可去重；同一订阅严格 FIFO（前一条 2xx 后才发下一条）；
- 不同订阅投递互不阻塞；停用后不产生新通知、已入队通知仍投原地址；
- 服务重启、两个真实进程共用同一 SQLite 库时顺序与不丢通知；
- 全部账务路径后 remittance 不变量自检通过。
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from contextlib import contextmanager

from billing import remittance
from billing.httpapp import make_server
from billing.store import connect

from tests.alert_receiver import CallbackReceiver

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MONTH = "2026-12"
SIMPLE = dict(low_price=1, high_price=1, low_quota=0)
FAST_OPTS = dict(
    poll_interval=0.02,
    retry_base_seconds=0.05,
    retry_max_seconds=0.25,
    http_timeout_seconds=2.0,
    lock_stale_seconds=1.0,
)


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


def wait_health(port: int, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, _ = http_call(port, "GET", "/health")
            if status == 200:
                return
        except Exception as exc:  # 服务尚未起来
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"服务 {port} 未就绪: {last}")


def wait_notifications(
    port: int,
    sub_id: str,
    *,
    count: int = 1,
    status: str | None = "delivered",
    timeout: float = 12.0,
) -> list[dict]:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        status_code, body = http_call(
            port, "GET", f"/alert-notifications?subscription_id={sub_id}"
        )
        if status_code == 200:
            ns = body["notifications"]
            last = ns
            if len(ns) >= count and (
                status is None
                or all(n["delivery_status"] == status for n in ns[:count])
            ):
                return ns
        time.sleep(0.03)
    raise AssertionError(
        f"等待订阅 {sub_id} {count} 条 {status} 超时，最后: {last}"
    )


def wait_db_attempts(db: str, nid: str, min_attempts: int,
                     timeout: float = 12.0) -> dict:
    deadline = time.time() + timeout
    conn = connect(db)
    try:
        while time.time() < deadline:
            row = conn.execute(
                "SELECT attempts, last_error, delivery_status FROM alert_notification"
                " WHERE notification_id = ?",
                (nid,),
            ).fetchone()
            if row is not None and int(row["attempts"]) >= min_attempts:
                return dict(row)
            time.sleep(0.02)
        row = conn.execute(
            "SELECT attempts, last_error, delivery_status FROM alert_notification"
            " WHERE notification_id = ?",
            (nid,),
        ).fetchone()
        raise AssertionError(f"等待 {nid} 尝试 {min_attempts} 次超时，最后 {dict(row) if row else None}")
    finally:
        conn.close()


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


@contextmanager
def standalone_alert_server(db_path: str, opts: dict | None = None):
    server = make_server(
        db_path, "127.0.0.1", 0, alert_options=opts or FAST_OPTS
    )
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    wait_health(port)
    try:
        yield port
    finally:
        server.shutdown()
        server.server_close()  # 包装器会停止告警投递器与结算器
        thread.join(timeout=5)


class AlertHttpTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.TemporaryDirectory()
        cls.db = os.path.join(cls.tmp.name, "alert-http.db")
        cls.server = make_server(
            cls.db, "127.0.0.1", 0, alert_options=FAST_OPTS
        )
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(
            target=cls.server.serve_forever, daemon=True
        )
        cls.thread.start()
        wait_health(cls.port)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)
        cls.tmp.cleanup()

    def call(self, method: str, path: str, body=None):
        return http_call(self.port, method, path, body)

    def setUp(self) -> None:
        self.cid = f"A-{self._testMethodName}"
        status, body = self.call("POST", "/contracts", {
            "contract_id": self.cid, **SIMPLE,
        })
        self.assertEqual(status, 201, body)

    def assert_invariants(self, cid: str | None = None) -> None:
        conn = connect(self.db)
        try:
            problems = remittance.check_invariants(conn, cid or self.cid)
            self.assertEqual(problems, [], f"不变量被破坏: {problems}")
        finally:
            conn.close()

    def create_sub(self, recv: CallbackReceiver, sub_id: str,
                    upper: int, lower: int, cid: str | None = None) -> dict:
        status, body = self.call("POST", "/alert-subscriptions", {
            "subscription_id": sub_id,
            "contract_id": cid or self.cid,
            "callback_url": recv.url,
            "upper_threshold": upper,
            "lower_threshold": lower,
        })
        self.assertEqual(status, 201, body)
        return body

    def close_with_100(self, rid: str = "r1", minutes: int = 100) -> None:
        status, body = self.call("POST", "/usage-receipts", {
            "receipt_id": rid, "contract_id": self.cid,
            "usage_month": MONTH, "minutes": minutes,
        })
        self.assertEqual(status, 201, body)
        status, body = self.call("POST", "/months/close", {
            "contract_id": self.cid, "usage_month": MONTH,
        })
        self.assertEqual(status, 201, body)

    # -- 1. 全链路：建订阅初态静默 -> 告警 -> 恢复，顺序与载荷 --------------

    def test_01_end_to_end_alert_recovery_payload_and_order(self) -> None:
        with CallbackReceiver() as recv:
            sub_id = f"S1-{self._testMethodName}"
            sub = self.create_sub(recv, sub_id, upper=80, lower=20)
            self.assertEqual(sub["state"], "normal")
            self.assertEqual(sub["current_arrears"], 0)
            self.assertEqual(sub["notification_total"], 0)

            self.close_with_100(f"r1-{self._testMethodName}", 100)

            first = recv.wait_for_calls(1, timeout=10)[0]
            p = first["body"]
            self.assertEqual(p["type"], "alert")
            self.assertEqual(p["subscription_id"], sub_id)
            self.assertEqual(p["contract_id"], self.cid)
            self.assertEqual(p["arrears_amount"], 100)
            self.assertEqual(p["reason"], "month_closed")
            self.assertEqual(p["sequence"], 1)
            self.assertRegex(p["notification_id"], r"^NTF-\d{10}$")
            self.assertEqual(
                first["headers"].get("X-Alert-Notification-Id"),
                p["notification_id"],
            )
            ns = wait_notifications(self.port, sub_id, count=1)
            aid = ns[0]["notification_id"]
            self.assertEqual(ns[0]["delivery_status"], "delivered")

            status, body = self.call("POST", "/remittances", {
                "contract_id": self.cid,
                "bank_serial": f"B1-{self._testMethodName}",
                "amount": 100,
            })
            self.assertEqual(status, 201, body)

            calls = recv.wait_for_calls(2, timeout=10)
            p2 = calls[1]["body"]
            self.assertEqual(p2["type"], "recovery")
            self.assertEqual(p2["arrears_amount"], 0)
            self.assertEqual(p2["reason"], "remittance_arrival")
            self.assertEqual(p2["sequence"], 2)
            ns = wait_notifications(self.port, sub_id, count=2)
            self.assertEqual([n["delivery_status"] for n in ns],
                             ["delivered", "delivered"])
            self.assertEqual([n["notification_id"] for n in ns],
                             [aid, p2["notification_id"]])
            # 首次即 2xx：接收端恰好各收到一次，顺序与队列一致
            self.assertEqual(recv.notification_ids(),
                             [aid, p2["notification_id"]])

            status, sub_dto = self.call(
                "GET", f"/alert-subscriptions/{sub_id}"
            )
            self.assertEqual(status, 200)
            self.assertEqual(sub_dto["state"], "normal")
            self.assertEqual(sub_dto["notification_delivered"], 2)
            self.assert_invariants()

    # -- 2. 500 重试同一编号同一内容；FIFO：下一条必须等上条 2xx -----------

    def test_02_retry_same_id_and_bytes_then_strict_fifo(self) -> None:
        with CallbackReceiver() as recv:
            recv.set_global_failure(500)
            sub_id = f"S2-{self._testMethodName}"
            self.create_sub(recv, sub_id, upper=50, lower=10)
            self.close_with_100(f"r2-{self._testMethodName}", 100)

            ns = wait_notifications(self.port, sub_id, count=1, status=None)
            aid = ns[0]["notification_id"]
            recv.wait_for_id_attempts(aid, 2, timeout=10)
            wait_db_attempts(self.db, aid, 2)
            bodies = recv.raw_bodies_for(aid)
            self.assertGreaterEqual(len(bodies), 2)
            self.assertEqual(len(set(bodies)), 1)  # 同一内容逐字节重发

            row = self._db_row(aid)
            self.assertIn("HTTP 500", row["last_error"] or "")

            # 接收端恢复 2xx -> 同编号重试成功
            recv.set_global_failure(None)
            ns = wait_notifications(self.port, sub_id, count=1)
            self.assertEqual(ns[0]["notification_id"], aid)
            self.assertEqual(ns[0]["attempts"], len(recv.calls_for(aid)))
            bodies = recv.raw_bodies_for(aid)
            self.assertGreaterEqual(len(bodies), 3)
            self.assertEqual(len(set(bodies)), 1)

            # 此后才产生恢复通知；它只能在 alert 最终 2xx 之后被尝试
            status, _ = self.call("POST", "/remittances", {
                "contract_id": self.cid,
                "bank_serial": f"B2-{self._testMethodName}",
                "amount": 100,
            })
            self.assertEqual(status, 201)
            ns = wait_notifications(self.port, sub_id, count=2)
            rid = ns[1]["notification_id"]
            self.assertEqual(ns[1]["type"], "recovery")

            ids = recv.notification_ids()
            first_recovery = ids.index(rid)
            self.assertTrue(all(x == aid for x in ids[:first_recovery]))
            self.assertEqual(ids[first_recovery], rid)
            self.assertEqual(ids.count(rid), 1)  # 恢复首次即 2xx，无重试
            self.assert_invariants()

    def _db_row(self, nid: str) -> dict:
        conn = connect(self.db)
        try:
            return dict(
                conn.execute(
                    "SELECT * FROM alert_notification WHERE notification_id=?",
                    (nid,),
                ).fetchone()
            )
        finally:
            conn.close()

    # -- 3. 超时与连接失败都进入重试 ----------------------------------------

    def test_03_timeout_retries_with_same_payload(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "timeout.db")
            with CallbackReceiver() as recv:
                recv.set_global_delay(0.8)  # 超过客户端 0.2s 超时
                opts = dict(FAST_OPTS, http_timeout_seconds=0.2)
                with standalone_alert_server(db, opts) as port:
                    st, _ = http_call(port, "POST", "/contracts",
                                      {"contract_id": "CT", **SIMPLE})
                    self.assertEqual(st, 201)
                    st, sub = http_call(port, "POST", "/alert-subscriptions", {
                        "subscription_id": "S-TIMEOUT",
                        "contract_id": "CT",
                        "callback_url": recv.url,
                        "upper_threshold": 10, "lower_threshold": 0,
                    })
                    self.assertEqual(st, 201, sub)
                    st, _ = http_call(port, "POST", "/usage-receipts", {
                        "receipt_id": "r-t", "contract_id": "CT",
                        "usage_month": MONTH, "minutes": 10,
                    })
                    self.assertEqual(st, 201)
                    st, _ = http_call(port, "POST", "/months/close", {
                        "contract_id": "CT", "usage_month": MONTH,
                    })
                    self.assertEqual(st, 201)

                    ns = wait_notifications(
                        port, "S-TIMEOUT", count=1, status=None
                    )
                    nid = ns[0]["notification_id"]
                    row = wait_db_attempts(db, nid, 2)
                    self.assertIn("timed out", (row["last_error"] or "").lower())

                    recv.set_global_delay(None)
                    ns = wait_notifications(port, "S-TIMEOUT", count=1)
                    self.assertEqual(ns[0]["delivery_status"], "delivered")
                    bodies = recv.raw_bodies_for(nid)
                    self.assertGreaterEqual(len(bodies), 2)
                    self.assertEqual(len(set(bodies)), 1)

    def test_03b_accounting_continues_while_callback_waiting(self) -> None:
        # 接收端故意慢响应 1.2s（投递线程阻塞在 HTTP 等待上）；
        # 账务/健康请求走 ThreadingHTTPServer 的请求线程池，必须立即返回，
        # 证明回调等待不阻塞账务请求（其他订阅的并发投递另由 test_06 覆盖）。
        with tempfile.TemporaryDirectory() as td, CallbackReceiver() as recv:
            db = os.path.join(td, "concurrent.db")
            recv.set_global_delay(1.2)
            opts = dict(FAST_OPTS, http_timeout_seconds=5.0)
            with standalone_alert_server(db, opts) as port:
                st, _ = http_call(port, "POST", "/contracts",
                                  {"contract_id": "CC", **SIMPLE})
                self.assertEqual(st, 201)
                st, sub = http_call(port, "POST", "/alert-subscriptions", {
                    "subscription_id": "S-CONC", "contract_id": "CC",
                    "callback_url": recv.url,
                    "upper_threshold": 10, "lower_threshold": 0,
                })
                self.assertEqual(st, 201, sub)
                st, _ = http_call(port, "POST", "/usage-receipts", {
                    "receipt_id": "r-conc", "contract_id": "CC",
                    "usage_month": MONTH, "minutes": 10,
                })
                self.assertEqual(st, 201)
                st, _ = http_call(port, "POST", "/months/close", {
                    "contract_id": "CC", "usage_month": MONTH,
                })
                self.assertEqual(st, 201)
                recv.wait_for_calls(1, timeout=10)
                time.sleep(0.2)  # 等投递线程进入等待响应状态

                t0 = time.time()
                st, _ = http_call(port, "GET", "/health")
                elapsed = time.time() - t0
                self.assertEqual(st, 200)
                self.assertLess(elapsed, 2.0, f"健康检查被回调等待阻塞: {elapsed}s")

                t0 = time.time()
                st, body = http_call(port, "POST", "/contracts",
                                     {"contract_id": "CC2", **SIMPLE})
                elapsed = time.time() - t0
                self.assertEqual(st, 201, body)
                self.assertLess(elapsed, 2.0, f"账务请求被回调等待阻塞: {elapsed}s")

                # 慢回调最终 2xx 送达，队列收尾正常
                wait_notifications(port, "S-CONC", count=1, timeout=10)

    def test_04_connection_refused_retries(self) -> None:
        dead_port = free_port()  # 该端口无监听
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "refused.db")
            with standalone_alert_server(db, FAST_OPTS) as port:
                st, _ = http_call(port, "POST", "/contracts",
                                  {"contract_id": "CR", **SIMPLE})
                self.assertEqual(st, 201)
                st, sub = http_call(port, "POST", "/alert-subscriptions", {
                    "subscription_id": "S-REFUSED",
                    "contract_id": "CR",
                    "callback_url": f"http://127.0.0.1:{dead_port}/cb",
                    "upper_threshold": 10, "lower_threshold": 0,
                })
                self.assertEqual(st, 201, sub)
                st, _ = http_call(port, "POST", "/usage-receipts", {
                    "receipt_id": "r-c", "contract_id": "CR",
                    "usage_month": MONTH, "minutes": 10,
                })
                self.assertEqual(st, 201)
                st, _ = http_call(port, "POST", "/months/close", {
                    "contract_id": "CR", "usage_month": MONTH,
                })
                self.assertEqual(st, 201)
                ns = wait_notifications(
                    port, "S-REFUSED", count=1, status=None
                )
                nid = ns[0]["notification_id"]
                row = wait_db_attempts(db, nid, 2)
                self.assertIn("connection refused",
                              (row["last_error"] or "").lower())

    # -- 5. 停用：不再产生新通知；停用前通知仍送原地址 ---------------------

    def test_05_disable_stops_new_notifications_but_queued_still_delivered(self) -> None:
        with CallbackReceiver() as recv:
            recv.set_global_failure(500)
            sub_id = f"S5-{self._testMethodName}"
            self.create_sub(recv, sub_id, upper=100, lower=20)
            self.close_with_100(f"r5-{self._testMethodName}", 150)

            ns = wait_notifications(self.port, sub_id, count=1, status=None)
            aid = ns[0]["notification_id"]
            recv.wait_for_id_attempts(aid, 2, timeout=10)

            # HTTP 停用（路径形式）
            status, dto = self.call(
                "POST", f"/alert-subscriptions/{sub_id}/disable"
            )
            self.assertEqual(status, 200, dto)
            self.assertEqual(dto["status"], "disabled")
            self.assertIsNotNone(dto["disabled_at"])
            # 重复停用幂等
            status, dto2 = self.call(
                "POST", f"/alert-subscriptions/{sub_id}/disable"
            )
            self.assertEqual(status, 200)
            self.assertEqual(dto2["status"], "disabled")

            # 停用后汇款 150 使欠款归零：若仍启用会产生 recovery，现在必须没有
            status, _ = self.call("POST", "/remittances", {
                "contract_id": self.cid,
                "bank_serial": f"B5-{self._testMethodName}",
                "amount": 150,
            })
            self.assertEqual(status, 201)
            deadline = time.time() + 0.8
            while time.time() < deadline:
                ns = wait_notifications(
                    self.port, sub_id, count=1, status=None, timeout=2
                )
                self.assertEqual(len(ns), 1)
                time.sleep(0.1)

            # 接收端恢复：停用前已产生的 alert 仍投递到创建时的原地址
            recv.set_global_failure(None)
            ns = wait_notifications(self.port, sub_id, count=1)
            self.assertEqual(ns[0]["notification_id"], aid)
            self.assertEqual(ns[0]["callback_url"], recv.url)
            got = recv.wait_for_id(aid, timeout=10)
            self.assertEqual(got["body"]["arrears_amount"], 150)
            self.assertEqual(got["body"]["type"], "alert")
            # 接收端从未收到该订阅的第二条（recovery 被停用抑制）
            sub_calls = [
                c for c in recv.calls
                if c["body"].get("subscription_id") == sub_id
            ]
            self.assertTrue(sub_calls)
            self.assertTrue(all(c["notification_id"] == aid for c in sub_calls))

            # 别名停用入口 + 不存在订阅 404 + 缺字段 400
            sub2 = f"S5B-{self._testMethodName}"
            self.create_sub(recv, sub2, upper=10, lower=0)
            status, body = self.call(
                "POST", "/alert-subscriptions/disable",
                {"subscription_id": sub2},
            )
            self.assertEqual(status, 200, body)
            self.assertEqual(body["status"], "disabled")
            status, _ = self.call(
                "POST", "/alert-subscriptions/NO-SUCH/disable"
            )
            self.assertEqual(status, 404)
            status, body = self.call(
                "POST", "/alert-subscriptions/disable", {}
            )
            self.assertEqual(status, 400)
            self.assert_invariants()

    # -- 6. 不同订阅独立：一个接收端持续失败不阻塞另一个 --------------------

    def test_06_subscriptions_independent_delivery(self) -> None:
        with CallbackReceiver() as recv_a, CallbackReceiver() as recv_b:
            sa = f"SA-{self._testMethodName}"
            sb = f"SB-{self._testMethodName}"
            self.create_sub(recv_a, sa, upper=100, lower=20)
            self.create_sub(recv_b, sb, upper=50, lower=0)
            self.close_with_100(f"r6-{self._testMethodName}", 100)

            na = wait_notifications(self.port, sa, count=1)
            nb = wait_notifications(self.port, sb, count=1)
            self.assertEqual(na[0]["type"], "alert")
            self.assertEqual(nb[0]["type"], "alert")
            aid1, bid1 = na[0]["notification_id"], nb[0]["notification_id"]
            recv_a.wait_for_id(aid1)
            recv_b.wait_for_id(bid1)

            # A 的接收端开始持续 500；随后一笔汇款让两个订阅同时进入恢复
            recv_a.set_global_failure(500)
            status, _ = self.call("POST", "/remittances", {
                "contract_id": self.cid,
                "bank_serial": f"B6-{self._testMethodName}",
                "amount": 100,
            })
            self.assertEqual(status, 201)

            # B 的恢复通知应不受 A 故障影响，很快 2xx 送达
            nb2 = wait_notifications(self.port, sb, count=2)
            bid2 = nb2[1]["notification_id"]
            self.assertEqual(nb2[1]["type"], "recovery")
            recv_b.wait_for_id(bid2, timeout=10)
            self.assertEqual(recv_b.notification_ids(), [bid1, bid2])

            # A 的恢复仍在同一编号上重试（FIFO 队列里它是队首）
            na2 = wait_notifications(self.port, sa, count=2, status=None)
            aid2 = na2[1]["notification_id"]
            self.assertEqual(na2[1]["type"], "recovery")
            recv_a.wait_for_id_attempts(aid2, 2, timeout=10)
            self.assertGreaterEqual(self._db_row(aid2)["attempts"], 2)

            # A 恢复后即可送达，且 A 的 alert 早已 2xx（顺序未乱）
            recv_a.set_global_failure(None)
            wait_notifications(self.port, sa, count=2)
            a_ids = recv_a.notification_ids()
            self.assertEqual(a_ids[0], aid1)
            self.assertIn(aid2, a_ids)
            self.assert_invariants()

    # -- 7. 服务重启后队列与顺序保持，遗留通知被新进程接管送达 ---------------

    def test_07_restart_preserves_order_and_drains_queue(self) -> None:
        with tempfile.TemporaryDirectory() as td, CallbackReceiver() as recv:
            db = os.path.join(td, "restart-alert.db")
            recv.set_global_failure(500)
            sub_id = "S-RESTART"

            with standalone_alert_server(db) as port1:
                st, _ = http_call(port1, "POST", "/contracts",
                                   {"contract_id": "CRS", **SIMPLE})
                self.assertEqual(st, 201)
                st, _ = http_call(port1, "POST", "/alert-subscriptions", {
                    "subscription_id": sub_id,
                    "contract_id": "CRS",
                    "callback_url": recv.url,
                    "upper_threshold": 100, "lower_threshold": 20,
                })
                self.assertEqual(st, 201)
                st, _ = http_call(port1, "POST", "/usage-receipts", {
                    "receipt_id": "r-rs", "contract_id": "CRS",
                    "usage_month": MONTH, "minutes": 150,
                })
                self.assertEqual(st, 201)
                st, _ = http_call(port1, "POST", "/months/close", {
                    "contract_id": "CRS", "usage_month": MONTH,
                })
                self.assertEqual(st, 201)
                ns = wait_notifications(port1, sub_id, count=1, status=None)
                aid = ns[0]["notification_id"]
                recv.wait_for_id_attempts(aid, 2, timeout=10)

            # 旧服务已停（worker 一并停止）；新服务打开同一库
            with standalone_alert_server(db) as port2:
                wait_health(port2)
                # 故障仍在：新进程的投递器应继续重试同一编号
                time.sleep(0.3)
                row = self._db_row_with(db, aid)
                self.assertGreaterEqual(int(row["attempts"]), 2)

                recv.set_global_failure(None)
                ns = wait_notifications(port2, sub_id, count=1)
                self.assertEqual(ns[0]["notification_id"], aid)
                self.assertEqual(ns[0]["delivery_status"], "delivered")

                # 重启后继续产生恢复通知并按序送达
                st, _ = http_call(port2, "POST", "/remittances", {
                    "contract_id": "CRS", "bank_serial": "B-RS",
                    "amount": 150,
                })
                self.assertEqual(st, 201)
                ns = wait_notifications(port2, sub_id, count=2)
                bid = ns[1]["notification_id"]
                self.assertEqual(ns[1]["type"], "recovery")
                self.assertEqual(ns[1]["arrears_amount"], 0)

            ids = recv.notification_ids()
            self.assertIn(aid, ids)
            self.assertIn(bid, ids)
            # 恢复编号第一次出现必在所有 alert 尝试之后（FIFO 跨重启保持）
            self.assertLess(ids.index(aid), ids.index(bid))
            first_b = ids.index(bid)
            self.assertTrue(all(x == aid for x in ids[:first_b]))

            conn = connect(db)
            try:
                self.assertEqual(remittance.check_invariants(conn, "CRS"), [])
                statuses = [
                    dict(r) for r in conn.execute(
                        "SELECT notification_id, delivery_status FROM alert_notification"
                        " ORDER BY sub_seq"
                    )
                ]
                self.assertEqual(
                    [r["delivery_status"] for r in statuses],
                    ["delivered", "delivered"],
                )
            finally:
                conn.close()

    def _db_row_with(self, db: str, nid: str) -> dict:
        conn = connect(db)
        try:
            return dict(
                conn.execute(
                    "SELECT * FROM alert_notification WHERE notification_id=?",
                    (nid,),
                ).fetchone()
            )
        finally:
            conn.close()

    # -- 8. 两个真实进程共用数据库：顺序投递不破坏 --------------------------

    def test_08_two_processes_share_database_ordering(self) -> None:
        db = os.path.join(self.tmp.name, "multi-proc.db")
        p1, p2 = free_port(), free_port()
        env = dict(os.environ)
        env["PYTHONPATH"] = REPO_ROOT + os.pathsep + env.get("PYTHONPATH", "")
        env.update({
            "BILLING_ALERT_POLL": "0.02",
            "BILLING_ALERT_RETRY_BASE": "0.05",
            "BILLING_ALERT_RETRY_MAX": "0.25",
            "BILLING_ALERT_HTTP_TIMEOUT": "2",
            "BILLING_ALERT_LOCK_STALE": "1",
        })
        procs = []
        try:
            for port in (p1, p2):
                procs.append(subprocess.Popen(
                    [sys.executable, "-m", "billing.httpapp",
                     "--db", db, "--host", "127.0.0.1", "--port", str(port)],
                    cwd=REPO_ROOT, env=env,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                ))
            wait_health(p1, timeout=20)
            wait_health(p2, timeout=20)

            with CallbackReceiver() as recv:
                st, _ = http_call(p1, "POST", "/contracts",
                                  {"contract_id": "MP", **SIMPLE})
                self.assertEqual(st, 201)
                # 订阅经进程二创建；账务事件分别经两个进程提交
                st, sub = http_call(p2, "POST", "/alert-subscriptions", {
                    "subscription_id": "SUB-MP",
                    "contract_id": "MP",
                    "callback_url": recv.url,
                    "upper_threshold": 100, "lower_threshold": 20,
                })
                self.assertEqual(st, 201, sub)
                st, _ = http_call(p1, "POST", "/usage-receipts", {
                    "receipt_id": "mp-r1", "contract_id": "MP",
                    "usage_month": MONTH, "minutes": 150,
                })
                self.assertEqual(st, 201)
                st, _ = http_call(p1, "POST", "/months/close", {
                    "contract_id": "MP", "usage_month": MONTH,
                })
                self.assertEqual(st, 201)

                first = recv.wait_for_calls(1, timeout=15)[0]
                self.assertEqual(first["body"]["type"], "alert")
                self.assertEqual(first["body"]["arrears_amount"], 150)

                st, _ = http_call(p2, "POST", "/remittances", {
                    "contract_id": "MP", "bank_serial": "MP-B1", "amount": 150,
                })
                self.assertEqual(st, 201)
                calls = recv.wait_for_calls(2, timeout=15)
                self.assertEqual(
                    [(c["body"]["type"], c["body"]["arrears_amount"])
                     for c in calls],
                    [("alert", 150), ("recovery", 0)],
                )
                self.assertEqual(
                    [c["body"]["sequence"] for c in calls], [1, 2]
                )
                ns = wait_notifications(p2, "SUB-MP", count=2, timeout=15)
                self.assertEqual(
                    [n["delivery_status"] for n in ns],
                    ["delivered", "delivered"],
                )

            conn = connect(db)
            try:
                self.assertEqual(remittance.check_invariants(conn, "MP"), [])
            finally:
                conn.close()
        finally:
            for proc in procs:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            for proc in procs:
                if proc.stdout is not None:
                    proc.stdout.close()

    # -- 9. 派工后台结算的迟到用量同样触发（reason=late_after_close） --------

    def test_09_batch_settlement_late_usage_triggers_alert(self) -> None:
        with CallbackReceiver() as recv:
            cid = f"BATCH-{self._testMethodName}"
            st, _ = self.call("POST", "/contracts", {
                "contract_id": cid, "low_price": 1, "high_price": 1,
                "low_quota": 0,
            })
            self.assertEqual(st, 201)
            sub_id = f"S-BATCH-{self._testMethodName}"
            st, sub = self.call("POST", "/alert-subscriptions", {
                "subscription_id": sub_id,
                "contract_id": cid,
                "callback_url": recv.url,
                "upper_threshold": 50, "lower_threshold": 0,
            })
            self.assertEqual(st, 201, sub)
            # 先封一个空账月：之后派工结算的回执属于"封账后迟到"
            st, _ = self.call("POST", "/months/close", {
                "contract_id": cid, "usage_month": MONTH,
            })
            self.assertEqual(st, 201)
            batch_id = f"B-{self._testMethodName}"
            st, _ = self.call("POST", "/batches", {
                "batch_id": batch_id, "contract_id": cid,
                "usage_month": MONTH, "budget_cap": 1000,
            })
            self.assertEqual(st, 201)
            st, dp = self.call("POST", "/dispatches", {
                "batch_id": batch_id, "task_id": "t1",
                "request_no": "q1-" + self._testMethodName,
                "executor_id": "ex1", "minute_limit": 60,
                "lease_seconds": 3600,
            })
            self.assertEqual(st, 201, dp)
            dp_id = dp["dispatch_id"]
            st, report = self.call(
                "POST", f"/dispatches/{dp_id}/terminal-report",
                {"executor_id": "ex1", "minutes": 60, "result": "success"},
            )
            self.assertEqual(st, 202, report)

            call = recv.wait_for_calls(1, timeout=15)[0]
            p = call["body"]
            self.assertEqual(p["type"], "alert")
            self.assertEqual(p["arrears_amount"], 60)
            self.assertEqual(p["reason"], "late_after_close")

            # 等结算器结清，拿到确定性回执号，应与触发标识一致
            settled = None
            deadline = time.time() + 15
            while time.time() < deadline:
                st, detail = self.call("GET", f"/dispatches/{dp_id}")
                self.assertEqual(st, 200)
                if detail["terminal_report"]["status"] == "settled":
                    settled = detail
                    break
                time.sleep(0.05)
            self.assertIsNotNone(settled, "派工终报未结清")
            receipt_id = settled["terminal_report"]["receipt_id"]
            self.assertEqual(receipt_id, f"rcpt-{dp_id}")
            self.assertEqual(p["trigger_ref"], receipt_id)
            wait_notifications(self.port, sub_id, count=1, timeout=10)
            self.assert_invariants(cid)

    # -- 10. HTTP 参数/路由错误码与列表查询 ---------------------------------

    def test_10_http_validation_and_query_routes(self) -> None:
        with CallbackReceiver() as recv:
            # 缺字段
            st, body = self.call("POST", "/alert-subscriptions", {
                "subscription_id": "X", "contract_id": self.cid,
            })
            self.assertEqual(st, 400)
            # 阈值非法 / 类型非法 / 地址非法 / 合约不存在
            bad_bodies = [
                {"subscription_id": "B1", "contract_id": self.cid,
                 "callback_url": recv.url, "upper_threshold": 10,
                 "lower_threshold": 10},
                {"subscription_id": "B2", "contract_id": self.cid,
                 "callback_url": recv.url, "upper_threshold": 10,
                 "lower_threshold": -1},
                {"subscription_id": "B3", "contract_id": self.cid,
                 "callback_url": recv.url, "upper_threshold": 1.5,
                 "lower_threshold": 0},
                {"subscription_id": "B4", "contract_id": self.cid,
                 "callback_url": recv.url, "upper_threshold": True,
                 "lower_threshold": 0},
                {"subscription_id": "B5", "contract_id": self.cid,
                 "callback_url": "ftp://x/y", "upper_threshold": 10,
                 "lower_threshold": 0},
                {"subscription_id": "B6", "contract_id": "NO-CONTRACT",
                 "callback_url": recv.url, "upper_threshold": 10,
                 "lower_threshold": 0},
            ]
            for bad in bad_bodies:
                st, body = self.call("POST", "/alert-subscriptions", bad)
                self.assertIn(st, (400, 404), (bad["subscription_id"], st, body))
            self.assertEqual(
                self.call("POST", "/alert-subscriptions", bad_bodies[-1])[0], 404
            )

            sub_id = f"S10-{self._testMethodName}"
            st, created = self.call("POST", "/alert-subscriptions", {
                "subscription_id": sub_id, "contract_id": self.cid,
                "callback_url": recv.url, "upper_threshold": 10,
                "lower_threshold": 0,
            })
            self.assertEqual(st, 201, created)
            # 重复 -> 409
            st, body = self.call("POST", "/alert-subscriptions", {
                "subscription_id": sub_id, "contract_id": self.cid,
                "callback_url": recv.url, "upper_threshold": 10,
                "lower_threshold": 0,
            })
            self.assertEqual(st, 409, body)

            # 列表与详情
            st, listed = self.call(
                "GET", f"/alert-subscriptions?contract_id={self.cid}"
            )
            self.assertEqual(st, 200)
            ids = {s["subscription_id"] for s in listed["subscriptions"]}
            self.assertIn(sub_id, ids)
            st, detail = self.call("GET", f"/alert-subscriptions/{sub_id}")
            self.assertEqual(st, 200)
            self.assertEqual(detail["subscription_id"], sub_id)
            st, _ = self.call("GET", "/alert-subscriptions/NO-SUCH")
            self.assertEqual(st, 404)
            # /subscriptions 自然别名：建/查/停用
            alias_id = f"S10A-{self._testMethodName}"
            st, alias_created = self.call("POST", "/subscriptions", {
                "subscription_id": alias_id, "contract_id": self.cid,
                "callback_url": recv.url, "upper_threshold": 10,
                "lower_threshold": 0,
            })
            self.assertEqual(st, 201, alias_created)
            st, alias_list = self.call("GET", "/subscriptions")
            self.assertEqual(st, 200)
            self.assertIn(alias_id,
                          {s["subscription_id"] for s in alias_list["subscriptions"]})
            st, alias_detail = self.call("GET", f"/subscriptions/{alias_id}")
            self.assertEqual(st, 200)
            self.assertEqual(alias_detail["subscription_id"], alias_id)
            st, alias_disabled = self.call(
                "POST", f"/subscriptions/{alias_id}/disable"
            )
            self.assertEqual(st, 200, alias_disabled)
            self.assertEqual(alias_disabled["status"], "disabled")

            # 常见别名字段名也能建订阅（规范名仍优先）
            alt_id = f"S10B-{self._testMethodName}"
            st, alt = self.call("POST", "/alert-subscriptions", {
                "id": alt_id, "contract": self.cid,
                "webhook_url": recv.url,
                "upper_limit": 10, "lower_limit": 0,
            })
            self.assertEqual(st, 201, alt)
            self.assertEqual(alt["subscription_id"], alt_id)
            self.assertEqual(alt["callback_url"], recv.url)
            self.assertEqual(alt["upper_threshold"], 10)
            self.assertEqual(alt["lower_threshold"], 0)
            st, alt_off = self.call(
                "POST", "/alert-subscriptions/disable", {"id": alt_id}
            )
            self.assertEqual(st, 200, alt_off)
            self.assertEqual(alt_off["status"], "disabled")
            st, notifs = self.call(
                "GET", f"/alert-notifications?subscription_id={sub_id}"
            )
            self.assertEqual(st, 200)
            self.assertEqual(notifs["notifications"], [])
            # 未知 status 过滤 -> 400
            st, _ = self.call(
                "GET", f"/alert-subscriptions?status=bogus"
            )
            self.assertEqual(st, 400)


if __name__ == "__main__":
    unittest.main(verbosity=2)
