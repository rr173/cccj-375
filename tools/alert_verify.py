#!/usr/bin/env python3
"""欠款告警能力的可复跑端到端验证脚本（仅依赖标准库 + 本仓库 billing 包）。

它会：
  1. 在临时目录建库，在随机端口启动计费服务（告警投递线程用快速重试节奏）；
  2. 在随机端口启动本地 HTTP 接收端（可注入 500/延迟故障并记录全部回调）；
  3. 按真实 HTTP 调用走完整业务链路并逐条断言：
     - 建订阅初态不通知；封账/汇款触发 alert/recovery，载荷字段完整；
     - 500 后按间隔重试同一编号、同一内容，恢复 2xx 后才投下一条（FIFO）；
     - 停用后不再产生新通知，停用前已入队通知仍送达原地址；
     - 服务重启后队列顺序与已产生通知不丢、可继续投递；
     - 核销不变量恒等式成立。

运行（在仓库根目录或任意目录均可）：

    python3 tools/alert_verify.py

退出码 0 表示全部检查通过；非 0 表示有失败（输出中会标注 FAIL 与原因）。
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from billing import remittance  # noqa: E402
from billing.httpapp import make_server  # noqa: E402
from billing.store import connect  # noqa: E402
from tests.alert_receiver import CallbackReceiver  # noqa: E402

MONTH = "2026-12"
FAST_OPTS = dict(
    poll_interval=0.02,
    retry_base_seconds=0.05,
    retry_max_seconds=0.25,
    http_timeout_seconds=2.0,
    lock_stale_seconds=1.0,
)


class Checker:
    def __init__(self) -> None:
        self.failures: list[str] = []
        self.passes = 0

    def check(self, cond: bool, message: str) -> None:
        if cond:
            self.passes += 1
            print(f"  [PASS] {message}")
        else:
            self.failures.append(message)
            print(f"  [FAIL] {message}")

    def expect(self, value, expected, message: str) -> None:
        self.check(value == expected, f"{message}（期望 {expected!r}，实际 {value!r}）")


def http_call(port: int, method: str, path: str, body=None):
    url = f"http://127.0.0.1:{port}{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def wait_health(port: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if http_call(port, "GET", "/health")[0] == 200:
                return
        except Exception:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"billing service on {port} did not become healthy")


def wait_notifications(port: int, sub_id: str, count: int = 1,
                       status: str | None = "delivered", timeout: float = 15.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        code, body = http_call(
            port, "GET", f"/alert-notifications?subscription_id={sub_id}"
        )
        if code == 200:
            ns = body["notifications"]
            last = ns
            if len(ns) >= count and (
                status is None
                or all(n["delivery_status"] == status for n in ns[:count])
            ):
                return ns
        time.sleep(0.03)
    raise AssertionError(f"等待订阅 {sub_id} 通知超时: {last}")


def start_server(db: str):
    server = make_server(db, "127.0.0.1", 0, alert_options=FAST_OPTS)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    wait_health(port)
    return server, thread, port


def stop_server(server, thread) -> None:
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


def create_contract(port: int, cid: str) -> None:
    code, body = http_call(port, "POST", "/contracts", {
        "contract_id": cid, "low_price": 1, "high_price": 1, "low_quota": 0,
    })
    if code != 201:
        raise RuntimeError(f"建合约 {cid} 失败: {code} {body}")


def create_sub(port: int, recv: CallbackReceiver, sub_id: str, cid: str,
               upper: int, lower: int) -> dict:
    code, body = http_call(port, "POST", "/alert-subscriptions", {
        "subscription_id": sub_id, "contract_id": cid,
        "callback_url": recv.url,
        "upper_threshold": upper, "lower_threshold": lower,
    })
    if code != 201:
        raise RuntimeError(f"建订阅 {sub_id} 失败: {code} {body}")
    return body


def book_and_close(port: int, cid: str, rid: str, minutes: int) -> None:
    code, body = http_call(port, "POST", "/usage-receipts", {
        "receipt_id": rid, "contract_id": cid,
        "usage_month": MONTH, "minutes": minutes,
    })
    if code != 201:
        raise RuntimeError(f"回执 {rid} 失败: {code} {body}")
    code, body = http_call(port, "POST", "/months/close", {
        "contract_id": cid, "usage_month": MONTH,
    })
    if code != 201:
        raise RuntimeError(f"封账 {cid} 失败: {code} {body}")


def main() -> int:
    check = Checker()
    tmp = tempfile.TemporaryDirectory(prefix="alert-verify-")
    db = os.path.join(tmp.name, "verify.db")
    recv = CallbackReceiver().start()
    server, thread, port = start_server(db)
    try:
        print(f"[setup] billing http://127.0.0.1:{port} db={db}")
        print(f"[setup] receiver {recv.url}")

        # -- 场景 1：基础 alert/recovery 全链路与载荷 -----------------------
        print("\n== 场景 1：订阅初态静默 + 封账告警 + 汇款恢复 ==")
        cid, sub = "V-MAIN", "VERIFY-MAIN"
        create_contract(port, cid)
        dto = create_sub(port, recv, sub, cid, upper=80, lower=20)
        check.expect(dto["state"], "normal", "建订阅时欠款 0 -> 初态 normal")
        check.expect(dto["notification_total"], 0, "建订阅不产生通知")

        book_and_close(port, cid, "v-r1", 100)
        call = recv.wait_for_calls(1, timeout=15)[0]
        p = call["body"]
        check.expect(p["type"], "alert", "封账后欠款 100 >= 80 -> alert")
        check.expect(p["arrears_amount"], 100, "告警载荷欠款=100")
        check.expect(p["reason"], "month_closed", "业务原因=month_closed")
        check.expect(p["subscription_id"], sub, "载荷含订阅标识")
        check.expect(p["contract_id"], cid, "载荷含合约标识")
        check.check(isinstance(p["notification_id"], str)
                    and p["notification_id"].startswith("NTF-"),
                    f"稳定编号存在: {p['notification_id']}")
        aid = p["notification_id"]
        ns = wait_notifications(port, sub, count=1)
        check.expect(ns[0]["delivery_status"], "delivered", "alert 收到 2xx 后标记 delivered")

        code, _ = http_call(port, "POST", "/remittances", {
            "contract_id": cid, "bank_serial": "V-B1", "amount": 100,
        })
        check.expect(code, 201, "汇款登记 201")
        calls = recv.wait_for_calls(2, timeout=15)
        p2 = calls[1]["body"]
        check.expect(p2["type"], "recovery", "汇款核销后欠款 0 <= 20 -> recovery")
        check.expect(p2["arrears_amount"], 0, "恢复载荷欠款=0")
        check.expect(p2["reason"], "remittance_arrival", "恢复原因=remittance_arrival")
        ns = wait_notifications(port, sub, count=2)
        check.expect([n["delivery_status"] for n in ns],
                     ["delivered", "delivered"], "两条通知均 delivered")
        check.expect(recv.notification_ids(), [aid, p2["notification_id"]],
                     "首次投递全部 2xx，接收端顺序与队列一致且无重复")

        # -- 场景 2：500 重试同一编号/内容 + FIFO ---------------------------
        print("\n== 场景 2：非 2xx 间隔重试同一编号内容，且严格 FIFO ==")
        cid2, sub2 = "V-RETRY", "VERIFY-RETRY"
        create_contract(port, cid2)
        recv.set_global_failure(500)
        create_sub(port, recv, sub2, cid2, upper=50, lower=10)
        book_and_close(port, cid2, "v-r2", 100)
        ns = wait_notifications(port, sub2, count=1, status=None)
        rid = ns[0]["notification_id"]
        recv.wait_for_id_attempts(rid, 2, timeout=15)
        bodies = recv.raw_bodies_for(rid)
        check.check(len(bodies) >= 2 and len(set(bodies)) == 1,
                   f"500 重试 {len(bodies)} 次且请求体逐字节相同（同编号 {rid}）")
        row = connect(db).execute(
            "SELECT attempts, last_error FROM alert_notification"
            " WHERE notification_id=?", (rid,)
        ).fetchone()
        check.check(int(row["attempts"]) >= 2 and "HTTP 500" in (row["last_error"] or ""),
                    f"数据库记录重试次数与错误: attempts={row['attempts']}")

        recv.set_global_failure(None)
        wait_notifications(port, sub2, count=1)
        bodies = recv.raw_bodies_for(rid)
        check.check(len(set(bodies)) == 1 and len(bodies) >= 3,
                    "恢复 2xx 后同一编号内容仍一致，最终投递成功")

        code, _ = http_call(port, "POST", "/remittances", {
            "contract_id": cid2, "bank_serial": "V-B2", "amount": 100,
        })
        check.expect(code, 201, "重试场景汇款登记 201")
        ns = wait_notifications(port, sub2, count=2)
        rid2 = ns[1]["notification_id"]
        ids = recv.notification_ids()
        # 接收端是跨场景共享的，只看本订阅两个编号在调用流中的相对顺序：
        # 所有 alert(rid) 尝试必须都在 recovery(rid2) 首次出现之前。
        sub_stream = [x for x in ids if x in (rid, rid2)]
        first_recovery = sub_stream.index(rid2)
        check.check(all(x == rid for x in sub_stream[:first_recovery]),
                    "订阅内 FIFO：恢复通知只在 alert 全部重试/成功之后才发送")
        check.expect(sub_stream.count(rid2), 1, "恢复首次 2xx，无多余重试")

        # -- 场景 3：停用抑制新通知，已入队通知仍送达 -----------------------
        print("\n== 场景 3：HTTP 停用订阅后的语义 ==")
        cid3, sub3 = "V-OFF", "VERIFY-OFF"
        create_contract(port, cid3)
        recv.set_global_failure(500)
        create_sub(port, recv, sub3, cid3, upper=100, lower=20)
        book_and_close(port, cid3, "v-r3", 150)
        ns = wait_notifications(port, sub3, count=1, status=None)
        oid = ns[0]["notification_id"]
        recv.wait_for_id_attempts(oid, 2, timeout=15)

        code, dto = http_call(port, "POST", f"/alert-subscriptions/{sub3}/disable")
        check.expect(code, 200, "停用接口返回 200")
        check.expect(dto["status"], "disabled", "订阅状态=disabled")

        code, _ = http_call(port, "POST", "/remittances", {
            "contract_id": cid3, "bank_serial": "V-B3", "amount": 150,
        })
        check.expect(code, 201, "停用后继续发生账务提交（汇款 150 使欠款归零）")
        time.sleep(0.8)
        code, body = http_call(
            port, "GET", f"/alert-notifications?subscription_id={sub3}"
        )
        check.expect(len(body["notifications"]), 1,
                     "停用后不产生 recovery 新通知（仍只有停用前的 alert）")

        recv.set_global_failure(None)
        ns = wait_notifications(port, sub3, count=1)
        check.expect(ns[0]["delivery_status"], "delivered",
                     "停用前已产生的通知仍投送到原地址并收到 2xx")
        got = recv.wait_for_id(oid, timeout=15)
        check.expect(got["body"]["arrears_amount"], 150,
                     "旧通知内容保持触发时欠款 150 不变")

        # -- 场景 4：服务重启后顺序与队列保持 -------------------------------
        print("\n== 场景 4：重启服务进程后队列接管与顺序 ==")
        cid4, sub4 = "V-RS", "VERIFY-RESTART"
        create_contract(port, cid4)
        recv.set_global_failure(500)
        create_sub(port, recv, sub4, cid4, upper=10, lower=0)
        book_and_close(port, cid4, "v-r4", 10)
        ns = wait_notifications(port, sub4, count=1, status=None)
        rsid = ns[0]["notification_id"]
        recv.wait_for_id_attempts(rsid, 2, timeout=15)
        stop_server(server, thread)
        print("  [setup] 计费服务已停止，重新启动打开同一数据库")

        server, thread, port = start_server(db)
        time.sleep(0.3)  # 新投递器在故障模式下先接管重试
        recv.set_global_failure(None)
        ns = wait_notifications(port, sub4, count=1, timeout=15)
        check.expect(ns[0]["notification_id"], rsid, "重启后同一稳定编号被继续投递")
        check.expect(ns[0]["delivery_status"], "delivered", "重启后遗留通知最终 delivered")

        code, _ = http_call(port, "POST", "/remittances", {
            "contract_id": cid4, "bank_serial": "V-B4", "amount": 10,
        })
        check.expect(code, 201, "重启后汇款登记 201")
        ns = wait_notifications(port, sub4, count=2)
        rsid2 = ns[1]["notification_id"]
        check.expect(ns[1]["type"], "recovery", "重启后恢复通知正常产生")
        ids = recv.notification_ids()
        check.check(ids.index(rsid) < ids.index(rsid2),
                    "跨重启接收顺序仍为 alert 在前、recovery 在后")

        conn = connect(db)
        try:
            for cid in (cid, cid2, cid3, cid4):
                problems = remittance.check_invariants(conn, cid)
                check.expect(problems, [], f"合约 {cid} 核销不变量成立")
        finally:
            conn.close()

    finally:
        try:
            stop_server(server, thread)
        except Exception:
            pass
        recv.stop()
        tmp.cleanup()

    print(f"\n==== 检查通过 {check.passes} 项，失败 {len(check.failures)} 项 ====")
    if check.failures:
        for msg in check.failures:
            print(f"  - FAILED: {msg}")
        print("ALERT VERIFY: FAILED")
        return 1
    print("ALERT VERIFY: ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
