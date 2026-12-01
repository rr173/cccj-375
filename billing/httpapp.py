"""计费服务 HTTP 接口（标准库实现，无第三方依赖）。

路由：
  POST /contracts
  POST /usage-receipts
  POST /receipts/{id}/cancel
  POST /refund-arrivals
  POST /months/close
  GET  /slots?contract_id=&usage_month=
  GET  /payable?contract_id=&usage_month=
  GET  /refunds/pending?contract_id=
  GET  /bills?contract_id=&usage_month=
  GET  /receipts?contract_id=&usage_month=

对公汇款核销（新增，旧接口全部保留）：
  POST /remittances            登记银行到账 {contract_id, bank_serial, amount}
  POST /remittance-arrivals    同上（别名）
  POST /remittance-reversals   登记银行冲回 {bank_serial, original_serial, amount}
  POST /remittance-reversal    同上（别名）
  GET  /remittances?contract_id=   每笔汇款实收净额/未核销余额/当前去向
  GET  /receivables?contract_id=   每笔账项欠款与当前资金来源
  GET  /recon-entries?contract_id= 逐笔核销/撤回台账（金额/原汇款/账项/原因）
  GET  /recon-ledger?contract_id=  台账别名
  GET  /reconciliation?contract_id= 上述三份数据的一致快照与合计恒等式

按批次预算派工（新增，旧接口全部保留）：
  POST /batches
  GET  /batches
  GET  /batches/{id}
  GET  /tasks?batch_id=&task_id=
  POST /dispatches
  GET  /dispatches/{id}
  POST /dispatches/{id}/terminal-report
  GET  /health
"""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from . import batch_service, remittance, service
from .store import connect, init_db


class BillingHandler(BaseHTTPRequestHandler):
    db_path = ""  # 由 main 注入

    def log_message(self, fmt: str, *args) -> None:  # 静音默认日志
        return

    # -- 工具 -------------------------------------------------------------

    def _conn(self):
        return connect(self.db_path)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            body = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise service.BillingError("JSON 解析失败") from exc
        if not isinstance(body, dict):
            raise service.BillingError("请求体必须为 JSON 对象")
        return body

    def _send(self, status: int, payload) -> None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _query(self) -> dict[str, str]:
        q = parse_qs(urlparse(self.path).query)
        return {k: v[0] for k, v in q.items()}

    def _require(self, body: dict, *keys: str):
        out = []
        for key in keys:
            if key not in body:
                raise service.BillingError(f"缺少必填字段: {key}")
            out.append(body[key])
        return out

    def _strict_int(self, value, field: str) -> int:
        # JSON 布尔也是 int 子类，且禁止小数被静默截断
        if isinstance(value, bool) or not isinstance(value, int):
            raise service.BillingError(f"{field} 必须为整数")
        return value

    # -- 路由 -------------------------------------------------------------

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        try:
            with self._conn() as conn:
                if path == "/health":
                    self._send(200, {"status": "ok"})
                elif path == "/slots":
                    q = self._query()
                    self._send(
                        200,
                        service.get_slots(conn, q["contract_id"], q["usage_month"]),
                    )
                elif path == "/payable":
                    q = self._query()
                    self._send(
                        200,
                        service.get_current_payable(
                            conn, q["contract_id"], q["usage_month"]
                        ),
                    )
                elif path == "/refunds/pending":
                    q = self._query()
                    self._send(
                        200,
                        {
                            "drafts": service.list_pending_refunds(
                                conn, q.get("contract_id")
                            )
                        },
                    )
                elif path == "/bills":
                    q = self._query()
                    self._send(
                        200,
                        {
                            "bills": service.list_bills(
                                conn,
                                q["contract_id"],
                                q.get("usage_month"),
                            )
                        },
                    )
                elif path == "/receipts":
                    q = self._query()
                    self._send(
                        200,
                        {
                            "receipts": service.list_receipts(
                                conn,
                                q["contract_id"],
                                q.get("usage_month"),
                            )
                        },
                    )
                elif path == "/remittances":
                    q = self._query()
                    cid = q.get("contract_id")
                    if not cid:
                        raise service.BillingError("缺少必填字段: contract_id")
                    self._send(
                        200,
                        {"remittances": remittance.get_remittances(conn, cid)},
                    )
                elif path == "/receivables" or path == "/receivable-items":
                    q = self._query()
                    cid = q.get("contract_id")
                    if not cid:
                        raise service.BillingError("缺少必填字段: contract_id")
                    self._send(
                        200,
                        {"receivables": remittance.get_receivables(conn, cid)},
                    )
                elif path in (
                    "/recon-entries", "/recon-ledger", "/remittance-ledger",
                    "/write-offs", "/writeoffs",
                ):
                    q = self._query()
                    self._send(
                        200,
                        {
                            "entries": remittance.list_ledger_entries(
                                conn, q.get("contract_id")
                            )
                        },
                    )
                elif path in ("/reconciliation", "/reconciliations"):
                    q = self._query()
                    cid = q.get("contract_id")
                    if not cid:
                        raise service.BillingError("缺少必填字段: contract_id")
                    self._send(
                        200,
                        remittance.get_reconciliation_snapshot(conn, cid),
                    )
                elif path == "/batches":
                    self._send(200, batch_service.list_batches(conn))
                elif path.startswith("/batches/"):
                    batch_id = path.split("/")[2]
                    self._send(
                        200, batch_service.get_batch(conn, batch_id)
                    )
                elif path == "/tasks":
                    q = self._query()
                    self._send(
                        200,
                        batch_service.get_task(
                            conn, q["batch_id"], q["task_id"]
                        ),
                    )
                elif path.startswith("/dispatches/"):
                    parts = path.split("/")
                    # /dispatches/{id} 与 /dispatches/{id}/... 均非 GET 终报入口
                    if len(parts) == 3:
                        self._send(
                            200, batch_service.get_dispatch(conn, parts[2])
                        )
                    else:
                        self._send(404, {"error": "not found", "path": path})
                else:
                    self._send(404, {"error": "not found", "path": path})
        except service.BillingError as exc:
            self._send(exc.status, {"error": str(exc)})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/") or "/"
        try:
            body = self._read_json()
            with self._conn() as conn:
                if path == "/contracts":
                    contract_id, low_price, high_price, low_quota = self._require(
                        body, "contract_id", "low_price", "high_price", "low_quota"
                    )
                    self._send(
                        201,
                        service.create_contract(
                            conn,
                            contract_id,
                            int(low_price),
                            int(high_price),
                            int(low_quota),
                        ),
                    )
                elif path == "/usage-receipts":
                    receipt_id, contract_id, usage_month, minutes = self._require(
                        body,
                        "receipt_id",
                        "contract_id",
                        "usage_month",
                        "minutes",
                    )
                    self._send(
                        201,
                        service.book_usage(
                            conn,
                            receipt_id,
                            contract_id,
                            usage_month,
                            int(minutes),
                        ),
                    )
                elif path.startswith("/receipts/") and path.endswith("/cancel"):
                    receipt_id = path.split("/")[2]
                    self._send(200, service.cancel_receipt(conn, receipt_id))
                elif path == "/refund-arrivals":
                    arrival_id, draft_id, slot_nos = self._require(
                        body, "arrival_id", "draft_id", "slot_nos"
                    )
                    if not isinstance(slot_nos, list):
                        raise service.BillingError("slot_nos 必须为数组")
                    self._send(
                        201,
                        service.register_refund_arrival(
                            conn, arrival_id, draft_id, [int(x) for x in slot_nos]
                        ),
                    )
                elif path == "/months/close":
                    contract_id, usage_month = self._require(
                        body, "contract_id", "usage_month"
                    )
                    self._send(
                        201, service.close_month(conn, contract_id, usage_month)
                    )
                elif path in (
                    "/remittances", "/remittance-arrivals",
                    "/remittance-arrival",
                ):
                    contract_id = body.get("contract_id")
                    bank_serial = (
                        body.get("bank_serial")
                        or body.get("bank_serial_no")
                        or body.get("serial_no")
                        or body.get("serial")
                    )
                    amount = body.get("amount")
                    if contract_id is None or bank_serial is None or amount is None:
                        raise service.BillingError(
                            "缺少必填字段: contract_id, bank_serial, amount"
                        )
                    result = remittance.register_arrival(
                        conn,
                        contract_id,
                        bank_serial,
                        self._strict_int(amount, "amount"),
                    )
                    # 原样重发返回 200 与原登记结果；首次受理 201
                    self._send(
                        200 if result.get("idempotent_replay") else 201,
                        result,
                    )
                elif path in (
                    "/remittance-reversals",
                    "/remittance-reversal",
                ):
                    bank_serial = (
                        body.get("bank_serial")
                        or body.get("bank_serial_no")
                        or body.get("serial_no")
                        or body.get("serial")
                    )
                    original_serial = (
                        body.get("original_serial")
                        or body.get("original_bank_serial")
                        or body.get("original_bank_serial_no")
                        or body.get("original_serial_no")
                        or body.get("original")
                    )
                    amount = body.get("amount")
                    if (
                        bank_serial is None
                        or original_serial is None
                        or amount is None
                    ):
                        raise service.BillingError(
                            "缺少必填字段: bank_serial, original_serial, amount"
                        )
                    result = remittance.register_reversal(
                        conn,
                        bank_serial,
                        original_serial,
                        self._strict_int(amount, "amount"),
                    )
                    self._send(
                        200 if result.get("idempotent_replay") else 201,
                        result,
                    )
                elif path == "/batches":
                    batch_id, contract_id, usage_month, budget_cap = (
                        self._require(
                            body,
                            "batch_id",
                            "contract_id",
                            "usage_month",
                            "budget_cap",
                        )
                    )
                    self._send(
                        201,
                        batch_service.create_batch(
                            conn,
                            batch_id,
                            contract_id,
                            usage_month,
                            self._strict_int(budget_cap, "budget_cap"),
                        ),
                    )
                elif path == "/dispatches":
                    (
                        batch_id,
                        task_id,
                        request_no,
                        executor_id,
                        minute_limit,
                        lease_seconds,
                    ) = self._require(
                        body,
                        "batch_id",
                        "task_id",
                        "request_no",
                        "executor_id",
                        "minute_limit",
                        "lease_seconds",
                    )
                    result = batch_service.request_dispatch(
                        conn,
                        batch_id,
                        task_id,
                        request_no,
                        executor_id,
                        self._strict_int(minute_limit, "minute_limit"),
                        self._strict_int(lease_seconds, "lease_seconds"),
                    )
                    # 首次获准 201；请求号幂等重发取回原凭证 200
                    status_code = (
                        200 if result.get("idempotent_replay") else 201
                    )
                    self._send(status_code, result)
                elif path.startswith("/dispatches/") and path.endswith(
                    "/terminal-report"
                ):
                    dispatch_id = path.split("/")[2]
                    executor_id, minutes, result_value = self._require(
                        body, "executor_id", "minutes", "result"
                    )
                    report = batch_service.submit_terminal_report(
                        conn,
                        dispatch_id,
                        executor_id,
                        self._strict_int(minutes, "minutes"),
                        result_value,
                    )
                    # 非零用量先返回处理中（202）；零用量当场结清（200）
                    status_code = (
                        202 if report["status"] == "processing" else 200
                    )
                    self._send(status_code, report)
                else:
                    self._send(404, {"error": "not found", "path": path})
        except service.BillingError as exc:
            self._send(exc.status, {"error": str(exc)})
        except (TypeError, ValueError) as exc:
            self._send(400, {"error": f"参数类型错误: {exc}"})


def make_server(db_path: str, host: str = "127.0.0.1", port: int = 8080):
    init_db(connect(db_path))
    handler = type("BoundHandler", (BillingHandler,), {"db_path": db_path})
    server = ThreadingHTTPServer((host, port), handler)
    # 终报结算器：非零用量先返回处理中，由本线程按现有计费规则入账；
    # 进程重启后首轮即续结 processing 终报，保证不丢已受理终报、不重复收费。
    worker = batch_service.SettlementWorker(db_path)
    worker.start()
    server.settlement_worker = worker
    original_server_close = server.server_close

    def _close_with_worker() -> None:
        worker.stop()
        original_server_close()

    server.server_close = _close_with_worker
    return server


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="工作流平台分钟计费服务")
    parser.add_argument("--db", default="/tmp/billing.db")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()

    server = make_server(args.db, args.host, args.port)
    print(f"billing service on http://{args.host}:{args.port} (db={args.db})")
    server.serve_forever()


if __name__ == "__main__":
    main()
