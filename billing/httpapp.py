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
  GET  /health
"""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from . import service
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
                else:
                    self._send(404, {"error": "not found", "path": path})
        except service.BillingError as exc:
            self._send(exc.status, {"error": str(exc)})
        except (TypeError, ValueError) as exc:
            self._send(400, {"error": f"参数类型错误: {exc}"})


def make_server(db_path: str, host: str = "127.0.0.1", port: int = 8080):
    init_db(connect(db_path))
    handler = type("BoundHandler", (BillingHandler,), {"db_path": db_path})
    return ThreadingHTTPServer((host, port), handler)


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
