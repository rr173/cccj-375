#!/usr/bin/env python3
"""欠款告警回调的本地 HTTP 接收端（仅 Python 标准库）。

用途：给 billing 服务的合约订阅欠款告警提供一个可复跑的接收端，把每次回调
（含重试）追加记录为 JSONL，便于用稳定 notification_id 验证去重与顺序。

基本用法（终端 1）：

    python3 tools/alert_receiver.py --host 127.0.0.1 --port 9090 \
        --log /tmp/alert-callbacks.jsonl

故障注入（验证计费服务的重试/去重）：

    # 前 3 个回调请求一律返回 500（之后恢复 200）
    python3 tools/alert_receiver.py --port 9090 --fail-first 3 --fail-status 500
    # 每个请求先延迟 1 秒（配合计费端较短的 HTTP 超时可制造超时重试）
    python3 tools/alert_receiver.py --port 9090 --delay 1.0

运行中还可以用控制接口按通知编号注入/解除故障：

    curl -s -X POST localhost:9090/__control/fail \
        -d '{"notification_id":"NTF-0000000001","times":2,"status":500}'
    curl -s -X POST localhost:9090/__control/delay \
        -d '{"notification_id":"NTF-0000000001","times":1,"seconds":0.8}'
    curl -s -X POST localhost:9090/__control/reset
    curl -s localhost:9090/__control/state

任何非 /__control 路径的 POST 都视为告警回调；响应恒为 JSON（200 或注入状态码）。
"""
from __future__ import annotations

import argparse
import json
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


class ReceiverState:
    def __init__(
        self,
        log_path: str,
        fail_first: int = 0,
        fail_status: int = 500,
        delay_seconds: float = 0.0,
    ) -> None:
        self.log_path = log_path
        self.lock = threading.Lock()
        self.total_requests = 0
        self.fail_first_remaining = max(0, fail_first)
        self.fail_status = fail_status
        self.delay_seconds = delay_seconds
        # notification_id -> {"remaining": int, "status": int}
        self.fail_rules: dict[str, dict[str, int]] = {}
        # notification_id -> {"remaining": int, "seconds": float}
        self.delay_rules: dict[str, dict[str, float]] = {}
        self.global_fail_status: int | None = None
        self.global_delay: float | None = None
        self.records: list[dict[str, Any]] = []

    def _append_log(self, record: dict[str, Any]) -> None:
        line = json.dumps(record, ensure_ascii=False)
        with open(self.log_path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")

    def handle_callback(self, raw: bytes, headers: dict[str, str]) -> tuple[int, dict]:
        """返回 (HTTP 状态码, 响应体)；同时记录 JSONL。"""
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except (ValueError, UnicodeDecodeError):
            body = {"_raw": raw.decode("utf-8", errors="replace")}
        nid = body.get("notification_id") if isinstance(body, dict) else None
        now = datetime.now(timezone.utc).isoformat()

        with self.lock:
            self.total_requests += 1
            seq = self.total_requests
            status = 200
            delay = 0.0
            # 优先级：按编号规则 > 全局模式 > 启动参数全局故障
            if nid is not None and nid in self.fail_rules:
                rule = self.fail_rules[nid]
                if rule.get("remaining", 0) > 0:
                    rule["remaining"] -= 1
                    status = int(rule.get("status", 500))
            elif self.global_fail_status is not None:
                status = int(self.global_fail_status)
            elif self.fail_first_remaining > 0:
                self.fail_first_remaining -= 1
                status = int(self.fail_status)

            if nid is not None and nid in self.delay_rules:
                rule = self.delay_rules[nid]
                if rule.get("remaining", 0) > 0:
                    rule["remaining"] -= 1
                    delay = float(rule.get("seconds", 0.0))
            elif self.global_delay is not None:
                delay = float(self.global_delay)
            elif self.delay_seconds > 0:
                delay = float(self.delay_seconds)

            record = {
                "seq": seq,
                "received_at": now,
                "notification_id": nid,
                "type": body.get("type") if isinstance(body, dict) else None,
                "subscription_id": body.get("subscription_id")
                if isinstance(body, dict) else None,
                "contract_id": body.get("contract_id")
                if isinstance(body, dict) else None,
                "arrears_amount": body.get("arrears_amount")
                if isinstance(body, dict) else None,
                "attempt_header": headers.get("X-Alert-Notification-Id"),
                "body": body,
                "response_status": status,
                "delay_seconds": delay,
            }
            self.records.append(record)
            try:
                self._append_log(record)
            except OSError as exc:
                print(f"[receiver] 写日志失败: {exc}")

        if delay > 0:
            time.sleep(delay)

        if status == 200:
            return 200, {"ok": True, "received": nid, "seq": seq}
        return status, {"error": "injected-failure", "notification_id": nid,
                        "seq": seq}

    def control(self, action: str, payload: dict[str, Any]) -> tuple[int, dict]:
        with self.lock:
            if action == "fail":
                nid = payload.get("notification_id")
                if not nid:
                    return 400, {"error": "notification_id 必填"}
                self.fail_rules[str(nid)] = {
                    "remaining": int(payload.get("times", 1)),
                    "status": int(payload.get("status", 500)),
                }
                return 200, {"ok": True, "fail_rules": self.fail_rules}
            if action == "delay":
                nid = payload.get("notification_id")
                if not nid:
                    return 400, {"error": "notification_id 必填"}
                self.delay_rules[str(nid)] = {
                    "remaining": int(payload.get("times", 1)),
                    "seconds": float(payload.get("seconds", 1.0)),
                }
                return 200, {"ok": True, "delay_rules": self.delay_rules}
            if action == "global-fail":
                self.global_fail_status = int(payload.get("status", 500))
                return 200, {"ok": True, "global_fail_status": self.global_fail_status}
            if action == "global-delay":
                self.global_delay = float(payload.get("seconds", 1.0))
                return 200, {"ok": True, "global_delay": self.global_delay}
            if action == "reset":
                self.fail_rules.clear()
                self.delay_rules.clear()
                self.global_fail_status = None
                self.global_delay = None
                self.fail_first_remaining = 0
                return 200, {"ok": True, "reset": True}
            if action == "state":
                return 200, {
                    "total_requests": self.total_requests,
                    "fail_first_remaining": self.fail_first_remaining,
                    "global_fail_status": self.global_fail_status,
                    "global_delay": self.global_delay,
                    "fail_rules": self.fail_rules,
                    "delay_rules": self.delay_rules,
                    "log_path": self.log_path,
                }
        return 404, {"error": f"未知控制动作: {action}"}


def build_server(state: ReceiverState, host: str, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            print(f"[receiver] {self.address_string()} - {fmt % args}")

        def _send_json(self, status: int, obj: dict[str, Any]) -> None:
            data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except OSError:
                pass

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0].rstrip("/") or "/"
            if path == "/__control/state":
                self._send_json(200, state.control("state", {})[1])
            elif path == "/health":
                self._send_json(200, {"status": "ok"})
            else:
                self._send_json(404, {"error": "use POST for callbacks"})

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0].rstrip("/") or "/"
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length > 0 else b""
            if path.startswith("/__control/"):
                action = path.rsplit("/", 1)[-1]
                try:
                    payload = json.loads(raw.decode("utf-8")) if raw else {}
                except ValueError:
                    payload = {}
                status, body = state.control(action, payload)
                self._send_json(status, body)
                return
            headers = {k: v for k, v in self.headers.items()}
            status, body = state.handle_callback(raw, headers)
            nid = body.get("received") or body.get("notification_id")
            print(
                f"[receiver] POST {path} -> {status} "
                f"notification_id={nid} type={body.get('type')}"
            )
            self._send_json(status, body)

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    return server


def main() -> None:
    parser = argparse.ArgumentParser(description="欠款告警本地 HTTP 接收端")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9090)
    parser.add_argument("--log", default="/tmp/alert-callbacks.jsonl",
                        help="JSONL 记录文件（追加）")
    parser.add_argument("--fail-first", type=int, default=0,
                        help="前 N 个回调请求返回失败状态码")
    parser.add_argument("--fail-status", type=int, default=500)
    parser.add_argument("--delay", type=float, default=0.0,
                        help="每个回调响应前延迟秒数")
    args = parser.parse_args()

    state = ReceiverState(
        log_path=args.log,
        fail_first=args.fail_first,
        fail_status=args.fail_status,
        delay_seconds=args.delay,
    )
    server = build_server(state, args.host, args.port)
    print(
        f"alert receiver on http://{args.host}:{args.port} "
        f"(log={args.log}, fail_first={args.fail_first}, delay={args.delay}s)"
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[receiver] stopping")
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
