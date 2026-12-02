"""测试/验证用本地 HTTP 接收端（仅标准库）。

- 记录每个 POST 的原始请求体、解析后的 JSON、请求头与到达时刻；
- 可按通知编号注入"前 N 次返回非 2xx"故障、"前 N 次延迟"慢响应，
  也可设置全局故障模式（用于模拟接收端持续不可用后恢复）；
- 基于 ThreadingHTTPServer，慢响应/故障不会阻塞其他接收请求。

被 tests.test_alert_http 与 tools/alert_verify 共用思路；它不是 test_* 模块，
不会被 unittest 当作测试收集。
"""
from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


class CallbackReceiver:
    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self._lock = threading.Lock()
        self.calls: list[dict[str, Any]] = []
        # notification_id -> {"remaining": int, "status": int}
        self.fail_rules: dict[str, dict[str, int]] = {}
        # notification_id -> {"remaining": int, "seconds": float}
        self.delay_rules: dict[str, dict[str, float]] = {}
        # 全局模式：None 正常；否则所有请求返回该状态码
        self.global_fail_status: int | None = None
        # 全局慢响应秒数（每次请求都延迟），None 关闭
        self.global_delay_seconds: float | None = None

        receiver = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: Any) -> None:  # 静音
                return

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length > 0 else b""
                try:
                    obj = json.loads(raw.decode("utf-8")) if raw else {}
                except (ValueError, UnicodeDecodeError):
                    obj = {}
                nid = obj.get("notification_id") if isinstance(obj, dict) else None

                with receiver._lock:
                    receiver.calls.append(
                        {
                            "notification_id": nid,
                            "type": obj.get("type") if isinstance(obj, dict) else None,
                            "body": obj,
                            "raw": raw.decode("utf-8", errors="replace"),
                            "headers": {k: v for k, v in self.headers.items()},
                            "at": time.time(),
                        }
                    )
                    status = 200
                    delay = 0.0
                    if receiver.global_fail_status is not None:
                        status = int(receiver.global_fail_status)
                    elif nid is not None and nid in receiver.fail_rules:
                        rule = receiver.fail_rules[nid]
                        if rule.get("remaining", 0) > 0:
                            rule["remaining"] -= 1
                            status = int(rule.get("status", 500))
                    if receiver.global_delay_seconds is not None:
                        delay = float(receiver.global_delay_seconds)
                    elif nid is not None and nid in receiver.delay_rules:
                        rule = receiver.delay_rules[nid]
                        if rule.get("remaining", 0) > 0:
                            rule["remaining"] -= 1
                            delay = float(rule.get("seconds", 0.0))

                if delay > 0:
                    time.sleep(delay)

                if status != 200:
                    payload = json.dumps(
                        {"error": "injected-failure", "notification_id": nid}
                    ).encode("utf-8")
                    self._send_json(status, payload)
                    return

                payload = json.dumps(
                    {"ok": True, "received": nid}
                ).encode("utf-8")
                self._send_json(200, payload)

            def _send_json(self, status: int, payload: bytes) -> None:
                # 超时场景下客户端可能已关闭连接；写失败只丢弃该响应，
                # 投递器会按失败/超时路径重试，接收端线程不应打印堆栈。
                try:
                    self.send_response(status)
                    self.send_header(
                        "Content-Type", "application/json; charset=utf-8"
                    )
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                except OSError:
                    return

        self.server = ThreadingHTTPServer((host, port), _Handler)
        self.port = int(self.server.server_address[1])
        self.url = f"http://{host}:{self.port}/callbacks"
        self.thread = threading.Thread(
            target=self.server.serve_forever, name="callback-receiver", daemon=True
        )

    # -- 生命周期 -----------------------------------------------------------

    def start(self) -> "CallbackReceiver":
        self.thread.start()
        return self

    def stop(self) -> None:
        try:
            self.server.shutdown()
            self.server.server_close()
        finally:
            self.thread.join(timeout=5)

    def __enter__(self) -> "CallbackReceiver":
        return self.start()

    def __exit__(self, *_exc: Any) -> None:
        self.stop()

    # -- 故障注入 -----------------------------------------------------------

    def fail_next(self, notification_id: str, times: int = 1, status: int = 500) -> None:
        with self._lock:
            self.fail_rules[notification_id] = {"remaining": times, "status": status}

    def delay_next(self, notification_id: str, times: int = 1, seconds: float = 1.0) -> None:
        with self._lock:
            self.delay_rules[notification_id] = {
                "remaining": times, "seconds": seconds
            }

    def set_global_failure(self, status: int | None) -> None:
        with self._lock:
            self.global_fail_status = status

    def set_global_delay(self, seconds: float | None) -> None:
        with self._lock:
            self.global_delay_seconds = seconds

    # -- 观测/等待 ----------------------------------------------------------

    def notification_ids(self) -> list[str | None]:
        with self._lock:
            return [c["notification_id"] for c in self.calls]

    def calls_for(self, notification_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [c for c in self.calls if c["notification_id"] == notification_id]

    def raw_bodies_for(self, notification_id: str) -> list[str]:
        return [c["raw"] for c in self.calls_for(notification_id)]

    def count(self) -> int:
        with self._lock:
            return len(self.calls)

    def wait_for_calls(self, count: int, timeout: float = 10.0) -> list[dict[str, Any]]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._lock:
                if len(self.calls) >= count:
                    return list(self.calls)
            time.sleep(0.02)
        with self._lock:
            return list(self.calls)

    def wait_for_id(self, notification_id: str, timeout: float = 10.0) -> dict[str, Any]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            calls = self.calls_for(notification_id)
            if calls:
                return calls[0]
            time.sleep(0.02)
        raise AssertionError(
            f"接收端在 {timeout}s 内未收到通知 {notification_id}；"
            f"已收到: {self.notification_ids()}"
        )

    def wait_for_id_attempts(self, notification_id: str, attempts: int,
                             timeout: float = 10.0) -> list[dict[str, Any]]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            calls = self.calls_for(notification_id)
            if len(calls) >= attempts:
                return calls
            time.sleep(0.02)
        raise AssertionError(
            f"接收端在 {timeout}s 内未收到 {notification_id} 第 {attempts} 次尝试；"
            f"实际 {len(self.calls_for(notification_id))} 次"
        )
