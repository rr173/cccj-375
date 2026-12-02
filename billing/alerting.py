"""合约订阅欠款告警领域服务与自行投递器。

需求逐条对应：

1. 订阅（alert_subscription）包含订阅编号、合约、接收地址与两个整数金额阈值，
   上限严格大于下限，下限可为 0。订阅编号由调用方提供（与合约/批次/回执一致）。
2. 欠款口径 = 该合约**当前有效应收**（receivable_item.status='active'）的
   未核销金额合计，即每笔活跃账项 `面额 - 有效核销净额` 之和，与
   `GET /reconciliation` 的 `totals.receivable_outstanding` 完全同口径。
3. 订阅启用（创建/重新启用）时用当时欠款确定初态：欠款 >= 上限为 alert，
   否则 normal；**这一步不发通知**。
4. 此后状态机只在边界跃迁时产生一条通知：
   - normal 且欠款 >= upper      -> alert    ，产生 alert 通知；
   - alert  且欠款 <= lower      -> normal   ，产生 recovery 通知；
   - 落在两阈值之间（迟滞带）不跃迁、不通知。
5. 判定挂在每个账务写事务的**末尾、提交之前**（与核销引擎同一 IMMEDIATE 事务）：
   事务内"先撤回再补核销"的中间状态不可见，只按最终欠款判定一次；
   事务回滚则通知一并回滚；相邻两次提交各自判定，即使快速跨过两个阈值也保留
   两条通知（sub_seq 连续、kind 交替）。
   覆盖路径：封账（month_closed）、迟到用量含派工后台结算（late_after_close，
   批次结清复用 _book_usage_tx）、回执撤销（receivable_cancelled）、
   汇款到账（remittance_arrival）、银行冲回（bank_reversal）。
   模拟退款到账不改变核销/欠款，不在触发列表内。
6. 停用（POST /alert-subscriptions/{id}/disable）后评估跳过该订阅，不再产生
   新通知；停用前已落库的通知仍按行内快照 callback_url 投递给原地址。
   不同订阅独立状态机、独立队列、独立投递。
7. 投递器（AlertDeliveryWorker，随 HTTP 服务启动，也可独立使用）：
   - 每条通知有稳定 notification_id 与固定 payload_json；超时/连接失败/
     非 2xx 都按退避间隔重试**同一编号、同一内容**，接收方据此去重；
   - 同一订阅严格 FIFO：只认领该订阅最小未投递 sub_seq 的队首，收到 2xx
     标记 delivered 后才会尝试下一条；不同订阅的投递线程并发，互不阻塞；
   - 跨进程/重启共用同一 SQLite 库时，靠条件认领（pending 到期 或
     delivering 锁租约过期）保证一条通知同一时刻只被一个投递者尝试，
     崩溃后租约过期可被其他进程/重启后的投递者接管，顺序不被破坏。

仅依赖 Python 3.11 标准库。
"""
from __future__ import annotations

import json
import os
import socket
import sqlite3
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from urllib.parse import urlsplit

from . import service
from .store import connect as default_connect
from .store import immediate_tx

# -- 类型与原因码 -------------------------------------------------------------

KIND_ALERT = "alert"
KIND_RECOVERY = "recovery"

STATE_NORMAL = "normal"
STATE_ALERT = "alert"

STATUS_ACTIVE = "active"
STATUS_DISABLED = "disabled"

DELIVERY_PENDING = "pending"
DELIVERY_DELIVERING = "delivering"
DELIVERY_DELIVERED = "delivered"

# 与 remittance.REASON_DESC 保持同一套业务原因码与中文描述。
REASON_DESC: dict[str, str] = {
    "remittance_arrival": "对公汇款到账，应收核销后欠款变动",
    "month_closed": "月份封账形成应收账项，欠款变动",
    "late_after_close": "封账后迟到用量（含派工后台结算）入账成账",
    "receivable_cancelled": "回执撤销，应收账项撤销并重新核销",
    "bank_reversal": "银行冲回，撤回核销并补核销",
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _now_dt() -> datetime:
    return datetime.now(timezone.utc)


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise service.BillingError(f"{field} 必须为非空字符串")
    return value.strip()


def _int(value: Any, field: str, *, minimum: int | None = None) -> int:
    # JSON 布尔是 int 子类，禁止；小数禁止静默截断（与 HTTP 层 _strict_int 一致）
    if isinstance(value, bool) or not isinstance(value, int):
        raise service.BillingError(f"{field} 必须为整数")
    if minimum is not None and value < minimum:
        raise service.BillingError(f"{field} 必须 >= {minimum}")
    return value


def _validate_url(url: str) -> str:
    if not isinstance(url, str) or not url.strip():
        raise service.BillingError("callback_url 必须为非空字符串")
    url = url.strip()
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise service.BillingError(
            "callback_url 必须是合法的 http(s) 接收地址，如 http://127.0.0.1:9090/cb"
        )
    return url


# ---------------------------------------------------------------------------
# 欠款口径
# ---------------------------------------------------------------------------

def compute_contract_arrears(conn: sqlite3.Connection, contract_id: str) -> int:
    """合约当前有效应收的未核销金额合计（整数，非负）。

    与 remittance.get_receivable 的 outstanding_amount 及
    get_reconciliation_snapshot 的 receivable_outstanding 同口径：
    仅统计 status='active' 的账项；有效核销 = recon_ledger 中该账项
    writeoff 金额减 withdraw 金额。已撤销账项不计（其欠款恒为 0）。
    """
    row = conn.execute(
        "SELECT COALESCE(SUM("
        "  ri.amount - COALESCE(("
        "    SELECT SUM(CASE WHEN l.entry_type = 'writeoff' THEN l.amount"
        "                    ELSE -l.amount END)"
        "    FROM recon_ledger l WHERE l.receivable_id = ri.receipt_id"
        "  ), 0)"
        "), 0) AS arrears"
        " FROM receivable_item ri"
        " WHERE ri.contract_id = ? AND ri.status = 'active'",
        (contract_id,),
    ).fetchone()
    return int(row["arrears"] if row is not None else 0)


# ---------------------------------------------------------------------------
# 订阅管理
# ---------------------------------------------------------------------------

def create_subscription(
    conn: sqlite3.Connection,
    subscription_id: str,
    contract_id: str,
    callback_url: str,
    upper_threshold: int,
    lower_threshold: int,
) -> dict[str, Any]:
    """创建欠款告警订阅。

    校验阈值（整数、上限 > 下限 >= 0）、合约存在、地址合法、订阅编号不重复。
    初态按**当时**欠款确定：>= 上限 alert，否则 normal；不产生通知。
    """
    subscription_id = _text(subscription_id, "subscription_id")
    contract_id = _text(contract_id, "contract_id")
    callback_url = _validate_url(callback_url)
    upper = _int(upper_threshold, "upper_threshold")
    lower = _int(lower_threshold, "lower_threshold", minimum=0)
    if upper <= lower:
        raise service.BillingError(
            f"阈值非法：上限 {upper} 必须大于下限 {lower}（下限可为 0）"
        )
    service.get_contract(conn, contract_id)  # 未知合约 -> 404

    with immediate_tx(conn):
        if conn.execute(
            "SELECT 1 FROM alert_subscription WHERE subscription_id = ?",
            (subscription_id,),
        ).fetchone():
            raise service.Conflict(f"告警订阅 {subscription_id} 已存在")

        arrears = compute_contract_arrears(conn, contract_id)
        initial_state = STATE_ALERT if arrears >= upper else STATE_NORMAL
        now = _now()
        conn.execute(
            "INSERT INTO alert_subscription("
            " subscription_id, contract_id, callback_url, upper_threshold,"
            " lower_threshold, state, status, created_at, enabled_at)"
            " VALUES (?, ?, ?, ?, ?, ?, 'active', ?, ?)",
            (
                subscription_id, contract_id, callback_url, upper, lower,
                initial_state, now, now,
            ),
        )
    return get_subscription(conn, subscription_id)


def disable_subscription(
    conn: sqlite3.Connection, subscription_id: str
) -> dict[str, Any]:
    """停用订阅：不再评估新跃迁；已入队通知继续投递。重复停用幂等返回。"""
    subscription_id = _text(subscription_id, "subscription_id")
    with immediate_tx(conn):
        row = conn.execute(
            "SELECT * FROM alert_subscription WHERE subscription_id = ?",
            (subscription_id,),
        ).fetchone()
        if row is None:
            raise service.NotFound(f"告警订阅不存在: {subscription_id}")
        if dict(row)["status"] != STATUS_DISABLED:
            conn.execute(
                "UPDATE alert_subscription SET status = 'disabled', disabled_at = ?"
                " WHERE subscription_id = ?",
                (_now(), subscription_id),
            )
    return get_subscription(conn, subscription_id)


def enable_subscription(
    conn: sqlite3.Connection, subscription_id: str
) -> dict[str, Any]:
    """重新启用订阅：按当前欠款重新确定初态（不发通知），与创建语义一致。"""
    subscription_id = _text(subscription_id, "subscription_id")
    with immediate_tx(conn):
        row = conn.execute(
            "SELECT * FROM alert_subscription WHERE subscription_id = ?",
            (subscription_id,),
        ).fetchone()
        if row is None:
            raise service.NotFound(f"告警订阅不存在: {subscription_id}")
        sub = dict(row)
        arrears = compute_contract_arrears(conn, sub["contract_id"])
        new_state = (
            STATE_ALERT if arrears >= sub["upper_threshold"] else STATE_NORMAL
        )
        conn.execute(
            "UPDATE alert_subscription"
            " SET status = 'active', state = ?, disabled_at = NULL, enabled_at = ?"
            " WHERE subscription_id = ?",
            (new_state, _now(), subscription_id),
        )
    return get_subscription(conn, subscription_id)


def _subscription_dto(
    conn: sqlite3.Connection, row: sqlite3.Row | dict[str, Any]
) -> dict[str, Any]:
    sub = dict(row)
    counts = conn.execute(
        "SELECT"
        " COUNT(*) AS total,"
        " COALESCE(SUM(CASE WHEN delivery_status = 'delivered' THEN 1 ELSE 0 END),0)"
        "   AS delivered,"
        " COALESCE(SUM(CASE WHEN delivery_status <> 'delivered' THEN 1 ELSE 0 END),0)"
        "   AS pending"
        " FROM alert_notification WHERE subscription_id = ?",
        (sub["subscription_id"],),
    ).fetchone()
    return {
        "subscription_id": sub["subscription_id"],
        "contract_id": sub["contract_id"],
        "callback_url": sub["callback_url"],
        "upper_threshold": int(sub["upper_threshold"]),
        "lower_threshold": int(sub["lower_threshold"]),
        "state": sub["state"],                 # normal / alert 状态机当前态
        "status": sub["status"],               # active / disabled
        "created_at": sub["created_at"],
        "disabled_at": sub["disabled_at"],
        "enabled_at": sub["enabled_at"],
        "current_arrears": compute_contract_arrears(conn, sub["contract_id"]),
        "notification_total": int(counts["total"]),
        "notification_delivered": int(counts["delivered"]),
        "notification_pending": int(counts["pending"]),
    }


def get_subscription(conn: sqlite3.Connection, subscription_id: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM alert_subscription WHERE subscription_id = ?",
        (subscription_id,),
    ).fetchone()
    if row is None:
        raise service.NotFound(f"告警订阅不存在: {subscription_id}")
    return _subscription_dto(conn, row)


def list_subscriptions(
    conn: sqlite3.Connection,
    contract_id: str | None = None,
    status: str | None = None,
) -> dict[str, Any]:
    sql = "SELECT * FROM alert_subscription WHERE 1=1"
    params: list[Any] = []
    if contract_id:
        sql += " AND contract_id = ?"
        params.append(contract_id)
    if status:
        if status not in (STATUS_ACTIVE, STATUS_DISABLED):
            raise service.BillingError("status 必须为 active 或 disabled")
        sql += " AND status = ?"
        params.append(status)
    sql += " ORDER BY created_at ASC, rowid ASC"
    rows = conn.execute(sql, params).fetchall()
    return {"subscriptions": [_subscription_dto(conn, r) for r in rows]}


# ---------------------------------------------------------------------------
# 状态机评估（必须在账务写事务内调用，不开新事务）
# ---------------------------------------------------------------------------

def _next_global_seq(conn: sqlite3.Connection) -> int:
    return int(
        conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM alert_notification")
        .fetchone()[0]
    )


def build_payload(
    *,
    notification_id: str,
    subscription_id: str,
    contract_id: str,
    sub_seq: int,
    kind: str,
    arrears: int,
    upper: int,
    lower: int,
    reason: str,
    trigger_ref: str | None,
    occurred_at: str,
) -> dict[str, Any]:
    reason_desc = REASON_DESC.get(reason, reason)
    return {
        # —— 需求要求的核心字段（规范名）——
        "notification_id": notification_id,   # 稳定编号：重试不变，接收方去重键
        "subscription_id": subscription_id,   # 订阅标识
        "contract_id": contract_id,           # 合约标识
        "type": kind,                         # alert=告警 / recovery=恢复
        "arrears_amount": arrears,            # 触发时欠款（最终口径）
        "reason": reason,                     # 业务原因码
        "reason_desc": reason_desc,           # 业务原因中文说明
        # —— 便于催收系统对接的补充字段 ——
        "event_type": kind,
        "outstanding_amount": arrears,        # 与计费服务 /receivables 口径同名
        "upper_threshold": upper,
        "lower_threshold": lower,
        "threshold_upper": upper,
        "threshold_lower": lower,
        "sequence": sub_seq,                  # 订阅内顺序（从 1 开始）
        "trigger_ref": trigger_ref,           # 触发事务标识
        "occurred_at": occurred_at,
    }


def evaluate_contract_tx(
    conn: sqlite3.Connection,
    contract_id: str,
    reason: str,
    trigger_ref: str | None,
) -> list[dict[str, Any]]:
    """在账务事务末尾按最终欠款评估该合约的全部**启用中**订阅。

    每个订阅至多产生一条跃迁通知；通知行与订阅状态更新与账务改动同事务提交。
    返回本次新建的通知 DTO 列表（按订阅创建顺序）。
    """
    subs = conn.execute(
        "SELECT * FROM alert_subscription"
        " WHERE contract_id = ? AND status = 'active'"
        " ORDER BY created_at ASC, rowid ASC",
        (contract_id,),
    ).fetchall()
    if not subs:
        return []

    arrears = compute_contract_arrears(conn, contract_id)
    created: list[dict[str, Any]] = []
    occurred_at = _now()

    for srow in subs:
        sub = dict(srow)
        upper = int(sub["upper_threshold"])
        lower = int(sub["lower_threshold"])
        current_state = sub["state"]

        kind: str | None = None
        new_state = current_state
        if current_state == STATE_NORMAL and arrears >= upper:
            kind = KIND_ALERT
            new_state = STATE_ALERT
        elif current_state == STATE_ALERT and arrears <= lower:
            kind = KIND_RECOVERY
            new_state = STATE_NORMAL
        if kind is None:
            continue

        sub_seq = int(
            conn.execute(
                "SELECT COALESCE(MAX(sub_seq), 0) + 1 FROM alert_notification"
                " WHERE subscription_id = ?",
                (sub["subscription_id"],),
            ).fetchone()[0]
        )
        seq = _next_global_seq(conn)
        notification_id = f"NTF-{seq:010d}"
        payload = build_payload(
            notification_id=notification_id,
            subscription_id=sub["subscription_id"],
            contract_id=contract_id,
            sub_seq=sub_seq,
            kind=kind,
            arrears=arrears,
            upper=upper,
            lower=lower,
            reason=reason,
            trigger_ref=str(trigger_ref) if trigger_ref is not None else None,
            occurred_at=occurred_at,
        )
        payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        conn.execute(
            "INSERT INTO alert_notification("
            " notification_id, seq, subscription_id, contract_id, sub_seq,"
            " callback_url, type, arrears_amount, upper_threshold, lower_threshold,"
            " reason, reason_desc, trigger_ref, payload_json,"
            " delivery_status, attempts, next_attempt_at, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
            " 'pending', 0, ?, ?)",
            (
                notification_id, seq, sub["subscription_id"], contract_id, sub_seq,
                sub["callback_url"], kind, arrears, upper, lower,
                reason, REASON_DESC.get(reason, reason),
                str(trigger_ref) if trigger_ref is not None else None,
                payload_json, occurred_at, occurred_at,
            ),
        )
        conn.execute(
            "UPDATE alert_subscription SET state = ? WHERE subscription_id = ?",
            (new_state, sub["subscription_id"]),
        )
        created.append(get_notification(conn, notification_id))
    return created


# ---------------------------------------------------------------------------
# 通知查询
# ---------------------------------------------------------------------------

def _notification_dto(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    n = dict(row)
    try:
        n["payload"] = json.loads(n.pop("payload_json"))
    except (ValueError, TypeError):
        n["payload"] = None
        n["payload_json"] = n.get("payload_json")
    n["attempts"] = int(n["attempts"])
    n["sub_seq"] = int(n["sub_seq"])
    n["arrears_amount"] = int(n["arrears_amount"])
    return n


def get_notification(conn: sqlite3.Connection, notification_id: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM alert_notification WHERE notification_id = ?",
        (notification_id,),
    ).fetchone()
    if row is None:
        raise service.NotFound(f"告警通知不存在: {notification_id}")
    return _notification_dto(row)


def list_notifications(
    conn: sqlite3.Connection,
    subscription_id: str | None = None,
    contract_id: str | None = None,
) -> dict[str, Any]:
    sql = "SELECT * FROM alert_notification WHERE 1=1"
    params: list[Any] = []
    if subscription_id:
        sql += " AND subscription_id = ?"
        params.append(subscription_id)
    if contract_id:
        sql += " AND contract_id = ?"
        params.append(contract_id)
    # 订阅内按 sub_seq、全局按 seq，保证返回顺序即产生/投递顺序
    sql += " ORDER BY subscription_id ASC, sub_seq ASC, seq ASC"
    rows = conn.execute(sql, params).fetchall()
    return {"notifications": [_notification_dto(r) for r in rows]}


# ---------------------------------------------------------------------------
# 投递器：后台线程 + 条件认领 + 每订阅 FIFO + 失败退避重试
# ---------------------------------------------------------------------------

def _worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"


class AlertDeliveryWorker:
    """自行投递告警回调的后台调度器（每个服务进程一个实例）。

    线程模型：
    - 一个 scheduler 守护线程按 poll_interval 扫描"各订阅队首且到期"的通知，
      用条件 UPDATE 原子认领（跨进程互斥），然后为每条认领派一个**守护投递线程**
      执行 HTTP；因此不同订阅的网络等待完全并发。
    - 同一订阅的后续通知不可能被认领：队首（最小未 delivered sub_seq）在收到
      2xx 前始终是它自己；失败则退回 pending 并写退避时刻。
    - 投递线程各自使用独立 sqlite 连接（sqlite 连接不跨线程复用）。
    """

    def __init__(
        self,
        db_path: str,
        *,
        poll_interval: float = 0.1,
        retry_base_seconds: float = 0.5,
        retry_max_seconds: float = 10.0,
        http_timeout_seconds: float = 8.0,
        lock_stale_seconds: float = 30.0,
        connect_factory: Callable[[str], sqlite3.Connection] | None = None,
        worker_id: str | None = None,
    ) -> None:
        self.db_path = db_path
        self.poll_interval = max(0.01, float(poll_interval))
        self.retry_base = max(0.0, float(retry_base_seconds))
        self.retry_max = max(self.retry_base, float(retry_max_seconds))
        self.http_timeout = max(0.1, float(http_timeout_seconds))
        self.lock_stale = max(0.1, float(lock_stale_seconds))
        self._connect_factory = connect_factory or default_connect
        self.worker_id = worker_id or _worker_id()
        self._stop = threading.Event()
        self._scheduler: threading.Thread | None = None
        self._threads: set[threading.Thread] = set()
        self._threads_lock = threading.Lock()

    # -- 生命周期 -----------------------------------------------------------

    def start(self) -> None:
        self._scheduler = threading.Thread(
            target=self._run_scheduler,
            name=f"alert-dispatch-{self.worker_id[-8:]}",
            daemon=True,
        )
        self._scheduler.start()

    def stop(self, join_timeout: float | None = None) -> None:
        self._stop.set()
        if self._scheduler is not None:
            self._scheduler.join(timeout=5)
        # 等待在途 HTTP 尝试收尾（单次 urlopen 受 http_timeout 约束）
        deadline = time.time() + (
            self.http_timeout + 2.0 if join_timeout is None else join_timeout
        )
        while True:
            with self._threads_lock:
                alive = [t for t in self._threads if t.is_alive()]
            if not alive or time.time() >= deadline:
                for t in alive:
                    t.join(timeout=max(0.1, deadline - time.time()))
                break
            time.sleep(0.02)

    # -- 调度 ---------------------------------------------------------------

    def _run_scheduler(self) -> None:
        conn = self._connect_factory(self.db_path)
        try:
            while not self._stop.is_set():
                try:
                    self._tick(conn)
                except Exception as exc:  # 单轮异常不杀死调度线程
                    print(f"[alert-dispatch] tick error: {type(exc).__name__}: {exc}")
                self._stop.wait(self.poll_interval)
        finally:
            conn.close()

    def _due_heads(self, conn: sqlite3.Connection, now_iso: str, stale_cutoff: str):
        """返回当前可认领的各订阅队首行（SELECT 快照；认领用条件 UPDATE 兜底）。"""
        return conn.execute(
            "SELECT n.* FROM alert_notification n"
            " JOIN ("
            "   SELECT subscription_id, MIN(sub_seq) AS min_sub_seq"
            "   FROM alert_notification WHERE delivery_status <> 'delivered'"
            "   GROUP BY subscription_id"
            " ) h ON h.subscription_id = n.subscription_id"
            "      AND h.min_sub_seq = n.sub_seq"
            " WHERE (n.delivery_status = 'pending' AND n.next_attempt_at <= ?)"
            "    OR (n.delivery_status = 'delivering' AND n.locked_at < ?)"
            " ORDER BY n.created_at ASC, n.seq ASC",
            (now_iso, stale_cutoff),
        ).fetchall()

    def _claim(self, conn: sqlite3.Connection, nid: str, now_iso: str,
               stale_cutoff: str) -> bool:
        """原子认领一条队首。仅当仍满足到期/租约过期条件且未被他人认领时成功。"""
        cur = conn.execute(
            "UPDATE alert_notification"
            " SET delivery_status = 'delivering', locked_by = ?,"
            "     locked_at = ?, attempts = attempts + 1, next_attempt_at = ?"
            " WHERE notification_id = ?"
            "   AND ( (delivery_status = 'pending' AND next_attempt_at <= ?)"
            "         OR (delivery_status = 'delivering' AND locked_at < ?) )",
            (self.worker_id, now_iso, now_iso, nid, now_iso, stale_cutoff),
        )
        return int(cur.rowcount or 0) == 1

    def _tick(self, conn: sqlite3.Connection) -> None:
        now_dt = _now_dt()
        now_iso = now_dt.isoformat()
        stale_cutoff = (now_dt - timedelta(seconds=self.lock_stale)).isoformat()
        heads = self._due_heads(conn, now_iso, stale_cutoff)
        for row in heads:
            nid = row["notification_id"]
            try:
                won = self._claim(conn, nid, now_iso, stale_cutoff)
            except sqlite3.Error as exc:
                print(f"[alert-dispatch] claim {nid} failed: {exc}")
                continue
            if not won:
                continue  # 已被同进程其他轮次/其他进程认领
            t = threading.Thread(
                target=self._deliver_safely,
                args=(nid,),
                name=f"alert-http-{nid}",
                daemon=True,
            )
            with self._threads_lock:
                self._threads.add(t)
            t.start()

    # -- 单次投递 -----------------------------------------------------------

    def _deliver_safely(self, nid: str) -> None:
        try:
            self._deliver_once(nid)
        except Exception as exc:  # 兜底：任何意外都要回到可重试状态
            print(f"[alert-dispatch] deliver {nid} crashed: {type(exc).__name__}: {exc}")
            try:
                self._reschedule(nid, f"worker-error: {type(exc).__name__}: {exc}",
                                 attempts_hint=None)
            except Exception:
                pass
        finally:
            with self._threads_lock:
                self._threads.discard(threading.current_thread())

    def _deliver_once(self, nid: str) -> None:
        conn = self._connect_factory(self.db_path)
        try:
            row = conn.execute(
                "SELECT * FROM alert_notification WHERE notification_id = ?", (nid,)
            ).fetchone()
            if row is None or dict(row)["delivery_status"] == DELIVERY_DELIVERED:
                return
            n = dict(row)
            url = n["callback_url"]
            body = n["payload_json"]  # 固定内容：重试与首次完全一致
            data = body.encode("utf-8")
            req = urllib.request.Request(
                url,
                data=data,
                method="POST",
                headers={
                    "Content-Type": "application/json; charset=utf-8",
                    "X-Alert-Notification-Id": nid,
                    "X-Alert-Subscription-Id": n["subscription_id"],
                    "X-Alert-Event-Type": n["type"],
                },
            )
            try:
                with urllib.request.urlopen(req, timeout=self.http_timeout) as resp:
                    status = int(resp.status)
                    resp.read(65536)
            except urllib.error.HTTPError as exc:
                # 非 2xx（含 3xx 之外的错误状态）：读取少量响应体便于审计
                detail = f"HTTP {exc.code}"
                try:
                    exc.read(4096)
                except Exception:
                    pass
                self._reschedule(nid, detail, attempts_hint=int(n["attempts"]))
                return
            except (urllib.error.URLError, OSError, TimeoutError) as exc:
                self._reschedule(
                    nid, f"connection-error: {type(exc).__name__}: {exc}",
                    attempts_hint=int(n["attempts"]),
                )
                return

            if 200 <= status < 300:
                self._mark_delivered(conn, nid)
            else:
                self._reschedule(nid, f"HTTP {status}", attempts_hint=int(n["attempts"]))
        finally:
            conn.close()

    def _mark_delivered(self, conn: sqlite3.Connection, nid: str) -> None:
        cur = conn.execute(
            "UPDATE alert_notification"
            " SET delivery_status = 'delivered', delivered_at = ?, "
            "     locked_by = NULL, locked_at = NULL, last_error = NULL"
            " WHERE notification_id = ? AND delivery_status = 'delivering'"
            "   AND locked_by = ?",
            (_now(), nid, self.worker_id),
        )
        if int(cur.rowcount or 0) == 0:
            # 租约已过期并被其他投递者接管：对方会给出最终结论，本进程不覆盖。
            pass

    def _reschedule(
        self, nid: str, error: str, attempts_hint: int | None
    ) -> None:
        """失败后按指数退避回到 pending；同一编号与内容下次原样重发。"""
        conn = self._connect_factory(self.db_path)
        try:
            if attempts_hint is None:
                row = conn.execute(
                    "SELECT attempts FROM alert_notification WHERE notification_id = ?",
                    (nid,),
                ).fetchone()
                attempts = int(row["attempts"]) if row else 1
            else:
                attempts = max(1, attempts_hint)
            delay = min(
                self.retry_max,
                self.retry_base * (2 ** max(0, attempts - 1)),
            )
            next_at = (_now_dt() + timedelta(seconds=delay)).isoformat()
            conn.execute(
                "UPDATE alert_notification"
                " SET delivery_status = 'pending', locked_by = NULL,"
                "     locked_at = NULL, last_error = ?, next_attempt_at = ?"
                " WHERE notification_id = ? AND delivery_status = 'delivering'"
                "   AND locked_by = ?",
                (error[:500], next_at, nid, self.worker_id),
            )
        finally:
            conn.close()


def worker_options_from_env() -> dict[str, float]:
    """从环境变量读取投递节奏（本地验证/演示可调小，生产用默认值）。"""
    def _f(name: str, default: float) -> float:
        raw = os.environ.get(name)
        if raw is None or raw == "":
            return default
        try:
            return float(raw)
        except ValueError:
            return default

    return {
        "poll_interval": _f("BILLING_ALERT_POLL", 0.1),
        "retry_base_seconds": _f("BILLING_ALERT_RETRY_BASE", 0.5),
        "retry_max_seconds": _f("BILLING_ALERT_RETRY_MAX", 10.0),
        "http_timeout_seconds": _f("BILLING_ALERT_HTTP_TIMEOUT", 8.0),
        "lock_stale_seconds": _f("BILLING_ALERT_LOCK_STALE", 30.0),
    }
