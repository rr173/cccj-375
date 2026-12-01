"""按批次预算派工的领域服务。

规则汇总（与需求逐条对应）：

1. 建批次指定现有合约、使用月与整数费用上限；一批任务共享该上限。
2. 派工申请提供批次、任务、请求号、执行器、正整数分钟上限与租期（秒）。
   每次获准按 分钟上限 × 合约两档单价中较高者 预留预算；预留只是金额冻结，
   绝不占用低价档位（终报真正入账时才走既有记账规则）。
3. 批次内"已确认入账金额 + 所有尚未结清的预留"不得超过费用上限，
   并发申请同样受限——所有写路径 BEGIN IMMEDIATE 串行化，在同一事务内
   计算合计并插入，多放预算在数据库层即不可能。
4. 请求号幂等：原样重发取回原凭证；改变参数重用请求号报 409 冲突。
5. 同一任务同一时刻至多一个有效派工凭证；到期或终报受理即停止授权。
   租约到期未收到终报时，任务可在剩余预算内换人重试，旧尝试保留预留。
6. 执行器凭自己的授权提交本次尝试的最终用量与成功/失败结果；用量可为零，
   不得超过获准分钟数；非本人凭证提交报 403。
7. 终报受理时凭证仍有效且结果为成功，任务即结束，后续不得派工。
   过期凭证的终报只结算该次用量，不能结束任务、不能改变接手者的凭证。
8. 每次尝试只受理一份终报：原样重发返回同一结算结果或当前进度，
   内容冲突报 409。
9. 非零用量按"真正入账时"的现有计费规则形成一张使用回执；终报可先返回
   处理中，结清后可查到实际金额与回执，预算中的预留由实际金额替代。
   零用量当场结清为零且不生成回执。
10. 重发、并发、进程重启不重复收费、不丢失已受理终报、不多放预算：
    终报落库即持久；processing 终报由结算器（含重启后首轮）按确定性
    回执 ID 幂等入账，回执主键兜底杜绝重复收费。
11. 批次确认耗用以该次入账金额为准并冻结在终报上；旧接口直接提交的回执、
    日后的退款均不计入批次预算（也不减少已确认金额）。
"""
from __future__ import annotations

import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from . import service
from .store import immediate_tx

# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------


def _now_dt() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def _parse_iso(value: str) -> datetime:
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:  # 防御：历史数据若为朴素时间则按 UTC 解释
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _positive_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise service.BillingError(f"{field} 必须为正整数")
    return value


def _non_negative_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise service.BillingError(f"{field} 必须为非负整数")
    return value


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise service.BillingError(f"{field} 必须为非空字符串")
    return value


# ---------------------------------------------------------------------------
# 批次
# ---------------------------------------------------------------------------


def create_batch(
    conn: sqlite3.Connection,
    batch_id: str,
    contract_id: str,
    usage_month: str,
    budget_cap: int,
) -> dict[str, Any]:
    _text(batch_id, "batch_id")
    service._validate_month(usage_month)
    _non_negative_int(budget_cap, "budget_cap")
    with immediate_tx(conn):
        # 合约必须已存在
        service.get_contract(conn, contract_id)
        now = _iso(_now_dt())
        try:
            conn.execute(
                "INSERT INTO batch(batch_id, contract_id, usage_month,"
                " budget_cap, created_at) VALUES (?, ?, ?, ?, ?)",
                (batch_id, contract_id, usage_month, budget_cap, now),
            )
        except sqlite3.IntegrityError as exc:
            raise service.Conflict(f"批次 {batch_id} 已存在") from exc
        return get_batch(conn, batch_id)


def _get_batch_row(conn: sqlite3.Connection, batch_id: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM batch WHERE batch_id = ?", (batch_id,)
    ).fetchone()
    if row is None:
        raise service.NotFound(f"批次不存在: {batch_id}")
    return row


def _batch_totals(
    conn: sqlite3.Connection, batch_id: str
) -> tuple[int, int]:
    """返回 (已确认入账金额, 尚未结清的预留合计)。

    - 已确认：该批次全部已结清终报冻结的实际入账金额（零用量为 0）。
      冻结在终报上，回执日后被撤销/退款不改变批次预算口径。
    - 未结清预留：终报尚未结清（active 凭证的预留 + processing 终报对应
      尝试的预留）。已结清尝试的预留已被实际金额替代，不再计入。
    """
    confirmed = conn.execute(
        "SELECT COALESCE(SUM(t.settled_amount), 0) AS c"
        " FROM terminal_report t JOIN dispatch d ON d.dispatch_id = t.dispatch_id"
        " WHERE d.batch_id = ? AND t.status = 'settled'",
        (batch_id,),
    ).fetchone()["c"]
    outstanding = conn.execute(
        "SELECT COALESCE(SUM(d.reserved_amount), 0) AS c"
        " FROM dispatch d LEFT JOIN terminal_report t"
        " ON t.dispatch_id = d.dispatch_id"
        " WHERE d.batch_id = ?"
        " AND (t.dispatch_id IS NULL OR t.status = 'processing')",
        (batch_id,),
    ).fetchone()["c"]
    return int(confirmed), int(outstanding)


# ---------------------------------------------------------------------------
# 派工申请
# ---------------------------------------------------------------------------


def request_dispatch(
    conn: sqlite3.Connection,
    batch_id: str,
    task_id: str,
    request_no: str,
    executor_id: str,
    minute_limit: int,
    lease_seconds: int,
) -> dict[str, Any]:
    _text(batch_id, "batch_id")
    _text(task_id, "task_id")
    _text(request_no, "request_no")
    _text(executor_id, "executor_id")
    minute_limit = _positive_int(minute_limit, "minute_limit")
    lease_seconds = _positive_int(lease_seconds, "lease_seconds")

    with immediate_tx(conn):
        batch = dict(_get_batch_row(conn, batch_id))
        contract = service.get_contract(conn, batch["contract_id"])

        # 幂等：请求号全局唯一。原样重发取回原凭证，改参数则冲突。
        existing = conn.execute(
            "SELECT * FROM dispatch WHERE request_no = ?", (request_no,)
        ).fetchone()
        if existing is not None:
            fingerprint = (
                batch_id, task_id, executor_id, minute_limit, lease_seconds
            )
            old = dict(existing)
            old_fingerprint = (
                old["batch_id"], old["task_id"], old["executor_id"],
                old["minute_limit"], old["lease_seconds"],
            )
            if fingerprint != old_fingerprint:
                raise service.Conflict(
                    f"请求号 {request_no} 已用于不同参数的派工申请"
                )
            dto = _attempt_dto(conn, old)
            dto["idempotent_replay"] = True
            return dto

        # 任务行：首次派工时创建；已结束的任务不得再派工
        task_row = conn.execute(
            "SELECT * FROM task WHERE batch_id = ? AND task_id = ?",
            (batch_id, task_id),
        ).fetchone()
        if task_row is None:
            now = _iso(_now_dt())
            conn.execute(
                "INSERT INTO task(batch_id, task_id, status, created_at,"
                " updated_at) VALUES (?, ?, 'running', ?, ?)",
                (batch_id, task_id, now, now),
            )
        elif dict(task_row)["status"] == "succeeded":
            raise service.Conflict(
                f"任务 {task_id} 已成功结束，不得再派工"
            )

        # 同一任务同一时刻至多一个有效凭证：未到期且未受理终报者有效
        active = conn.execute(
            "SELECT dispatch_id FROM dispatch"
            " WHERE batch_id = ? AND task_id = ? AND status = 'active'"
            " AND expires_at > ?",
            (batch_id, task_id, _iso(_now_dt())),
        ).fetchone()
        if active is not None:
            raise service.Conflict(
                f"任务 {task_id} 已有有效派工凭证 {active['dispatch_id']}，"
                "须待其到期或终报受理后才能再次派工"
            )

        # 预留按两档单价中较高的一档；不占用低价档位
        unit = max(contract["low_price"], contract["high_price"])
        reserved = minute_limit * unit

        confirmed, outstanding = _batch_totals(conn, batch_id)
        if confirmed + outstanding + reserved > batch["budget_cap"]:
            raise service.Conflict(
                f"预算不足：已确认 {confirmed} + 未结清预留 {outstanding}"
                f" + 本次预留 {reserved} 超过批次上限 {batch['budget_cap']}"
            )

        now_dt = _now_dt()
        expires_dt = now_dt + timedelta(seconds=lease_seconds)
        dispatch_id = f"dp-{batch_id}-{task_id}-{request_no}"
        try:
            conn.execute(
                "INSERT INTO dispatch(dispatch_id, request_no, batch_id,"
                " task_id, executor_id, minute_limit, lease_seconds,"
                " expires_at, reserved_amount, status, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?)",
                (
                    dispatch_id, request_no, batch_id, task_id, executor_id,
                    minute_limit, lease_seconds, _iso(expires_dt),
                    reserved, _iso(now_dt),
                ),
            )
        except sqlite3.IntegrityError as exc:
            # 并发下请求号/凭证竞争，统一按冲突处理
            raise service.Conflict("派工申请竞争失败，请重试") from exc

        row = conn.execute(
            "SELECT * FROM dispatch WHERE dispatch_id = ?", (dispatch_id,)
        ).fetchone()
        dto = _attempt_dto(conn, dict(row))
        dto["idempotent_replay"] = False
        return dto


# ---------------------------------------------------------------------------
# 终报
# ---------------------------------------------------------------------------


def submit_terminal_report(
    conn: sqlite3.Connection,
    dispatch_id: str,
    executor_id: str,
    minutes: int,
    result: str,
) -> dict[str, Any]:
    _text(dispatch_id, "dispatch_id")
    _text(executor_id, "executor_id")
    minutes = _non_negative_int(minutes, "minutes")
    if result not in ("success", "failure"):
        raise service.BillingError("result 必须为 success 或 failure")

    with immediate_tx(conn):
        row = conn.execute(
            "SELECT * FROM dispatch WHERE dispatch_id = ?", (dispatch_id,)
        ).fetchone()
        if row is None:
            raise service.NotFound(f"派工凭证不存在: {dispatch_id}")
        dispatch = dict(row)

        if dispatch["executor_id"] != executor_id:
            raise service.Forbidden(
                f"执行器 {executor_id} 无权操作凭证 {dispatch_id}"
                f"（授权执行器为 {dispatch['executor_id']}）"
            )
        if minutes > dispatch["minute_limit"]:
            raise service.BillingError(
                f"终报用量 {minutes} 超过获准分钟上限"
                f" {dispatch['minute_limit']}"
            )

        # 每次尝试只受理一份终报：原样重发返回当前进度，冲突内容拒绝
        existing = conn.execute(
            "SELECT * FROM terminal_report WHERE dispatch_id = ?",
            (dispatch_id,),
        ).fetchone()
        if existing is not None:
            old = dict(existing)
            if (
                old["executor_id"] == executor_id
                and old["minutes"] == minutes
                and old["result"] == result
            ):
                return _report_dto(conn, dispatch, old)
            raise service.Conflict(
                f"凭证 {dispatch_id} 已受理内容不同的终报，拒绝冲突重发"
            )

        now = _iso(_now_dt())
        still_valid = (
            dispatch["status"] == "active"
            and _parse_iso(dispatch["expires_at"]) > _now_dt()
        )

        if minutes == 0:
            # 零用量：当场结清为零，不生成回执，预留由 0 替代
            conn.execute(
                "INSERT INTO terminal_report(dispatch_id, executor_id,"
                " minutes, result, status, accepted_when_valid, receipt_id,"
                " settled_amount, created_at, settled_at)"
                " VALUES (?, ?, ?, ?, 'settled', ?, NULL, 0, ?, ?)",
                (
                    dispatch_id, executor_id, 0, result,
                    1 if still_valid else 0, now, now,
                ),
            )
        else:
            # 非零用量：先持久化受理事实，稍后由结算器按现有计费规则入账
            conn.execute(
                "INSERT INTO terminal_report(dispatch_id, executor_id,"
                " minutes, result, status, accepted_when_valid,"
                " created_at)"
                " VALUES (?, ?, ?, ?, 'processing', ?, ?)",
                (
                    dispatch_id, executor_id, minutes, result,
                    1 if still_valid else 0, now,
                ),
            )

        # 终报受理即停止授权（无论到期与否、成功与否）
        conn.execute(
            "UPDATE dispatch SET status = 'reported' WHERE dispatch_id = ?",
            (dispatch_id,),
        )

        # 仅"受理时凭证仍有效且结果为成功"才能结束任务
        if still_valid and result == "success":
            conn.execute(
                "UPDATE task SET status = 'succeeded',"
                " succeeded_dispatch_id = ?, updated_at = ?"
                " WHERE batch_id = ? AND task_id = ?",
                (dispatch_id, now, dispatch["batch_id"], dispatch["task_id"]),
            )

        report = conn.execute(
            "SELECT * FROM terminal_report WHERE dispatch_id = ?",
            (dispatch_id,),
        ).fetchone()
        return _report_dto(conn, dispatch, dict(report))


def settle_processing_reports(conn: sqlite3.Connection) -> int:
    """把所有 processing 终报按现有计费规则结清，返回本次结清条数。

    可在任意时刻（含进程重启后首轮）安全重复执行：
    - 终报/回执均为确定性 ID，回执主键与终报状态条件更新共同兜底；
    - 入账、终报转 settled 在同一 IMMEDIATE 事务内，失败整体回滚，
      不会出现"已收费但终报仍 processing"或其反面。
    """
    rows = conn.execute(
        "SELECT t.*, d.batch_id FROM terminal_report t"
        " JOIN dispatch d ON d.dispatch_id = t.dispatch_id"
        " WHERE t.status = 'processing'"
    ).fetchall()
    settled = 0
    for r in rows:
        report = dict(r)
        with immediate_tx(conn):
            locked = conn.execute(
                "SELECT * FROM terminal_report WHERE dispatch_id = ?",
                (report["dispatch_id"],),
            ).fetchone()
            if locked is None or dict(locked)["status"] != "processing":
                continue  # 已被其他结算者处理
            batch = dict(
                _get_batch_row(conn, report["batch_id"])
            )
            receipt_id = f"rcpt-{report['dispatch_id']}"
            # 真正入账时按现有计费规则（档位分配/封账调整单完全复用）
            receipt = service._book_usage_tx(
                conn,
                receipt_id,
                batch["contract_id"],
                batch["usage_month"],
                report["minutes"],
            )
            conn.execute(
                "UPDATE terminal_report SET status = 'settled',"
                " receipt_id = ?, settled_amount = ?, settled_at = ?"
                " WHERE dispatch_id = ? AND status = 'processing'",
                (
                    receipt_id,
                    receipt["total_amount"],
                    _iso(_now_dt()),
                    report["dispatch_id"],
                ),
            )
            settled += 1
    return settled


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------


def _report_dto(
    conn: sqlite3.Connection,
    dispatch: dict[str, Any],
    report: sqlite3.Row | dict[str, Any] | None,
) -> dict[str, Any]:
    if report is None:
        return {"status": "none"}
    report = dict(report)
    return {
        "status": report["status"],  # none / processing / settled
        "executor_id": report["executor_id"],
        "minutes": report["minutes"],
        "result": report["result"],
        "accepted_when_valid": bool(report["accepted_when_valid"]),
        "receipt_id": report["receipt_id"],
        "settled_amount": report["settled_amount"],
        "created_at": report["created_at"],
        "settled_at": report["settled_at"],
    }


def _attempt_dto(
    conn: sqlite3.Connection, dispatch: dict[str, Any]
) -> dict[str, Any]:
    report_row = conn.execute(
        "SELECT * FROM terminal_report WHERE dispatch_id = ?",
        (dispatch["dispatch_id"],),
    ).fetchone()
    report = dict(report_row) if report_row is not None else None
    now = _now_dt()
    credential_valid = (
        dispatch["status"] == "active"
        and _parse_iso(dispatch["expires_at"]) > now
    )
    # 授权是否已停止：到期或终报受理
    authorization_open = credential_valid
    dto = {
        "dispatch_id": dispatch["dispatch_id"],
        "request_no": dispatch["request_no"],
        "batch_id": dispatch["batch_id"],
        "task_id": dispatch["task_id"],
        "executor_id": dispatch["executor_id"],
        "minute_limit": dispatch["minute_limit"],
        "lease_seconds": dispatch["lease_seconds"],
        "expires_at": dispatch["expires_at"],
        "reserved_amount": dispatch["reserved_amount"],
        "dispatch_status": dispatch["status"],      # active / reported
        "credential_valid": credential_valid,        # 实时判定
        "authorization_open": authorization_open,
        "created_at": dispatch["created_at"],
        "terminal_report": _report_dto(conn, dispatch, report),
    }
    if report is not None:
        dto["settled_amount"] = report["settled_amount"]
        dto["receipt_id"] = report["receipt_id"]
    return dto


def get_dispatch(conn: sqlite3.Connection, dispatch_id: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM dispatch WHERE dispatch_id = ?", (dispatch_id,)
    ).fetchone()
    if row is None:
        raise service.NotFound(f"派工凭证不存在: {dispatch_id}")
    return _attempt_dto(conn, dict(row))


def get_task(
    conn: sqlite3.Connection, batch_id: str, task_id: str
) -> dict[str, Any]:
    task_row = conn.execute(
        "SELECT * FROM task WHERE batch_id = ? AND task_id = ?",
        (batch_id, task_id),
    ).fetchone()
    if task_row is None:
        raise service.NotFound(f"任务不存在: {batch_id}/{task_id}")
    task = dict(task_row)
    attempts_rows = conn.execute(
        "SELECT * FROM dispatch WHERE batch_id = ? AND task_id = ?"
        " ORDER BY created_at ASC, rowid ASC",
        (batch_id, task_id),
    ).fetchall()
    attempts = [_attempt_dto(conn, dict(r)) for r in attempts_rows]
    return {
        "batch_id": batch_id,
        "task_id": task_id,
        "status": task["status"],
        "succeeded_dispatch_id": task["succeeded_dispatch_id"],
        "attempt_count": len(attempts),
        "attempts": attempts,
    }


def get_batch(conn: sqlite3.Connection, batch_id: str) -> dict[str, Any]:
    batch = dict(_get_batch_row(conn, batch_id))
    confirmed, outstanding = _batch_totals(conn, batch_id)
    task_rows = conn.execute(
        "SELECT * FROM task WHERE batch_id = ?"
        " ORDER BY created_at ASC, rowid ASC",
        (batch_id,),
    ).fetchall()
    tasks = []
    for trow in task_rows:
        t = dict(trow)
        attempts_rows = conn.execute(
            "SELECT * FROM dispatch WHERE batch_id = ? AND task_id = ?"
            " ORDER BY created_at ASC, rowid ASC",
            (batch_id, t["task_id"]),
        ).fetchall()
        attempts = [_attempt_dto(conn, dict(r)) for r in attempts_rows]
        reserved_open = sum(
            a["reserved_amount"]
            for a in attempts
            if a["terminal_report"]["status"] in ("none", "processing")
        )
        confirmed_task = sum(
            a["settled_amount"]
            for a in attempts
            if a["terminal_report"]["status"] == "settled"
        )
        tasks.append({
            "task_id": t["task_id"],
            "status": t["status"],
            "succeeded_dispatch_id": t["succeeded_dispatch_id"],
            "attempt_count": len(attempts),
            "reserved_outstanding": reserved_open,
            "confirmed_amount": confirmed_task,
            "attempts": attempts,
        })
    return {
        "batch_id": batch_id,
        "contract_id": batch["contract_id"],
        "usage_month": batch["usage_month"],
        "budget_cap": batch["budget_cap"],
        "created_at": batch["created_at"],
        "confirmed_amount": confirmed,
        "reserved_outstanding": outstanding,
        "available_budget": batch["budget_cap"] - confirmed - outstanding,
        "task_count": len(tasks),
        "tasks": tasks,
    }


def list_batches(conn: sqlite3.Connection) -> dict[str, Any]:
    rows = conn.execute(
        "SELECT batch_id FROM batch ORDER BY created_at ASC, rowid ASC"
    ).fetchall()
    return {"batches": [get_batch(conn, r["batch_id"]) for r in rows]}


# ---------------------------------------------------------------------------
# 后台结算器：终报可先返回处理中，结清后可查到实际金额与回执
# ---------------------------------------------------------------------------


class SettlementWorker:
    """轮询结清 processing 终报的后台线程。

    进程重启后首轮即兜底续结，保证已受理终报不丢失、不重复收费。
    """

    def __init__(
        self,
        db_path: str,
        interval_seconds: float = 0.05,
        connect_factory=None,
    ) -> None:
        self.db_path = db_path
        self.interval = interval_seconds
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        # 延迟导入避免循环依赖
        from .store import connect as _connect

        self._connect_factory = connect_factory or _connect

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run, name="batch-settlement-worker", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

    def _run(self) -> None:
        conn = self._connect_factory(self.db_path)
        try:
            while not self._stop.is_set():
                try:
                    settle_processing_reports(conn)
                except Exception as exc:  # 单轮失败不杀死线程，下轮重试
                    print(f"[settlement-worker] retry after error: {exc}")
                self._stop.wait(self.interval)
            # 停止前再尽力结清一轮
            try:
                settle_processing_reports(conn)
            except Exception:
                pass
        finally:
            conn.close()
