"""计费领域服务。

规则汇总（与需求逐条对应）：

1. 合约为每个结算月设置 N 个低价分钟，超出部分按高价计价；
   分钟、价格、金额一律整数。
2. 服务在"首次接受使用回执"时完成档位分配；重复回执 ID 幂等拒绝。
3. 回执明确使用月份与分钟数。月份已封账仍允许迟到回执：
   原账单不可变，新增只生成 late_usage 调整单。
4. 按回执撤销错记分钟：先释放该笔原先占用的高价分钟，再处理低价分钟；
   其他已记账回执绝不重新排档（只操作本回执占有的行）。
5. 撤销涉及已扣款（月份已封账）时：
   - 高价分钟无档位限制，退款责任随撤销确认；
   - 低价分钟进入 pending_release，必须收到模拟退款到账回执后才释放；
   - 退款草案逐分钟编号列条目；单次部分到账按到账回执指定的分钟编号
     映射，不能任意折算。
6. 释放出的低价档可被之后迟来的新使用占用，仅限同一合约、同一使用月
   （low_slot 行天然按 contract_id + usage_month 键控）。
7. 不同用量回执可并发：所有写路径走 BEGIN IMMEDIATE 串行化，
   low_slot 主键保证一个低价分钟不可能被卖两次。
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from typing import Any

from .store import immediate_tx


class BillingError(Exception):
    """业务错误，HTTP 层映射为 4xx。"""

    status = 400


class NotFound(BillingError):
    status = 404


class Conflict(BillingError):
    status = 409


class Forbidden(BillingError):
    """鉴权/所有权失败（如执行器提交不属于自己的凭证）。"""

    status = 403


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# 合约
# ---------------------------------------------------------------------------

def create_contract(
    conn: sqlite3.Connection,
    contract_id: str,
    low_price: int,
    high_price: int,
    low_quota: int,
) -> dict[str, Any]:
    if min(low_price, high_price, low_quota) < 0:
        raise BillingError("价格与配额必须为非负整数")
    with immediate_tx(conn):
        try:
            conn.execute(
                "INSERT INTO contract(contract_id, low_price, high_price, low_quota)"
                " VALUES (?, ?, ?, ?)",
                (contract_id, low_price, high_price, low_quota),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict(f"合约 {contract_id} 已存在") from exc
    return get_contract(conn, contract_id)


def get_contract(conn: sqlite3.Connection, contract_id: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM contract WHERE contract_id = ?", (contract_id,)
    ).fetchone()
    if row is None:
        raise NotFound(f"合约不存在: {contract_id}")
    return dict(row)


def _ensure_contract(conn: sqlite3.Connection, contract_id: str) -> dict[str, Any]:
    return get_contract(conn, contract_id)


def _is_closed(conn: sqlite3.Connection, contract_id: str, usage_month: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM bill WHERE contract_id = ? AND usage_month = ?",
        (contract_id, usage_month),
    ).fetchone() is not None


def _ensure_month_slots(
    conn: sqlite3.Connection, contract: dict[str, Any], usage_month: str
) -> None:
    """确保该合约-月份的 N 个低价档位行已初始化（幂等）。"""
    existing = conn.execute(
        "SELECT 1 FROM low_slot WHERE contract_id = ? AND usage_month = ? LIMIT 1",
        (contract["contract_id"], usage_month),
    ).fetchone()
    if existing is not None:
        return
    rows = [
        (contract["contract_id"], usage_month, slot_no, "available", None)
        for slot_no in range(1, contract["low_quota"] + 1)
    ]
    if rows:
        conn.executemany(
            "INSERT INTO low_slot(contract_id, usage_month, slot_no, status, receipt_id)"
            " VALUES (?, ?, ?, ?, ?)",
            rows,
        )


# ---------------------------------------------------------------------------
# 记账：首次接受使用回执时分配
# ---------------------------------------------------------------------------

def book_usage(
    conn: sqlite3.Connection,
    receipt_id: str,
    contract_id: str,
    usage_month: str,
    minutes: int,
) -> dict[str, Any]:
    if not isinstance(minutes, int) or minutes <= 0:
        raise BillingError("分钟数必须为正整数")
    _validate_month(usage_month)

    with immediate_tx(conn):
        return _book_usage_tx(
            conn, receipt_id, contract_id, usage_month, minutes
        )


def _book_usage_tx(
    conn: sqlite3.Connection,
    receipt_id: str,
    contract_id: str,
    usage_month: str,
    minutes: int,
) -> dict[str, Any]:
    """入账核心逻辑：必须在已开启的写事务内调用。

    批次终报结清复用本函数，使"真正入账时按现有计费规则"与旧接口完全一致：
    同样的档位分配、同样的封账后调整单、同样的整数金额口径。
    """
    contract = _ensure_contract(conn, contract_id)
    if conn.execute(
        "SELECT 1 FROM receipt WHERE receipt_id = ?", (receipt_id,)
    ).fetchone():
        raise Conflict(f"回执 {receipt_id} 已存在（幂等拒绝重复受理）")

    _ensure_month_slots(conn, contract, usage_month)

    # 只取 available 档：occupied / pending_release 均不可被占用。
    # 按 slot_no 升序取，保证分配确定、可复跑；退款释放回来的档位
    # 因编号较小会被优先复用。
    free = conn.execute(
        "SELECT slot_no FROM low_slot"
        " WHERE contract_id = ? AND usage_month = ? AND status = 'available'"
        " ORDER BY slot_no ASC",
        (contract_id, usage_month),
    ).fetchall()
    low_n = min(minutes, len(free))
    high_n = minutes - low_n
    chosen = [r["slot_no"] for r in free[:low_n]]

    low_amount = low_n * contract["low_price"]
    high_amount = high_n * contract["high_price"]
    total = low_amount + high_amount
    # 先插入回执（low_slot.receipt_id 有外键引用），再占用档位
    conn.execute(
        "INSERT INTO receipt(receipt_id, contract_id, usage_month, minutes,"
        " low_allocated, high_allocated, low_amount, high_amount, total_amount,"
        " status, cancel_kind, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', 'none', ?)",
        (
            receipt_id, contract_id, usage_month, minutes,
            low_n, high_n, low_amount, high_amount, total, _now(),
        ),
    )
    for slot_no in chosen:
        cur = conn.execute(
            "UPDATE low_slot SET status = 'occupied', receipt_id = ?"
            " WHERE contract_id = ? AND usage_month = ? AND slot_no = ?"
            " AND status = 'available'",
            (receipt_id, contract_id, usage_month, slot_no),
        )
        # 串行事务下不应发生，条件更新失败说明状态异常，直接报错而非双卖。
        if cur.rowcount != 1:
            raise Conflict("低价档位竞争失败，请重试")

    adjustment_id = None
    closed = _is_closed(conn, contract_id, usage_month)
    if closed:
        # 封账后的迟来使用：原账不动，只出调整单
        adjustment_id = f"adj-{receipt_id}"
        conn.execute(
            "INSERT INTO adjustment(adjustment_id, contract_id, usage_month,"
            " kind, receipt_id, low_minutes, high_minutes, amount, created_at)"
            " VALUES (?, ?, ?, 'late_usage', ?, ?, ?, ?, ?)",
            (
                adjustment_id, contract_id, usage_month, receipt_id,
                low_n, high_n, total, _now(),
            ),
        )

    result = {
        "receipt_id": receipt_id,
        "contract_id": contract_id,
        "usage_month": usage_month,
        "minutes": minutes,
        "low_allocated": low_n,
        "high_allocated": high_n,
        "low_amount": low_amount,
        "high_amount": high_amount,
        "total_amount": total,
        "low_slot_numbers": chosen,
        "already_closed": closed,
        "adjustment_id": adjustment_id,
    }

    # 对公汇款核销钩子：封账后迟到的正金额回执立即成为账项并参与核销；
    # 未封账回执等封账时由 close_month 统一成账。批次终报复用本函数，
    # 因此派工结算产生的回执走完全相同的账项/核销口径。
    from . import remittance

    remittance.on_usage_receipt_booked_tx(
        conn, receipt_id, contract_id, total, closed
    )
    return dict(result)


# ---------------------------------------------------------------------------
# 撤销：高价分钟优先，低价分钟视扣款状态释放或挂起
# ---------------------------------------------------------------------------

def cancel_receipt(
    conn: sqlite3.Connection, receipt_id: str
) -> dict[str, Any]:
    with immediate_tx(conn):
        row = conn.execute(
            "SELECT * FROM receipt WHERE receipt_id = ?", (receipt_id,)
        ).fetchone()
        if row is None:
            raise NotFound(f"回执不存在: {receipt_id}")
        receipt = dict(row)
        if receipt["status"] == "cancelled":
            raise Conflict(f"回执 {receipt_id} 已撤销，不可重复撤销")

        contract = _ensure_contract(conn, receipt["contract_id"])
        closed = _is_closed(conn, receipt["contract_id"], receipt["usage_month"])

        # 该回执占有的低价分钟（其他回执的行绝不触碰 => 不重新排档）
        owned_slots = conn.execute(
            "SELECT slot_no FROM low_slot"
            " WHERE receipt_id = ? AND status = 'occupied'"
            " ORDER BY slot_no ASC",
            (receipt_id,),
        ).fetchall()
        slot_nos = [r["slot_no"] for r in owned_slots]

        # 规则：先撤除该笔原先占用的高价分钟（高价无档位限制，直接计数撤销）。
        high_refund = receipt["high_amount"]

        refund_draft_id = None
        if not closed:
            # 未扣款：低价分钟立即释放，供同合约同月份后续回执占用
            cancel_kind = "unbilled"
            for slot_no in slot_nos:
                conn.execute(
                    "UPDATE low_slot SET status = 'available', receipt_id = NULL"
                    " WHERE contract_id = ? AND usage_month = ? AND slot_no = ?",
                    (receipt["contract_id"], receipt["usage_month"], slot_no),
                )
        else:
            # 已扣款：低价分钟进入 pending_release，等待模拟退款到账
            cancel_kind = "deducted"
            for slot_no in slot_nos:
                conn.execute(
                    "UPDATE low_slot SET status = 'pending_release'"
                    " WHERE contract_id = ? AND usage_month = ? AND slot_no = ?",
                    (receipt["contract_id"], receipt["usage_month"], slot_no),
                )

            refund_draft_id = f"draft-{receipt_id}"
            conn.execute(
                "INSERT INTO refund_draft(draft_id, contract_id, usage_month,"
                " receipt_id, high_refund, status, created_at)"
                " VALUES (?, ?, ?, ?, ?, 'pending', ?)",
                (
                    refund_draft_id,
                    receipt["contract_id"],
                    receipt["usage_month"],
                    receipt_id,
                    high_refund,
                    _now(),
                ),
            )
            conn.executemany(
                "INSERT INTO refund_item(draft_id, slot_no, amount, status)"
                " VALUES (?, ?, ?, 'pending')",
                [
                    (refund_draft_id, slot_no, contract["low_price"])
                    for slot_no in slot_nos
                ],
            )

            # 封账月撤销：原账不动，只出负数调整单（高价退款 + 低价待退款）
            cancellation_amount = -(receipt["total_amount"])
            conn.execute(
                "INSERT INTO adjustment(adjustment_id, contract_id, usage_month,"
                " kind, receipt_id, low_minutes, high_minutes, amount, created_at)"
                " VALUES (?, ?, ?, 'cancellation', ?, ?, ?, ?, ?)",
                (
                    f"adj-cancel-{receipt_id}",
                    receipt["contract_id"],
                    receipt["usage_month"],
                    receipt_id,
                    receipt["low_allocated"],
                    receipt["high_allocated"],
                    cancellation_amount,
                    _now(),
                ),
            )

        conn.execute(
            "UPDATE receipt SET status = 'cancelled', cancel_kind = ?,"
            " cancelled_at = ?, refund_draft_id = ? WHERE receipt_id = ?",
            (cancel_kind, _now(), refund_draft_id, receipt_id),
        )

        # 对公汇款核销钩子：撤销回执即撤销其账项——占用金额分别退回原汇款
        # 余额，并在同一事务内按统一顺序核销其他账项。
        from . import remittance

        recon = remittance.on_receipt_cancelled_tx(conn, receipt)

        return {
            "receipt_id": receipt_id,
            "cancel_kind": cancel_kind,
            "high_minutes_released": receipt["high_allocated"],
            "high_refund": high_refund,
            "low_minutes_released_now": 0 if closed else len(slot_nos),
            "low_minutes_pending_refund": len(slot_nos) if closed else 0,
            "released_slot_numbers": [] if closed else slot_nos,
            "pending_slot_numbers": slot_nos if closed else [],
            "refund_draft_id": refund_draft_id,
            "already_closed": closed,
            "reconciliation": recon,
        }


# ---------------------------------------------------------------------------
# 模拟退款到账：按草案分钟编号映射，部分到账只释放指定分钟
# ---------------------------------------------------------------------------

def register_refund_arrival(
    conn: sqlite3.Connection,
    arrival_id: str,
    draft_id: str,
    slot_nos: list[int],
) -> dict[str, Any]:
    if not slot_nos:
        raise BillingError("到账回执必须至少包含一个分钟编号")
    if len(set(slot_nos)) != len(slot_nos):
        raise BillingError("到账分钟编号不可重复")

    with immediate_tx(conn):
        if conn.execute(
            "SELECT 1 FROM refund_arrival WHERE arrival_id = ?", (arrival_id,)
        ).fetchone():
            raise Conflict(f"到账回执 {arrival_id} 已存在（幂等拒绝）")

        draft = conn.execute(
            "SELECT * FROM refund_draft WHERE draft_id = ?", (draft_id,)
        ).fetchone()
        if draft is None:
            raise NotFound(f"退款草案不存在: {draft_id}")
        draft = dict(draft)
        if draft["status"] == "completed":
            raise Conflict("退款草案已全部到账完成")

        amount = 0
        for slot_no in slot_nos:
            item = conn.execute(
                "SELECT * FROM refund_item WHERE draft_id = ? AND slot_no = ?",
                (draft_id, slot_no),
            ).fetchone()
            if item is None:
                # 草案中不存在的编号：拒绝，禁止任意折算到别的分钟
                raise BillingError(
                    f"分钟编号 {slot_no} 不在退款草案 {draft_id} 中，拒绝到账"
                )
            if dict(item)["status"] == "arrived":
                raise Conflict(f"分钟编号 {slot_no} 已到账，不可重复到账")
            amount += item["amount"]

            # 到账即释放该编号对应的低价分钟，恢复可占用（同合约同月份）
            cur = conn.execute(
                "UPDATE low_slot SET status = 'available', receipt_id = NULL"
                " WHERE contract_id = ? AND usage_month = ? AND slot_no = ?"
                " AND status = 'pending_release'",
                (draft["contract_id"], draft["usage_month"], slot_no),
            )
            if cur.rowcount != 1:
                raise Conflict(f"分钟 {slot_no} 状态异常，无法释放")
            conn.execute(
                "UPDATE refund_item SET status = 'arrived', arrived_at = ?"
                " WHERE draft_id = ? AND slot_no = ?",
                (_now(), draft_id, slot_no),
            )

        conn.execute(
            "INSERT INTO refund_arrival(arrival_id, draft_id, slot_nos, amount,"
            " created_at) VALUES (?, ?, ?, ?, ?)",
            (arrival_id, draft_id, json.dumps(slot_nos), amount, _now()),
        )

        remaining = conn.execute(
            "SELECT COUNT(*) AS c FROM refund_item"
            " WHERE draft_id = ? AND status = 'pending'",
            (draft_id,),
        ).fetchone()["c"]
        if remaining == 0:
            conn.execute(
                "UPDATE refund_draft SET status = 'completed' WHERE draft_id = ?",
                (draft_id,),
            )

        return {
            "arrival_id": arrival_id,
            "draft_id": draft_id,
            "arrived_slot_numbers": list(slot_nos),
            "arrived_amount": amount,
            "remaining_pending_slots": remaining,
            "draft_status": "completed" if remaining == 0 else "pending",
        }


# ---------------------------------------------------------------------------
# 封账
# ---------------------------------------------------------------------------

def close_month(
    conn: sqlite3.Connection, contract_id: str, usage_month: str
) -> dict[str, Any]:
    _validate_month(usage_month)
    with immediate_tx(conn):
        _ensure_contract(conn, contract_id)
        if _is_closed(conn, contract_id, usage_month):
            raise Conflict(f"{contract_id} {usage_month} 已封账，账单不可变")

        rows = conn.execute(
            "SELECT COALESCE(SUM(low_allocated),0)  AS low_minutes,"
            " COALESCE(SUM(high_allocated),0) AS high_minutes,"
            " COALESCE(SUM(total_amount),0)   AS total_amount"
            " FROM receipt"
            " WHERE contract_id = ? AND usage_month = ? AND status = 'open'",
            (contract_id, usage_month),
        ).fetchone()
        conn.execute(
            "INSERT INTO bill(contract_id, usage_month, closed_at, low_minutes,"
            " high_minutes, total_amount) VALUES (?, ?, ?, ?, ?, ?)",
            (
                contract_id, usage_month, _now(),
                rows["low_minutes"], rows["high_minutes"], rows["total_amount"],
            ),
        )
        # 封账即把该月每张正金额在册回执固化为一笔应收账项，
        # 并立即用合约内现有汇款可用余额按规则核销（同一事务）。
        from . import remittance

        remittance.on_month_closed_tx(conn, contract_id, usage_month)

        bill = conn.execute(
            "SELECT * FROM bill WHERE contract_id = ? AND usage_month = ?",
            (contract_id, usage_month),
        ).fetchone()
        return dict(bill)


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------

def get_slots(
    conn: sqlite3.Connection, contract_id: str, usage_month: str
) -> dict[str, Any]:
    """占档查询：逐分钟编号返回状态与占用回执。"""
    _ensure_contract(conn, contract_id)
    _validate_month(usage_month)
    rows = conn.execute(
        "SELECT slot_no, status, receipt_id FROM low_slot"
        " WHERE contract_id = ? AND usage_month = ? ORDER BY slot_no ASC",
        (contract_id, usage_month),
    ).fetchall()
    slots = [dict(r) for r in rows]
    summary = {
        "available": sum(1 for s in slots if s["status"] == "available"),
        "occupied": sum(1 for s in slots if s["status"] == "occupied"),
        "pending_release": sum(
            1 for s in slots if s["status"] == "pending_release"
        ),
    }
    return {
        "contract_id": contract_id,
        "usage_month": usage_month,
        "summary": summary,
        "slots": slots,
    }


def get_current_payable(
    conn: sqlite3.Connection, contract_id: str, usage_month: str
) -> dict[str, Any]:
    """当月最新应付。

    - 未封账：在册（未撤销）回执金额合计；
    - 已封账：原账单金额 + 封账后全部调整单净额
      （迟来使用为正、撤销为负；低价退款未到账也已在撤销调整中挂账，
      另以 pending_refund 字段单独披露在途退款责任）。
    """
    _ensure_contract(conn, contract_id)
    _validate_month(usage_month)

    receipt_agg = conn.execute(
        "SELECT COALESCE(SUM(low_allocated),0)  AS low_minutes,"
        " COALESCE(SUM(high_allocated),0) AS high_minutes,"
        " COALESCE(SUM(low_amount),0)     AS low_amount,"
        " COALESCE(SUM(high_amount),0)    AS high_amount,"
        " COALESCE(SUM(total_amount),0)   AS total_amount"
        " FROM receipt"
        " WHERE contract_id = ? AND usage_month = ? AND status = 'open'",
        (contract_id, usage_month),
    ).fetchone()

    adj_agg = conn.execute(
        "SELECT COALESCE(SUM(low_minutes),0)  AS low_minutes,"
        " COALESCE(SUM(high_minutes),0) AS high_minutes,"
        " COALESCE(SUM(amount),0)       AS amount"
        " FROM adjustment WHERE contract_id = ? AND usage_month = ?",
        (contract_id, usage_month),
    ).fetchone()

    pending_refund = conn.execute(
        "SELECT COALESCE(SUM(i.amount),0) AS low_refund_pending,"
        " COUNT(*) AS pending_items"
        " FROM refund_item i JOIN refund_draft d ON d.draft_id = i.draft_id"
        " WHERE d.contract_id = ? AND d.usage_month = ? AND i.status = 'pending'",
        (contract_id, usage_month),
    ).fetchone()

    bill_row = conn.execute(
        "SELECT total_amount AS bill_total FROM bill"
        " WHERE contract_id = ? AND usage_month = ?",
        (contract_id, usage_month),
    ).fetchone()

    closed = bill_row is not None
    if not closed:
        payable = receipt_agg["total_amount"]
        components = {
            "bill_total": None,
            "open_receipts_total": receipt_agg["total_amount"],
            "adjustments_total": 0,
        }
    else:
        payable = bill_row["bill_total"] + adj_agg["amount"]
        components = {
            "bill_total": bill_row["bill_total"],
            "open_receipts_total": receipt_agg["total_amount"],
            "adjustments_total": adj_agg["amount"],
        }

    return {
        "contract_id": contract_id,
        "usage_month": usage_month,
        "is_closed": closed,
        "payable_amount": payable,
        "components": components,
        "open_receipts": {
            "low_minutes": receipt_agg["low_minutes"],
            "high_minutes": receipt_agg["high_minutes"],
            "low_amount": receipt_agg["low_amount"],
            "high_amount": receipt_agg["high_amount"],
        },
        "adjustments": {
            "low_minutes": adj_agg["low_minutes"],
            "high_minutes": adj_agg["high_minutes"],
            "amount": adj_agg["amount"],
        },
        "pending_refund": {
            "low_minutes": pending_refund["pending_items"],
            "low_refund_amount": pending_refund["low_refund_pending"],
        },
    }


def list_pending_refunds(
    conn: sqlite3.Connection, contract_id: str | None = None
) -> list[dict[str, Any]]:
    """未完成退款：所有 pending 草案及其逐分钟条目状态。"""
    sql = (
        "SELECT d.* FROM refund_draft d WHERE d.status = 'pending'"
        + (" AND d.contract_id = ?" if contract_id else "")
        + " ORDER BY d.created_at ASC"
    )
    params = (contract_id,) if contract_id else ()
    drafts = [dict(r) for r in conn.execute(sql, params).fetchall()]
    for draft in drafts:
        items = conn.execute(
            "SELECT slot_no, amount, status, arrived_at FROM refund_item"
            " WHERE draft_id = ? ORDER BY slot_no ASC",
            (draft["draft_id"],),
        ).fetchall()
        draft["items"] = [dict(r) for r in items]
        draft["pending_slot_nos"] = [
            i["slot_no"] for i in draft["items"] if i["status"] == "pending"
        ]
        draft["arrived_slot_nos"] = [
            i["slot_no"] for i in draft["items"] if i["status"] == "arrived"
        ]
    return drafts


def list_bills(
    conn: sqlite3.Connection,
    contract_id: str,
    usage_month: str | None = None,
) -> list[dict[str, Any]]:
    """此前结账单（封账快照）及其调整单；原账单字段永不修改。"""
    sql = "SELECT * FROM bill WHERE contract_id = ?"
    params: list[Any] = [contract_id]
    if usage_month:
        sql += " AND usage_month = ?"
        params.append(usage_month)
    sql += " ORDER BY usage_month ASC"
    bills = [dict(r) for r in conn.execute(sql, params).fetchall()]
    for bill in bills:
        adjustments = conn.execute(
            "SELECT adjustment_id, kind, receipt_id, low_minutes, high_minutes,"
            " amount, created_at FROM adjustment"
            " WHERE contract_id = ? AND usage_month = ? ORDER BY created_at ASC",
            (contract_id, bill["usage_month"]),
        ).fetchall()
        bill["adjustments"] = [dict(r) for r in adjustments]
        bill["adjustments_total"] = sum(a["amount"] for a in bill["adjustments"])
        bill["latest_payable"] = bill["total_amount"] + bill["adjustments_total"]
    return bills


def list_receipts(
    conn: sqlite3.Connection, contract_id: str, usage_month: str | None = None
) -> list[dict[str, Any]]:
    sql = "SELECT * FROM receipt WHERE contract_id = ?"
    params: list[Any] = [contract_id]
    if usage_month:
        sql += " AND usage_month = ?"
        params.append(usage_month)
    sql += " ORDER BY created_at ASC"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def _validate_month(usage_month: str) -> None:
    """严格 YYYY-MM 校验，防止任意字符串污染键。"""
    try:
        datetime.strptime(usage_month, "%Y-%m")
    except (ValueError, TypeError) as exc:
        raise BillingError("usage_month 必须为 YYYY-MM 格式") from exc
