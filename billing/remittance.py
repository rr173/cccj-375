"""对公汇款核销领域服务。

业务规则（与需求逐条对应）：

1. 账项（receivable_item）：每张**正金额**用量回执在所属月份封账时成为一笔
   应收账项；封账后迟到入账的正金额回执立即成为账项；撤销用量回执时撤销其账项
   （已占用的核销全部撤回、金额分别退回原汇款余额，再按规则核销其他账项）。
   模拟退款到账仍只走既有档位规则，不是汇款冲回，不进本模块。
2. 旧库开通：init_db 时幂等回填"当时已封账、未撤销的正金额回执"，视为此前
   从未登记过汇款（bank_txn/recon_ledger 均为新表，天然为空）。
3. 登记：到账与冲回各提供独立银行流水号与正整数金额；冲回还须提供原汇款
   流水号。流水号全局幂等——原样重发返回原登记结果且不再动账；异参重用 409。
4. 核销顺序：每次"到账 / 冲回 / 应收增加 / 账项撤销"后，在同一事务内运行
   增量核销引擎——汇款按到账首次登记顺序（bank_txn.seq）使用可用余额，
   账项按使用月升序、同月按回执编号（receipt_id）升序核销欠款，可拆分；
   已有核销分录保持有效，哪怕后来才出现更早月份的账项（引擎只追加新分录）。
5. 冲回：累计冲回不得超过原汇款金额；冲回先消耗该笔未核销余额，不足时从
   该笔汇款**最新发生的核销**开始 LIFO 撤回，允许部分撤回；其他有效核销保留；
   撤回后引擎用剩余可用汇款填补重新出现的欠款。
6. 审计：recon_ledger 只追加记录每笔 writeoff / withdraw 的金额、原汇款、
   账项与触发原因；每笔汇款的实收净额、未核销余额与每个账项的欠款、资金来源
   均可由台账精确还原；所有写路径 BEGIN IMMEDIATE 串行化、事件与分录同事务
   提交，并发/重启后不存在半笔核销、重复使用同一资金或找不到来源的账项。

金额全部为整数；仅依赖标准库与既有 store/service。
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from typing import Any

from . import service
from .store import immediate_tx, read_tx

# -- 触发原因码（持久化在 recon_ledger.reason） -----------------------------

REASON_ARRIVAL = "remittance_arrival"        # 汇款到账触发核销
REASON_MONTH_CLOSED = "month_closed"         # 月份封账批量生成账项
REASON_LATE_RECEIPT = "late_after_close"     # 封账后迟到回执立即成账
REASON_RECEIPT_CANCELLED = "receivable_cancelled"  # 账项撤销退回后重新核销
REASON_BANK_REVERSAL = "bank_reversal"       # 银行冲回撤回并补核销
REASON_LEGACY_BACKFILL = "legacy_backfill"   # 旧库回填账项（不触发核销）

REASON_DESC: dict[str, str] = {
    REASON_ARRIVAL: "对公汇款到账",
    REASON_MONTH_CLOSED: "月份封账形成应收账项",
    REASON_LATE_RECEIPT: "封账后迟到回执入账",
    REASON_RECEIPT_CANCELLED: "账项撤销，资金退回并再次核销",
    REASON_BANK_REVERSAL: "银行冲回，撤回核销并补核销",
    REASON_LEGACY_BACKFILL: "旧库开通补登账项",
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise service.BillingError(f"{field} 必须为非空字符串")
    return value.strip()


def _positive_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise service.BillingError(f"{field} 必须为正整数")
    return value


# ---------------------------------------------------------------------------
# 旧库回填
# ---------------------------------------------------------------------------

def backfill_legacy_receivables(conn: sqlite3.Connection) -> int:
    """把旧库中"已封账、未撤销的正金额回执"补登为账项。

    幂等：receivable_item.receipt_id 为主键，重复执行 ON CONFLICT DO NOTHING。
    回填不产生任何核销（新功能表中尚无汇款）；返回本次新插入行数。
    """
    with immediate_tx(conn):
        cur = conn.execute(
            "INSERT INTO receivable_item(receipt_id, contract_id, usage_month,"
            " amount, status, created_reason, created_at)"
            " SELECT r.receipt_id, r.contract_id, r.usage_month,"
            " r.total_amount, 'active', ?, ?"
            " FROM receipt r"
            " JOIN bill b ON b.contract_id = r.contract_id"
            "   AND b.usage_month = r.usage_month"
            " WHERE r.status = 'open' AND r.total_amount > 0"
            " ON CONFLICT(receipt_id) DO NOTHING",
            (REASON_LEGACY_BACKFILL, _now()),
        )
        return int(cur.rowcount or 0)


# ---------------------------------------------------------------------------
# 台账原语
# ---------------------------------------------------------------------------

def _next_seq(conn: sqlite3.Connection, table: str) -> int:
    # 表名均为模块内常量，无外部输入；IMMEDIATE 事务持写锁，MAX+1 安全。
    return int(
        conn.execute(f"SELECT COALESCE(MAX(seq), 0) + 1 FROM {table}").fetchone()[0]
    )


def _insert_entry(
    conn: sqlite3.Connection,
    *,
    contract_id: str,
    entry_type: str,
    remittance_serial: str,
    receivable_id: str,
    amount: int,
    reason: str,
    trigger_serial: str | None,
    reverses_entry_id: str | None = None,
) -> dict[str, Any]:
    seq = _next_seq(conn, "recon_ledger")
    entry_id = f"RECON-{seq:010d}"
    conn.execute(
        "INSERT INTO recon_ledger(entry_id, contract_id, entry_type,"
        " remittance_serial, receivable_id, amount, reverses_entry_id,"
        " reason, trigger_serial, seq, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            entry_id, contract_id, entry_type, remittance_serial,
            receivable_id, amount, reverses_entry_id, reason,
            trigger_serial, seq, _now(),
        ),
    )
    return _entry_dto(
        conn.execute(
            "SELECT * FROM recon_ledger WHERE entry_id = ?", (entry_id,)
        ).fetchone()
    )


def _entry_dto(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    e = dict(row)
    e["reason_desc"] = REASON_DESC.get(e["reason"], e["reason"])
    return e


# ---------------------------------------------------------------------------
# 核销引擎（必须在已开启的 IMMEDIATE 写事务内调用）
# ---------------------------------------------------------------------------

def _contract_state(
    conn: sqlite3.Connection, contract_id: str
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """从台账还原当前资金与欠款状态。

    rems[serial] = {gross, seq, reversed(累计冲回), wo(当前有效核销净额)}
    recvs      = 按核销优先级排序的 active 账项 [{id, month, amount, covered}]
    """
    rems: dict[str, dict[str, Any]] = {}
    for r in conn.execute(
        "SELECT bank_serial, amount AS gross, seq FROM bank_txn"
        " WHERE contract_id = ? AND txn_kind = 'arrival' ORDER BY seq ASC",
        (contract_id,),
    ):
        rems[r["bank_serial"]] = {
            "serial": r["bank_serial"],
            "gross": int(r["gross"]),
            "seq": int(r["seq"]),
            "reversed": 0,
            "wo": 0,
        }

    for r in conn.execute(
        "SELECT original_serial AS s, COALESCE(SUM(amount), 0) AS v"
        " FROM bank_txn"
        " WHERE txn_kind = 'reversal' AND contract_id = ?"
        " GROUP BY original_serial",
        (contract_id,),
    ):
        if r["s"] in rems:
            rems[r["s"]]["reversed"] = int(r["v"])

    for r in conn.execute(
        "SELECT remittance_serial AS s, entry_type AS t,"
        " COALESCE(SUM(amount), 0) AS a FROM recon_ledger"
        " WHERE contract_id = ? GROUP BY remittance_serial, entry_type",
        (contract_id,),
    ):
        if r["s"] not in rems:
            # 外键保证不会发生；防御性忽略而非静默错账
            continue
        if r["t"] == "writeoff":
            rems[r["s"]]["wo"] += int(r["a"])
        else:
            rems[r["s"]]["wo"] -= int(r["a"])

    recvs: list[dict[str, Any]] = []
    covered: dict[str, int] = {}
    for r in conn.execute(
        "SELECT receipt_id, usage_month, amount FROM receivable_item"
        " WHERE contract_id = ? AND status = 'active'"
        " ORDER BY usage_month ASC, receipt_id ASC",
        (contract_id,),
    ):
        covered[r["receipt_id"]] = 0
        recvs.append({
            "id": r["receipt_id"],
            "month": r["usage_month"],
            "amount": int(r["amount"]),
            "covered": 0,
        })

    for r in conn.execute(
        "SELECT receivable_id AS rid, entry_type AS t,"
        " COALESCE(SUM(amount), 0) AS a FROM recon_ledger"
        " WHERE contract_id = ? GROUP BY receivable_id, entry_type",
        (contract_id,),
    ):
        if r["rid"] in covered:
            if r["t"] == "writeoff":
                covered[r["rid"]] += int(r["a"])
            else:
                covered[r["rid"]] -= int(r["a"])
    for rv in recvs:
        rv["covered"] = covered[rv["id"]]

    return rems, recvs


def _reconcile_tx(
    conn: sqlite3.Connection,
    contract_id: str,
    reason: str,
    trigger_serial: str | None,
) -> list[dict[str, Any]]:
    """增量核销：保留全部既有核销，只用各汇款可用余额填补当前欠款。

    汇款按首次登记顺序（seq 升序）取可用余额；账项按使用月升序、同月按
    receipt_id 升序；每步取 min(可用, 欠款)，天然支持双向拆分。
    必须在写事务内调用；返回本次追加的 writeoff 分录。
    """
    rems, recvs = _contract_state(conn, contract_id)
    available = {
        s: m["gross"] - m["reversed"] - m["wo"] for s, m in rems.items()
    }
    outstanding = {rv["id"]: rv["amount"] - rv["covered"] for rv in recvs}

    new_entries: list[dict[str, Any]] = []
    for serial, m in sorted(rems.items(), key=lambda kv: kv[1]["seq"]):
        if available[serial] <= 0:
            continue
        for rv in recvs:
            if outstanding[rv["id"]] <= 0:
                continue
            alloc = min(available[serial], outstanding[rv["id"]])
            if alloc <= 0:
                continue
            entry = _insert_entry(
                conn,
                contract_id=contract_id,
                entry_type="writeoff",
                remittance_serial=serial,
                receivable_id=rv["id"],
                amount=alloc,
                reason=reason,
                trigger_serial=trigger_serial,
            )
            new_entries.append(entry)
            available[serial] -= alloc
            outstanding[rv["id"]] -= alloc
            if available[serial] == 0:
                break
    return new_entries


def _withdraw_lifo_tx(
    conn: sqlite3.Connection,
    contract_id: str,
    serial: str,
    need: int,
    trigger_serial: str,
) -> list[dict[str, Any]]:
    """从指定汇款最新发生的核销开始撤回 need 金额，允许部分撤回。

    每条 writeoff 的当前剩余 = 其金额 - 已被 withdraw 引用的金额合计；
    按 writeoff.seq DESC 依次撤回。need 不超过该汇款当前有效核销总额
    （由冲回累计上限保证），不足时抛 Conflict 使整笔登记回滚。
    """
    if need <= 0:
        return []
    rows = conn.execute(
        "SELECT w.entry_id, w.amount, w.receivable_id, w.seq,"
        " w.amount - COALESCE("
        "   (SELECT SUM(x.amount) FROM recon_ledger x"
        "    WHERE x.entry_type = 'withdraw'"
        "      AND x.reverses_entry_id = w.entry_id), 0) AS remaining"
        " FROM recon_ledger w"
        " WHERE w.contract_id = ? AND w.remittance_serial = ?"
        "   AND w.entry_type = 'writeoff'"
        " ORDER BY w.seq DESC",
        (contract_id, serial),
    ).fetchall()

    made: list[dict[str, Any]] = []
    for r in rows:
        if need <= 0:
            break
        remaining = int(r["remaining"])
        if remaining <= 0:
            continue
        take = min(need, remaining)
        entry = _insert_entry(
            conn,
            contract_id=contract_id,
            entry_type="withdraw",
            remittance_serial=serial,
            receivable_id=r["receivable_id"],
            amount=take,
            reason=REASON_BANK_REVERSAL,
            trigger_serial=trigger_serial,
            reverses_entry_id=r["entry_id"],
        )
        made.append(entry)
        need -= take
    if need > 0:
        raise service.Conflict(
            f"汇款 {serial} 可撤回的最新核销不足，冲回登记失败（事务回滚）"
        )
    return made


# ---------------------------------------------------------------------------
# 旧记账路径钩子（在 service 的事务内调用，不开新事务）
# ---------------------------------------------------------------------------

def on_usage_receipt_booked_tx(
    conn: sqlite3.Connection,
    receipt_id: str,
    contract_id: str,
    total_amount: int,
    month_already_closed: bool,
) -> list[dict[str, Any]]:
    """回执入账后的钩子：仅封账后迟到的正金额回执立即成账并核销。

    未封账月份的回执要等封账（on_month_closed_tx）才成为账项。
    批次终报结算复用 _book_usage_tx，因此同一路径自动覆盖派工回执。
    """
    if not month_already_closed or total_amount <= 0:
        return []
    conn.execute(
        "INSERT INTO receivable_item(receipt_id, contract_id, usage_month,"
        " amount, status, created_reason, created_at)"
        " SELECT receipt_id, contract_id, usage_month, total_amount, 'active',"
        " ?, ? FROM receipt WHERE receipt_id = ?"
        " ON CONFLICT(receipt_id) DO NOTHING",
        (REASON_LATE_RECEIPT, _now(), receipt_id),
    )
    new_entries = _reconcile_tx(
        conn, contract_id, REASON_LATE_RECEIPT, receipt_id
    )
    # 事务末尾按最终欠款评估订阅跃迁（含派工后台结算复用本路径）。
    _evaluate_alerts_tx(conn, contract_id, REASON_LATE_RECEIPT, receipt_id)
    return new_entries


def _evaluate_alerts_tx(
    conn: sqlite3.Connection,
    contract_id: str,
    reason: str,
    trigger_serial: str | None,
) -> list[dict[str, Any]]:
    """账务事务末尾的欠款告警评估（与账务/核销同一事务，按最终欠款判定一次）。

    延迟导入避免 alerting <-> remittance 的模块循环。
    """
    from . import alerting

    return alerting.evaluate_contract_tx(conn, contract_id, reason, trigger_serial)


def on_month_closed_tx(
    conn: sqlite3.Connection, contract_id: str, usage_month: str
) -> list[dict[str, Any]]:
    """月份封账：为该月全部未撤销的正金额回执生成账项，然后统一核销。"""
    rows = conn.execute(
        "SELECT receipt_id, total_amount FROM receipt"
        " WHERE contract_id = ? AND usage_month = ?"
        "   AND status = 'open' AND total_amount > 0",
        (contract_id, usage_month),
    ).fetchall()
    for r in rows:
        conn.execute(
            "INSERT INTO receivable_item(receipt_id, contract_id, usage_month,"
            " amount, status, created_reason, created_at)"
            " VALUES (?, ?, ?, ?, 'active', ?, ?)"
            " ON CONFLICT(receipt_id) DO NOTHING",
            (
                r["receipt_id"], contract_id, usage_month,
                int(r["total_amount"]), REASON_MONTH_CLOSED, _now(),
            ),
        )
    new_entries = _reconcile_tx(
        conn, contract_id, REASON_MONTH_CLOSED, usage_month
    )
    _evaluate_alerts_tx(conn, contract_id, REASON_MONTH_CLOSED, usage_month)
    return new_entries


def on_receipt_cancelled_tx(
    conn: sqlite3.Connection, receipt: dict[str, Any]
) -> dict[str, Any] | None:
    """撤销回执的钩子：撤销其账项，把占用金额分别退回原汇款，再核销其他账项。

    必须在 cancel_receipt 的 IMMEDIATE 事务内、回执状态更新后调用。
    若该回执从未形成账项（未封账/零金额/旧库缺失），返回 None。
    """
    receipt_id = receipt["receipt_id"]
    item_row = conn.execute(
        "SELECT * FROM receivable_item WHERE receipt_id = ?", (receipt_id,)
    ).fetchone()
    if item_row is None:
        return None
    item = dict(item_row)
    if item["status"] != "active":
        return None
    contract_id = item["contract_id"]

    # 撤回该账项当前仍有效的每一笔核销（按原核销分录的剩余额），
    # 撤回分录自带原汇款流水，台账净额自动把金额退回各汇款可用余额。
    wrows = conn.execute(
        "SELECT w.entry_id, w.remittance_serial, w.amount,"
        " w.amount - COALESCE("
        "   (SELECT SUM(x.amount) FROM recon_ledger x"
        "    WHERE x.entry_type = 'withdraw'"
        "      AND x.reverses_entry_id = w.entry_id), 0) AS remaining"
        " FROM recon_ledger w"
        " WHERE w.receivable_id = ? AND w.entry_type = 'writeoff'"
        " ORDER BY w.seq ASC",
        (receipt_id,),
    ).fetchall()

    withdrawals: list[dict[str, Any]] = []
    withdrawn_total = 0
    for w in wrows:
        remaining = int(w["remaining"])
        if remaining <= 0:
            continue
        entry = _insert_entry(
            conn,
            contract_id=contract_id,
            entry_type="withdraw",
            remittance_serial=w["remittance_serial"],
            receivable_id=receipt_id,
            amount=remaining,
            reason=REASON_RECEIPT_CANCELLED,
            trigger_serial=receipt_id,
            reverses_entry_id=w["entry_id"],
        )
        withdrawals.append(entry)
        withdrawn_total += remaining

    conn.execute(
        "UPDATE receivable_item SET status = 'cancelled', cancelled_at = ?"
        " WHERE receipt_id = ?",
        (_now(), receipt_id),
    )
    new_writeoffs = _reconcile_tx(
        conn, contract_id, REASON_RECEIPT_CANCELLED, receipt_id
    )
    # 撤销事务内"撤回本账项全部核销 + 引擎补核"已全部完成，只按最终欠款判定一次。
    alerts = _evaluate_alerts_tx(
        conn, contract_id, REASON_RECEIPT_CANCELLED, receipt_id
    )
    return {
        "receivable_id": receipt_id,
        "withdrawn_amount": withdrawn_total,
        "withdrawal_count": len(withdrawals),
        "withdrawals": withdrawals,
        "new_writeoffs": new_writeoffs,
        "alerts": alerts,
    }


# ---------------------------------------------------------------------------
# HTTP 用登记服务
# ---------------------------------------------------------------------------

def register_arrival(
    conn: sqlite3.Connection,
    contract_id: str,
    bank_serial: str,
    amount: int,
) -> dict[str, Any]:
    """登记一笔银行已到账对公汇款。流水号原样重发幂等，异参重用冲突。"""
    contract_id = _text(contract_id, "contract_id")
    bank_serial = _text(bank_serial, "bank_serial")
    amount = _positive_int(amount, "amount")
    service.get_contract(conn, contract_id)  # 未知合约 -> 404

    with immediate_tx(conn):
        existing = conn.execute(
            "SELECT * FROM bank_txn WHERE bank_serial = ?", (bank_serial,)
        ).fetchone()
        if existing is not None:
            old = dict(existing)
            fingerprint = (
                old["txn_kind"], old["contract_id"], old["amount"],
                old["original_serial"],
            )
            if fingerprint != ("arrival", contract_id, amount, None):
                raise service.Conflict(
                    f"银行流水号 {bank_serial} 已受理但参数不同，拒绝重用"
                )
            dto = get_remittance(conn, bank_serial)
            dto["idempotent_replay"] = True
            dto["new_entries"] = _entries_for_trigger(conn, bank_serial)
            return dto

        seq = _next_seq(conn, "bank_txn")
        try:
            conn.execute(
                "INSERT INTO bank_txn(bank_serial, txn_kind, contract_id, amount,"
                " original_serial, seq, created_at)"
                " VALUES (?, 'arrival', ?, ?, NULL, ?, ?)",
                (bank_serial, contract_id, amount, seq, _now()),
            )
        except sqlite3.IntegrityError as exc:
            # IMMEDIATE 串行化下 pre-check 已覆盖；兜底竞争/约束冲突
            raise service.Conflict(f"银行流水号 {bank_serial} 登记竞争失败") from exc
        new_entries = _reconcile_tx(
            conn, contract_id, REASON_ARRIVAL, bank_serial
        )
        _evaluate_alerts_tx(conn, contract_id, REASON_ARRIVAL, bank_serial)
        dto = get_remittance(conn, bank_serial)
        dto["idempotent_replay"] = False
        dto["new_entries"] = new_entries
        return dto


def register_reversal(
    conn: sqlite3.Connection,
    bank_serial: str,
    original_serial: str,
    amount: int,
) -> dict[str, Any]:
    """登记一笔银行冲回：自带流水号，指向原到账汇款，金额为正整数。"""
    bank_serial = _text(bank_serial, "bank_serial")
    original_serial = _text(original_serial, "original_serial")
    amount = _positive_int(amount, "amount")

    with immediate_tx(conn):
        existing = conn.execute(
            "SELECT * FROM bank_txn WHERE bank_serial = ?", (bank_serial,)
        ).fetchone()
        if existing is not None:
            old = dict(existing)
            fingerprint = (
                old["txn_kind"], old["original_serial"], old["amount"]
            )
            if fingerprint != ("reversal", original_serial, amount):
                raise service.Conflict(
                    f"冲回流水号 {bank_serial} 已受理但参数不同，拒绝重用"
                )
            return {
                "idempotent_replay": True,
                "reversal": _reversal_dto(old),
                "entries": _entries_for_trigger(conn, bank_serial),
            }

        orig_row = conn.execute(
            "SELECT * FROM bank_txn WHERE bank_serial = ?", (original_serial,)
        ).fetchone()
        if orig_row is None:
            raise service.NotFound(f"原汇款流水号不存在: {original_serial}")
        orig = dict(orig_row)
        if orig["txn_kind"] != "arrival":
            raise service.BillingError(
                f"冲回只能指向汇款到账流水 {original_serial}，"
                "该流水是一笔冲回登记"
            )
        contract_id = orig["contract_id"]

        prior_reversed = int(
            conn.execute(
                "SELECT COALESCE(SUM(amount), 0) AS v FROM bank_txn"
                " WHERE txn_kind = 'reversal' AND original_serial = ?",
                (original_serial,),
            ).fetchone()["v"]
        )
        if prior_reversed + amount > orig["amount"]:
            raise service.Conflict(
                f"累计冲回金额 {prior_reversed + amount} 超过原汇款金额"
                f" {orig['amount']}（原流水 {original_serial}）"
            )

        # 冲回前该笔的未核销余额 = 原金额 - 已冲回 - 当前有效核销
        rems, _recvs = _contract_state(conn, contract_id)
        m = next((x for x in rems.values() if x["serial"] == original_serial), None)
        if m is None:  # 理论上不可能（原流水是 arrival 且属本合约）
            raise service.NotFound(f"原汇款 {original_serial} 状态异常")
        free_before = m["gross"] - m["reversed"] - m["wo"]
        need_withdraw = max(0, amount - free_before)

        seq = _next_seq(conn, "bank_txn")
        try:
            conn.execute(
                "INSERT INTO bank_txn(bank_serial, txn_kind, contract_id, amount,"
                " original_serial, seq, created_at)"
                " VALUES (?, 'reversal', ?, ?, ?, ?, ?)",
                (
                    bank_serial, contract_id, amount, original_serial,
                    seq, _now(),
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise service.Conflict(f"冲回流水号 {bank_serial} 登记竞争失败") from exc

        withdrawals = _withdraw_lifo_tx(
            conn, contract_id, original_serial,
            need_withdraw, bank_serial,
        )
        new_writeoffs = _reconcile_tx(
            conn, contract_id, REASON_BANK_REVERSAL, bank_serial
        )
        # 冲回事务内 LIFO 撤回 + 补核销均已落定，按最终欠款评估（中间态不产生通知）。
        alerts = _evaluate_alerts_tx(
            conn, contract_id, REASON_BANK_REVERSAL, bank_serial
        )
        return {
            "idempotent_replay": False,
            "reversal": _reversal_dto(
                conn.execute(
                    "SELECT * FROM bank_txn WHERE bank_serial = ?",
                    (bank_serial,),
                ).fetchone()
            ),
            "original_remittance": get_remittance(conn, original_serial),
            "withdrawals": withdrawals,
            "new_writeoffs": new_writeoffs,
            "entries": withdrawals + new_writeoffs,
            "alerts": alerts,
        }


def _entries_for_trigger(
    conn: sqlite3.Connection, trigger_serial: str
) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM recon_ledger WHERE trigger_serial = ? ORDER BY seq ASC",
        (trigger_serial,),
    ).fetchall()
    return [_entry_dto(r) for r in rows]


def _reversal_dto(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    r = dict(row)
    return {
        "reversal_serial": r["bank_serial"],
        "original_serial": r["original_serial"],
        "contract_id": r["contract_id"],
        "amount": int(r["amount"]),
        "seq": int(r["seq"]),
        "registered_at": r["created_at"],
    }


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------

def get_remittance(
    conn: sqlite3.Connection, bank_serial: str
) -> dict[str, Any]:
    """单笔汇款详情：实收净额、未核销余额、逐账项当前资金来源与冲回记录。"""
    row = conn.execute(
        "SELECT * FROM bank_txn WHERE bank_serial = ?", (bank_serial,)
    ).fetchone()
    if row is None:
        raise service.NotFound(f"汇款流水不存在: {bank_serial}")
    txn = dict(row)
    if txn["txn_kind"] != "arrival":
        return _reversal_dto(txn)

    reversed_total = int(
        conn.execute(
            "SELECT COALESCE(SUM(amount), 0) AS v FROM bank_txn"
            " WHERE txn_kind = 'reversal' AND original_serial = ?",
            (bank_serial,),
        ).fetchone()["v"]
    )
    wo_row = conn.execute(
        "SELECT COALESCE(SUM(CASE WHEN entry_type = 'writeoff' THEN amount"
        " ELSE -amount END), 0) AS w FROM recon_ledger"
        " WHERE remittance_serial = ?",
        (bank_serial,),
    ).fetchone()
    written_off = int(wo_row["w"])

    alloc_rows = conn.execute(
        "SELECT l.receivable_id AS rid, ri.usage_month AS month,"
        " SUM(CASE WHEN l.entry_type = 'writeoff' THEN l.amount"
        " ELSE -l.amount END) AS active"
        " FROM recon_ledger l"
        " LEFT JOIN receivable_item ri ON ri.receipt_id = l.receivable_id"
        " WHERE l.remittance_serial = ?"
        " GROUP BY l.receivable_id"
        " HAVING active > 0"
        " ORDER BY ri.usage_month ASC, l.receivable_id ASC",
        (bank_serial,),
    ).fetchall()
    allocations = [
        {
            "receivable_id": r["rid"],
            "usage_month": r["month"],
            "amount": int(r["active"]),
        }
        for r in alloc_rows
    ]
    reversals = [
        _reversal_dto(r)
        for r in conn.execute(
            "SELECT * FROM bank_txn"
            " WHERE txn_kind = 'reversal' AND original_serial = ?"
            " ORDER BY seq ASC",
            (bank_serial,),
        ).fetchall()
    ]

    gross = int(txn["amount"])
    net = gross - reversed_total
    return {
        "bank_serial": bank_serial,
        "contract_id": txn["contract_id"],
        "registered_at": txn["created_at"],
        "seq": int(txn["seq"]),
        "gross_amount": gross,              # 登记到账金额
        "reversed_amount": reversed_total,  # 累计冲回
        "net_amount": net,                  # 实收净额
        "written_off_amount": written_off,  # 当前有效核销
        "available_balance": net - written_off,  # 未核销余额
        "reversals": reversals,
        "allocations": allocations,         # 当前核销了哪些账项、各多少
    }


def get_remittances(
    conn: sqlite3.Connection, contract_id: str
) -> list[dict[str, Any]]:
    service.get_contract(conn, contract_id)
    with read_tx(conn):
        serials = [
            r["bank_serial"]
            for r in conn.execute(
                "SELECT bank_serial FROM bank_txn"
                " WHERE contract_id = ? AND txn_kind = 'arrival'"
                " ORDER BY seq ASC",
                (contract_id,),
            ).fetchall()
        ]
        return [get_remittance(conn, s) for s in serials]


def get_receivable(
    conn: sqlite3.Connection, receipt_id: str
) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM receivable_item WHERE receipt_id = ?", (receipt_id,)
    ).fetchone()
    if row is None:
        raise service.NotFound(f"账项不存在: {receipt_id}")
    item = dict(row)

    src_rows = conn.execute(
        "SELECT remittance_serial AS s,"
        " SUM(CASE WHEN entry_type = 'writeoff' THEN amount"
        " ELSE -amount END) AS active"
        " FROM recon_ledger WHERE receivable_id = ?"
        " GROUP BY remittance_serial HAVING active > 0"
        " ORDER BY s ASC",
        (receipt_id,),
    ).fetchall()
    sources = [
        {"remittance_serial": r["s"], "amount": int(r["active"])}
        for r in src_rows
    ]
    covered = sum(s["amount"] for s in sources)
    active = item["status"] == "active"
    return {
        "receipt_id": item["receipt_id"],
        "contract_id": item["contract_id"],
        "usage_month": item["usage_month"],
        "amount": int(item["amount"]),          # 账项面额
        "status": item["status"],
        "created_reason": item["created_reason"],
        "created_reason_desc": REASON_DESC.get(
            item["created_reason"], item["created_reason"]
        ),
        "created_at": item["created_at"],
        "cancelled_at": item["cancelled_at"],
        "covered_amount": covered,              # 当前有效核销合计
        # 已撤销账项不再有欠款（其占用已全部退回/重核）
        "outstanding_amount": (
            int(item["amount"]) - covered if active else 0
        ),
        "funding_sources": sources if active else [],
    }


def get_receivables(
    conn: sqlite3.Connection, contract_id: str
) -> list[dict[str, Any]]:
    service.get_contract(conn, contract_id)
    with read_tx(conn):
        ids = [
            r["receipt_id"]
            for r in conn.execute(
                "SELECT receipt_id FROM receivable_item"
                " WHERE contract_id = ?"
                " ORDER BY usage_month ASC, receipt_id ASC",
                (contract_id,),
            ).fetchall()
        ]
        return [get_receivable(conn, rid) for rid in ids]


def list_ledger_entries(
    conn: sqlite3.Connection, contract_id: str | None = None
) -> list[dict[str, Any]]:
    sql = "SELECT * FROM recon_ledger"
    params: list[Any] = []
    if contract_id is not None:
        service.get_contract(conn, contract_id)
        sql += " WHERE contract_id = ?"
        params.append(contract_id)
    sql += " ORDER BY seq ASC"
    with read_tx(conn):
        return [_entry_dto(r) for r in conn.execute(sql, params).fetchall()]


def get_reconciliation_snapshot(
    conn: sqlite3.Connection, contract_id: str
) -> dict[str, Any]:
    """按合约返回一份一致快照：汇款、账项、逐笔台账与合计恒等式。"""
    service.get_contract(conn, contract_id)
    with read_tx(conn):
        remittances = get_remittances(conn, contract_id)
        receivables = get_receivables(conn, contract_id)
        entries = list_ledger_entries(conn, contract_id)

        totals = {
            "remittance_gross": sum(r["gross_amount"] for r in remittances),
            "reversal_total": sum(r["reversed_amount"] for r in remittances),
            "remittance_net": sum(r["net_amount"] for r in remittances),
            "written_off_active": sum(
                r["written_off_amount"] for r in remittances
            ),
            "available_balance": sum(
                r["available_balance"] for r in remittances
            ),
            "receivable_face_active": sum(
                r["amount"] for r in receivables if r["status"] == "active"
            ),
            "receivable_covered": sum(
                r["covered_amount"] for r in receivables
                if r["status"] == "active"
            ),
            "receivable_outstanding": sum(
                r["outstanding_amount"] for r in receivables
            ),
            "writeoff_entries": sum(
                1 for e in entries if e["entry_type"] == "writeoff"
            ),
            "withdraw_entries": sum(
                1 for e in entries if e["entry_type"] == "withdraw"
            ),
        }
        return {
            "contract_id": contract_id,
            "totals": totals,
            "remittances": remittances,
            "receivables": receivables,
            "entries": entries,
        }


# ---------------------------------------------------------------------------
# 不变量自检（测试与运维复跑用）
# ---------------------------------------------------------------------------

def check_invariants(conn: sqlite3.Connection, contract_id: str) -> list[str]:
    """返回该合约当前状态违反的不变量列表；空列表表示全部成立。"""
    problems: list[str] = []
    with read_tx(conn):
        rems, recvs = _contract_state(conn, contract_id)

        for s, m in rems.items():
            net = m["gross"] - m["reversed"]
            if m["reversed"] < 0 or m["reversed"] > m["gross"]:
                problems.append(f"汇款 {s} 累计冲回越界: {m['reversed']}>{m['gross']}")
            if m["wo"] < 0:
                problems.append(f"汇款 {s} 有效核销净额为负: {m['wo']}")
            avail = net - m["wo"]
            if avail < 0:
                problems.append(f"汇款 {s} 未核销余额为负: {avail}")

        for rv in recvs:
            if rv["covered"] < 0:
                problems.append(f"账项 {rv['id']} 核销额为负")
            if rv["covered"] > rv["amount"]:
                problems.append(
                    f"账项 {rv['id']} 核销 {rv['covered']} 超过面额 {rv['amount']}"
                )

        # 已撤销账项必须已无任何有效核销
        for r in conn.execute(
            "SELECT receipt_id FROM receivable_item"
            " WHERE contract_id = ? AND status = 'cancelled'",
            (contract_id,),
        ).fetchall():
            net_cov = int(
                conn.execute(
                    "SELECT COALESCE(SUM(CASE WHEN entry_type='writeoff'"
                    " THEN amount ELSE -amount END),0) AS c"
                    " FROM recon_ledger WHERE receivable_id = ?",
                    (r["receipt_id"],),
                ).fetchone()["c"]
            )
            if net_cov != 0:
                problems.append(
                    f"已撤销账项 {r['receipt_id']} 仍有有效核销 {net_cov}"
                )

        # 每条 writeoff 的累计撤回不得超过其金额
        for w in conn.execute(
            "SELECT entry_id, amount FROM recon_ledger"
            " WHERE contract_id = ? AND entry_type = 'writeoff'",
            (contract_id,),
        ).fetchall():
            withdrawn = int(
                conn.execute(
                    "SELECT COALESCE(SUM(amount),0) AS c FROM recon_ledger"
                    " WHERE reverses_entry_id = ?",
                    (w["entry_id"],),
                ).fetchone()["c"]
            )
            if withdrawn > int(w["amount"]):
                problems.append(
                    f"核销分录 {w['entry_id']} 被超额撤回 {withdrawn}>{w['amount']}"
                )

        # 合计恒等式：实收净额 = 有效核销 + 未核销余额
        sum_net = sum(m["gross"] - m["reversed"] for m in rems.values())
        sum_wo = sum(m["wo"] for m in rems.values())
        sum_avail = sum(m["gross"] - m["reversed"] - m["wo"] for m in rems.values())
        if sum_net != sum_wo + sum_avail:
            problems.append(
                f"资金恒等式不平: 净额 {sum_net} != 核销 {sum_wo} + 余额 {sum_avail}"
            )

        # 账项侧：活跃账项面额 = 已核销 + 欠款；且与汇款侧核销合计一致
        face = sum(rv["amount"] for rv in recvs)
        covered = sum(rv["covered"] for rv in recvs)
        outstanding = sum(rv["amount"] - rv["covered"] for rv in recvs)
        if face != covered + outstanding:
            problems.append("账项面额恒等式不平")
        if covered != sum_wo:
            problems.append(
                f"核销合计不一致: 账项侧 {covered} vs 汇款侧 {sum_wo}"
            )

        # 分录引用的资金/账项必须属于本合约且存在（外键已兜底，这里再查归属）
        bad = conn.execute(
            "SELECT COUNT(*) AS c FROM recon_ledger l"
            " LEFT JOIN bank_txn b ON b.bank_serial = l.remittance_serial"
            " LEFT JOIN receivable_item ri ON ri.receipt_id = l.receivable_id"
            " WHERE l.contract_id = ?"
            "   AND (b.contract_id IS NULL OR b.contract_id <> l.contract_id"
            "        OR ri.contract_id IS NULL OR ri.contract_id <> l.contract_id)",
            (contract_id,),
        ).fetchone()["c"]
        if int(bad) != 0:
            problems.append(f"存在 {bad} 条跨合约或找不到来源的核销分录")

    return problems
