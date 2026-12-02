"""SQLite 持久化层：建表脚本与连接管理。

设计要点：
- 每个合约-使用月的 N 个低价分钟被实例化为 low_slot 表的 N 行，
  一个低价分钟是否被卖出，完全由对应行的状态决定；配合主键唯一约束，
  并发事务无法把同一分钟分配给两张回执。
- 所有金额、分钟数、价格均为 INTEGER（题目要求整数）。
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager

SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

-- 合约：每个结算月拥有 low_quota 个低价分钟
CREATE TABLE IF NOT EXISTS contract (
    contract_id      TEXT PRIMARY KEY,
    low_price        INTEGER NOT NULL CHECK (low_price >= 0),
    high_price       INTEGER NOT NULL CHECK (high_price >= 0),
    low_quota        INTEGER NOT NULL CHECK (low_quota >= 0)
);

-- 使用月维度的封账记录（一行 = 一个已封账月份）
CREATE TABLE IF NOT EXISTS bill (
    contract_id      TEXT NOT NULL REFERENCES contract(contract_id),
    usage_month      TEXT NOT NULL,            -- YYYY-MM
    closed_at        TEXT NOT NULL,
    low_minutes      INTEGER NOT NULL,
    high_minutes     INTEGER NOT NULL,
    total_amount     INTEGER NOT NULL,
    PRIMARY KEY (contract_id, usage_month)
);

-- 用量回执（含撤销后的回执，status 区分）
CREATE TABLE IF NOT EXISTS receipt (
    receipt_id       TEXT PRIMARY KEY,
    contract_id      TEXT NOT NULL REFERENCES contract(contract_id),
    usage_month      TEXT NOT NULL,
    minutes          INTEGER NOT NULL CHECK (minutes > 0),
    low_allocated    INTEGER NOT NULL DEFAULT 0,
    high_allocated   INTEGER NOT NULL DEFAULT 0,
    low_amount       INTEGER NOT NULL DEFAULT 0,
    high_amount      INTEGER NOT NULL DEFAULT 0,
    total_amount     INTEGER NOT NULL DEFAULT 0,
    -- open: 正常在册；cancelled: 已撤销
    status           TEXT NOT NULL DEFAULT 'open'
                        CHECK (status IN ('open', 'cancelled')),
    -- 撤销时的状态：none 未撤销；unbilled 未扣款直接释放；deducted 已扣款走退款
    cancel_kind      TEXT NOT NULL DEFAULT 'none'
                        CHECK (cancel_kind IN ('none', 'unbilled', 'deducted')),
    cancelled_at     TEXT,
    refund_draft_id  TEXT,
    created_at       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_receipt_cm
    ON receipt(contract_id, usage_month);

-- 低价分钟档位表：每个合约-月份 N 行，分钟编号 1..N
CREATE TABLE IF NOT EXISTS low_slot (
    contract_id      TEXT NOT NULL REFERENCES contract(contract_id),
    usage_month      TEXT NOT NULL,
    slot_no          INTEGER NOT NULL,
    -- available: 可被新回执占用（含被退款重新释放的档位）
    -- occupied:  被某张在册回执占用
    -- pending_release: 已扣款回执撤销，等待模拟退款到账后才能释放
    status           TEXT NOT NULL
                        CHECK (status IN ('available', 'occupied', 'pending_release')),
    receipt_id       TEXT REFERENCES receipt(receipt_id),
    PRIMARY KEY (contract_id, usage_month, slot_no)
);
CREATE INDEX IF NOT EXISTS idx_slot_state
    ON low_slot(contract_id, usage_month, status);

-- 调整单：封账之后发生的迟来记账与撤销，只出调整，不改原账
CREATE TABLE IF NOT EXISTS adjustment (
    adjustment_id    TEXT PRIMARY KEY,
    contract_id      TEXT NOT NULL,
    usage_month      TEXT NOT NULL,
    kind             TEXT NOT NULL CHECK (kind IN ('late_usage', 'cancellation')),
    receipt_id       TEXT NOT NULL,
    low_minutes      INTEGER NOT NULL,
    high_minutes     INTEGER NOT NULL,
    amount           INTEGER NOT NULL,         -- 带符号：迟来为正，撤销为负
    created_at       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_adj_cm
    ON adjustment(contract_id, usage_month);

-- 退款草案：一张已扣款回执被撤销时生成
CREATE TABLE IF NOT EXISTS refund_draft (
    draft_id         TEXT PRIMARY KEY,
    contract_id      TEXT NOT NULL,
    usage_month      TEXT NOT NULL,
    receipt_id       TEXT NOT NULL,
    -- 该笔撤销对应的高价分钟退款（高价分钟无档位限制，撤销即确认退款责任）
    high_refund      INTEGER NOT NULL,
    -- pending: 尚有低价分钟未到账；completed: 全部低价分钟到账
    status           TEXT NOT NULL CHECK (status IN ('pending', 'completed')),
    created_at       TEXT NOT NULL
);

-- 退款草案条目：每条精确对应一个被占用的低价分钟编号
CREATE TABLE IF NOT EXISTS refund_item (
    draft_id         TEXT NOT NULL REFERENCES refund_draft(draft_id),
    slot_no          INTEGER NOT NULL,
    amount           INTEGER NOT NULL,         -- 该分钟的退款额 = 低价
    -- pending: 等待模拟退款到账；arrived: 已到账，分钟已释放
    status           TEXT NOT NULL CHECK (status IN ('pending', 'arrived')),
    arrived_at       TEXT,
    PRIMARY KEY (draft_id, slot_no)
);

-- 模拟退款到账回执
CREATE TABLE IF NOT EXISTS refund_arrival (
    arrival_id       TEXT PRIMARY KEY,
    draft_id         TEXT NOT NULL REFERENCES refund_draft(draft_id),
    slot_nos         TEXT NOT NULL,            -- JSON 数组：草案中指定的分钟编号
    amount           INTEGER NOT NULL,
    created_at       TEXT NOT NULL
);

-- 预算批次：一批任务共享一个整数费用上限，绑定现有合约与使用月
CREATE TABLE IF NOT EXISTS batch (
    batch_id         TEXT PRIMARY KEY,
    contract_id      TEXT NOT NULL REFERENCES contract(contract_id),
    usage_month      TEXT NOT NULL,            -- YYYY-MM
    budget_cap       INTEGER NOT NULL CHECK (budget_cap >= 0),
    created_at       TEXT NOT NULL
);

-- 批次内任务：成功终报受理后 status=succeeded，后续不得再派工
CREATE TABLE IF NOT EXISTS task (
    batch_id         TEXT NOT NULL REFERENCES batch(batch_id),
    task_id          TEXT NOT NULL,
    -- running: 未结束（可能存在有效凭证，也可能在两次尝试之间）
    -- succeeded: 有效凭证的成功终报已受理，任务结束
    status           TEXT NOT NULL DEFAULT 'running'
                        CHECK (status IN ('running', 'succeeded')),
    succeeded_dispatch_id TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    PRIMARY KEY (batch_id, task_id)
);

-- 派工凭证（一次派工申请 = 一次尝试）
CREATE TABLE IF NOT EXISTS dispatch (
    dispatch_id      TEXT PRIMARY KEY,
    request_no       TEXT NOT NULL UNIQUE,     -- 派工请求号，幂等键
    batch_id         TEXT NOT NULL,
    task_id          TEXT NOT NULL,
    executor_id      TEXT NOT NULL,
    minute_limit     INTEGER NOT NULL CHECK (minute_limit > 0),
    lease_seconds    INTEGER NOT NULL CHECK (lease_seconds > 0),
    expires_at       TEXT NOT NULL,            -- 租期截止时刻（UTC ISO）
    -- 预留 = minute_limit * 合约两档单价中较高者；不占用低价档位
    reserved_amount  INTEGER NOT NULL CHECK (reserved_amount >= 0),
    -- active: 尚未受理终报（是否仍有效由 expires_at 实时判定）
    -- reported: 终报已受理，授权停止
    status           TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'reported')),
    created_at       TEXT NOT NULL,
    FOREIGN KEY (batch_id, task_id) REFERENCES task(batch_id, task_id)
);
CREATE INDEX IF NOT EXISTS idx_dispatch_batch
    ON dispatch(batch_id);
CREATE INDEX IF NOT EXISTS idx_dispatch_task
    ON dispatch(batch_id, task_id);

-- 终报：每个派工凭证至多一份；非零用量先 processing，入账后 settled
CREATE TABLE IF NOT EXISTS terminal_report (
    dispatch_id      TEXT PRIMARY KEY REFERENCES dispatch(dispatch_id),
    executor_id      TEXT NOT NULL,
    minutes          INTEGER NOT NULL CHECK (minutes >= 0),
    result           TEXT NOT NULL CHECK (result IN ('success', 'failure')),
    -- processing: 已受理、等待按现有计费规则入账
    -- settled: 已结清（零用量当场结清；非零用量生成回执后结清）
    status           TEXT NOT NULL CHECK (status IN ('processing', 'settled')),
    -- 受理时凭证是否仍有效（未到期）；仅有效凭证的成功终报可结束任务
    accepted_when_valid INTEGER NOT NULL CHECK (accepted_when_valid IN (0, 1)),
    receipt_id       TEXT,                     -- 零用量无回执
    settled_amount   INTEGER,                  -- 结清后固定不变，退款不影响批次预算
    created_at       TEXT NOT NULL,
    settled_at       TEXT
);

-- 对公汇款银行登记：到账与冲回共用同一流水号空间（bank_serial 全局唯一）。
-- 到账 kind='arrival'；冲回 kind='reversal' 且 original_serial 指向原到账流水。
-- seq 为全量登记的单调顺序：核销时汇款按到账首次登记顺序排序。
CREATE TABLE IF NOT EXISTS bank_txn (
    bank_serial      TEXT PRIMARY KEY,         -- 本次登记的独立银行流水号（幂等键）
    txn_kind         TEXT NOT NULL CHECK (txn_kind IN ('arrival', 'reversal')),
    contract_id      TEXT NOT NULL REFERENCES contract(contract_id),
    amount           INTEGER NOT NULL CHECK (amount > 0),  -- 正整数金额
    original_serial  TEXT REFERENCES bank_txn(bank_serial), -- 冲回必填：原汇款流水
    seq              INTEGER NOT NULL UNIQUE,
    created_at       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_bank_original
    ON bank_txn(original_serial);
CREATE INDEX IF NOT EXISTS idx_bank_contract_seq
    ON bank_txn(contract_id, seq);

-- 应收账项：每张正金额用量回执在所属月封账时生成一行；封账后迟到的正金额
-- 回执入账即生成；撤销回执时其账项置 cancelled（已占用核销全部撤回）。
-- 一行账项对应一张回执（receipt_id 主键即唯一约束）。
CREATE TABLE IF NOT EXISTS receivable_item (
    receipt_id       TEXT PRIMARY KEY REFERENCES receipt(receipt_id),
    contract_id      TEXT NOT NULL REFERENCES contract(contract_id),
    usage_month      TEXT NOT NULL,            -- YYYY-MM，核销排序第一键
    amount           INTEGER NOT NULL CHECK (amount > 0),  -- 账项面额 = 回执正金额
    -- active: 仍欠款；cancelled: 回执已撤销，账项撤销
    status           TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'cancelled')),
    -- month_closed: 封账时批量生成；late_after_close: 封账后迟到即生成；
    -- legacy_backfill: 旧库开通功能时补登
    created_reason   TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    cancelled_at     TEXT
);
CREATE INDEX IF NOT EXISTS idx_receivable_order
    ON receivable_item(contract_id, status, usage_month, receipt_id);

-- 核销台账（只追加）：writeoff=一笔核销（汇款 -> 账项，金额可拆分）；
-- withdraw=一笔撤回（指向被部分/全部撤回的 writeoff 分录）。
-- 当前有效核销 = 同 remittance/receivable 的 writeoff 金额减 withdraw 金额；
-- 余额如何由核销、撤回、再次核销形成，全部可从本表逐笔还原。
CREATE TABLE IF NOT EXISTS recon_ledger (
    entry_id         TEXT PRIMARY KEY,         -- RECON-<seq>
    contract_id      TEXT NOT NULL REFERENCES contract(contract_id),
    entry_type       TEXT NOT NULL CHECK (entry_type IN ('writeoff', 'withdraw')),
    remittance_serial TEXT NOT NULL REFERENCES bank_txn(bank_serial), -- 原汇款流水
    receivable_id    TEXT NOT NULL REFERENCES receivable_item(receipt_id), -- 账项=回执号
    amount           INTEGER NOT NULL CHECK (amount > 0),
    -- withdraw 专用：被撤回的核销分录（同一 writeoff 可被多条 withdraw 部分撤回）
    reverses_entry_id TEXT REFERENCES recon_ledger(entry_id),
    -- 触发原因：remittance_arrival / month_closed / late_after_close /
    --          receivable_cancelled / bank_reversal
    reason           TEXT NOT NULL,
    -- 触发事件标识：银行流水号 或 回执号 或 使用月
    trigger_serial   TEXT,
    seq              INTEGER NOT NULL UNIQUE,  -- 全局分录顺序；LIFO 取最新核销
    created_at       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ledger_rem_seq
    ON recon_ledger(remittance_serial, seq);
CREATE INDEX IF NOT EXISTS idx_ledger_recv_seq
    ON recon_ledger(receivable_id, seq);
CREATE INDEX IF NOT EXISTS idx_ledger_contract
    ON recon_ledger(contract_id, entry_type);

-- 合约欠款告警订阅：订阅编号由调用方提供；两个整数阈值满足 上限 > 下限 >= 0。
-- state 是订阅启用当时按欠款确定的状态机初态（normal/alert），初始化本身不发通知；
-- status=disabled 后不再产生新通知，但已产生的通知仍按原地址继续投递。
CREATE TABLE IF NOT EXISTS alert_subscription (
    subscription_id   TEXT PRIMARY KEY,
    contract_id       TEXT NOT NULL REFERENCES contract(contract_id),
    callback_url      TEXT NOT NULL,                 -- 催收系统接收地址（HTTP/HTTPS）
    upper_threshold   INTEGER NOT NULL,             -- 告警上限（欠款 >= 上限 -> alert）
    lower_threshold   INTEGER NOT NULL,             -- 恢复下限（欠款 <= 下限 -> normal）
    state             TEXT NOT NULL CHECK (state IN ('normal', 'alert')),
    status            TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'disabled')),
    created_at        TEXT NOT NULL,
    disabled_at       TEXT,
    enabled_at        TEXT,
    -- 跨列约束必须放在全部列定义之后（SQLite 语法：列定义列表后才是表约束）
    CHECK (upper_threshold > lower_threshold),
    CHECK (lower_threshold >= 0)
);
CREATE INDEX IF NOT EXISTS idx_alert_sub_contract
    ON alert_subscription(contract_id, status);

-- 告警通知队列：每次状态跃迁恰好一行；notification_id 为稳定编号，
-- 重试始终重发同一 payload_json 字节，接收方据此去重。
-- sub_seq 是订阅内单调序号；同一订阅严格按 (subscription_id, sub_seq) FIFO：
-- 只有队首（最小未 delivered 的 sub_seq）会被认领投递，收到 2xx 标记 delivered
-- 后才允许下一条被尝试；跨进程靠条件认领（delivery_status/locked_at）互斥。
CREATE TABLE IF NOT EXISTS alert_notification (
    notification_id   TEXT PRIMARY KEY,              -- NTF-<全局 seq:010d>，稳定去重键
    seq               INTEGER NOT NULL UNIQUE,       -- 全局创建顺序
    subscription_id   TEXT NOT NULL REFERENCES alert_subscription(subscription_id),
    contract_id       TEXT NOT NULL REFERENCES contract(contract_id),
    sub_seq           INTEGER NOT NULL,              -- 订阅内顺序（1,2,3...）
    callback_url      TEXT NOT NULL,                 -- 投递地址快照：停用后仍投原地址
    type              TEXT NOT NULL CHECK (type IN ('alert', 'recovery')),
    arrears_amount    INTEGER NOT NULL CHECK (arrears_amount >= 0), -- 触发时欠款
    upper_threshold   INTEGER NOT NULL,               -- 阈值快照
    lower_threshold   INTEGER NOT NULL,
    reason            TEXT NOT NULL,                 -- 业务原因码（同核销触发原因）
    reason_desc       TEXT NOT NULL,                 -- 中文业务原因
    trigger_ref       TEXT,                          -- 触发事务标识（流水/回执/月份）
    payload_json      TEXT NOT NULL,                 -- 固定回调内容（重试内容不变）
    delivery_status   TEXT NOT NULL DEFAULT 'pending'
                        CHECK (delivery_status IN ('pending', 'delivering', 'delivered')),
    attempts          INTEGER NOT NULL DEFAULT 0,    -- 已发起 HTTP 尝试次数
    next_attempt_at   TEXT NOT NULL,                 -- 最早可投递时刻（UTC ISO）
    locked_by         TEXT,                          -- 当前认领投递者（worker 实例标识）
    locked_at         TEXT,                          -- 认领时刻（租约，崩溃后可被回收）
    last_error        TEXT,                          -- 最近一次失败原因
    created_at        TEXT NOT NULL,
    delivered_at      TEXT,
    UNIQUE (subscription_id, sub_seq)
);
CREATE INDEX IF NOT EXISTS idx_alert_notif_due
    ON alert_notification(delivery_status, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_alert_notif_subseq
    ON alert_notification(subscription_id, sub_seq);
CREATE INDEX IF NOT EXISTS idx_alert_notif_contract
    ON alert_notification(contract_id);
"""


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    # 对公汇款核销功能开通/重启：为旧库补登"已封账、未撤销的正金额回执"账项。
    # 回填本身幂等（receivable_item 主键冲突跳过），且此时新表中尚无汇款，
    # 不需要触发核销；首个汇款登记时会按统一规则完成首次核销。
    from . import remittance

    remittance.backfill_legacy_receivables(conn)


@contextmanager
def immediate_tx(conn: sqlite3.Connection):
    """开启立即写事务。

    BEGIN IMMEDIATE 立刻获取 RESERVED 锁，并发的记账/撤销/退款到账/汇款
    登记请求在入口处串行化，配合 low_slot 主键与条件更新，杜绝低价分钟重复售卖；
    汇款核销的"事件落库 + 核销/撤回分录"也在同一事务内，不会看到半笔核销。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


@contextmanager
def read_tx(conn: sqlite3.Connection):
    """开启一致性读事务：一次查询组装多份 DTO 时看到同一快照。

    可重入：外层（如 get_reconciliation_snapshot）已开启读事务时，
    内层查询直接参与同一快照，不再重复 BEGIN/COMMIT。
    """
    if conn.in_transaction:
        yield
        return
    conn.execute("BEGIN")
    try:
        yield
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
