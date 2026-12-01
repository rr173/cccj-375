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


@contextmanager
def immediate_tx(conn: sqlite3.Connection):
    """开启立即写事务。

    BEGIN IMMEDIATE 立刻获取 RESERVED 锁，并发的记账/撤销/退款到账请求
    在入口处串行化，配合 low_slot 主键与条件更新，杜绝低价分钟重复售卖。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
