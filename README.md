# 工作流平台 · 计算时长收费服务

按"每结算月 N 个低价分钟、超出部分高价"计费的记账/封账/撤销/模拟退款服务，
并提供**按批次预算派工**能力：一批任务共享整数费用上限，执行器失联可换人重试，
每次尝试先按高价档预留预算、终报后按实际入账金额替代预留。
分钟、价格、金额全部为整数；仅依赖 Python 3.11 标准库（含 HTTP 服务与 SQLite）。

## 运行

```bash
# 启动 HTTP 服务（内置终报结算后台线程）
python3 -m billing.httpapp --db /tmp/billing.db --host 127.0.0.1 --port 8080

# 一键复跑全部用例（精金额规则 + 真实线程并发 + 批次派工服务层/HTTP 用例）
./run_tests.sh
# 或
python3 -m unittest tests.test_exact_amount tests.test_concurrency \
    tests.test_batch_dispatch tests.test_batch_http -v
```

## 需求 → 设计对照

| 需求 | 实现方式 |
| --- | --- |
| 每月 N 个低价分钟，额外分钟高价 | 建合约时记录 `low_price/high_price/low_quota`；首次受理回执时在事务内分配，金额 = 低价分钟×低价 + 高价分钟×高价 |
| 首次接受回执时分配，回执含月份与分钟数 | `POST /usage-receipts`，重复回执 ID 幂等拒绝（409） |
| 已封账仍允许迟到回执，只出调整单不改原账 | 封账在 `bill` 表留不可变快照；迟到回执另写 `adjustment(kind=late_usage)`，账单行永不更新 |
| 撤销先撤高价、再撤低价，其他回执不重排 | 撤销只 `WHERE receipt_id = 本回执` 操作自己的档位行；高价分钟无档位概念先计数释放，低价分钟随后处理 |
| 已扣款撤销：收到模拟退款到账才释放低价分钟 | 低价档位置 `pending_release`，生成 `refund_draft` + 逐分钟 `refund_item`；到账后才回到 `available` |
| 单次部分到账按草案分钟编号映射，禁止折算 | 到账回执带 `slot_nos`，编号必须在草案内且未到账，否则 400/409；只释放所列编号 |
| 释放档可被同合约同使用月的新使用占用 | 档位行主键即 `(contract_id, usage_month, slot_no)`，跨合约/跨月天然不可见 |
| 并发回执，低价分钟全局不能卖两次 | 所有写路径 `BEGIN IMMEDIATE` 串行化 + `low_slot` 主键唯一 + 条件更新（仅 `available` 可被占用） |
| 查占档/当月最新应付/未完成退款/历史结账单 | `GET /slots`、`GET /payable`、`GET /refunds/pending`、`GET /bills` |

## 低价分钟状态机

```
            受理回执分配                 未扣款撤销
 available ───────────────▶ occupied ───────────────▶ available
     ▲                          │
     │ 模拟退款到账(逐编号)      │ 已扣款撤销
     └────── pending_release ◀──┘
```

- `available`：可被新回执占用（含退款释放回来的档位，按编号升序优先复用，分配确定可复跑）
- `occupied`：被某张在册回执占用
- `pending_release`：已扣款撤销、等待对应分钟的模拟退款到账

## HTTP 接口

| 方法与路径 | 说明 | 关键状态码 |
| --- | --- | --- |
| `POST /contracts` | 建合约 `{contract_id, low_price, high_price, low_quota}` | 201 / 409 重复 |
| `POST /usage-receipts` | 受理使用回执 `{receipt_id, contract_id, usage_month(YYYY-MM), minutes}` | 201 / 409 重复 / 400 参数 |
| `POST /receipts/{id}/cancel` | 撤销回执（高价优先） | 200 / 404 / 409 已撤销 |
| `POST /refund-arrivals` | 模拟退款到账 `{arrival_id, draft_id, slot_nos:[...]}` | 201 / 400 编号不在草案 / 409 |
| `POST /months/close` | 月份封账 `{contract_id, usage_month}` | 201 / 409 已封账 |
| `GET /slots?contract_id=&usage_month=` | 逐分钟占档查询 | 200 |
| `GET /payable?contract_id=&usage_month=` | 当月最新应付（含构成与在途退款） | 200 |
| `GET /refunds/pending?contract_id=` | 未完成退款草案及逐分钟状态 | 200 |
| `GET /bills?contract_id=&usage_month=` | 历史结账单快照 + 全部调整单 | 200 |
| `GET /receipts?contract_id=&usage_month=` | 回执列表（含已撤销） | 200 |
| `POST /batches` | 建批次 `{batch_id, contract_id, usage_month, budget_cap}` | 201 / 404 合约不存在 / 409 重复 / 400 参数 |
| `GET /batches` / `GET /batches/{id}` | 批次列表/详情：任务、各次尝试、预留、已确认、可用预算 | 200 / 404 |
| `POST /dispatches` | 派工申请 `{batch_id, task_id, request_no, executor_id, minute_limit, lease_seconds}` | 201 首次获准 / 200 请求号幂等重发 / 409 冲突或预算不足 / 403 / 404 |
| `GET /dispatches/{id}` | 凭证与终报当前进度（`credential_valid` 按到期时间实时判定） | 200 / 404 |
| `POST /dispatches/{id}/terminal-report` | 终报 `{executor_id, minutes(≥0), result(success/failure)}` | 202 非零用量处理中 / 200 零用量当场结清或幂等重发 / 403 非授权执行器 / 409 内容冲突 / 400 超量 / 404 |
| `GET /tasks?batch_id=&task_id=` | 任务状态与全部尝试（预留、终报、回执、金额） | 200 / 404 |

### 最新应付口径

- 未封账：所有在册（未撤销）回执金额合计。
- 已封账：`bill.total_amount`（封账快照，不变）+ 全部调整单净额
  （迟到使用为正、撤销为负）。在途低价退款另以 `pending_refund` 字段披露，
  不改变"撤销即挂账"的调整金额。

## 代码结构

```
billing/
  store.py        # SQLite 建表、连接、BEGIN IMMEDIATE 事务
  service.py      # 记账/撤销/退款到账/封账/查询；_book_usage_tx 供批次结清复用
  batch_service.py# 批次/任务/派工凭证/终报领域规则与后台结算器
  httpapp.py      # 标准库 ThreadingHTTPServer 适配层（挂载结算器）
tests/
  test_exact_amount.py  # 精金额可复跑用例（服务层，6 组）
  test_concurrency.py   # 真实线程打 HTTP 的并发与端到端用例（4 组）
  test_batch_dispatch.py# 批次派工服务层规则用例（11 组）
  test_batch_http.py    # 批次派工 HTTP 端到端/并发/重启用例（7 组）
run_tests.sh
```

## 批次预算派工

### 预算口径

- 建批次绑定**现有合约**、使用月与整数费用上限 `budget_cap`。
- 派工获准即预留：`reserved = minute_limit × max(low_price, high_price)`。
  预留只是金额冻结，**不占用低价档位**；档位在终报真正入账时才按现有规则分配。
- 不变量（并发下由 `BEGIN IMMEDIATE` 在同一事务内校验）：
  `已确认入账金额 + 所有尚未结清的预留 ≤ budget_cap`。
  - 已确认：批次内全部已结清终报冻结的实际金额（零用量为 0）；
  - 未结清预留：无终报的有效/过期凭证 + `processing` 终报对应尝试的预留；
  - 终报结清后，该笔预留由实际入账金额替代。
- 旧接口直接提交的回执不进批次预算；批次回执日后的撤销/退款也不改变
  已冻结的批次确认金额（`terminal_report.settled_amount` 固定不变）。

### 派工凭证与任务状态机

```
                派工获准
   (无任务则建任务) ──────────▶ active（credential_valid = 未到期）
                                    │
              到期未终报            │ 终报受理（任意结果/用量）
                    │               ▼
                    └────────▶ reported（授权停止）
   到期后可在剩余预算内换人重试；旧尝试保留预留，每次尝试一行 dispatch
```

- 同一任务同一时刻至多一个有效凭证：未到期且未受理终报。
- 终报受理时凭证**仍有效且结果为 success** => 任务 `succeeded`，后续派工 409；
  failure 或过期凭证的终报都不结束任务。过期终报只结算该次用量，
  不影响接手者已取得的凭证。
- 请求号全局幂等：原样重发返回同一凭证（HTTP 200）；改参数重用请求号 409。
- 终报按凭证唯一：原样重发返回同一进度/结算结果；内容冲突 409；
  非授权执行器 403；用量超过 `minute_limit` 400；用量允许为 0。

### 终报两阶段结清（不重复收费、不丢终报）

```
  非零用量 ──受理──▶ processing ──结算器/重启首轮──▶ settled
                     （预留仍冻结）   _book_usage_tx 按现有规则生成回执
  零用量   ──受理──▶ settled（金额 0，无回执，当场完成）
```

- 受理只把终报落库并停止授权，回执 ID 为确定性的 `rcpt-{dispatch_id}`；
- 结算器（HTTP 服务内置守护线程，50ms 轮询；进程重启后首轮兜底）在一个
  IMMEDIATE 事务内完成入账与终报转 `settled`，回执主键 + 终报状态条件更新
  双重兜底，重发/并发/重启都不会重复收费或丢失已受理终报；
- 入账时点才决定低/高价档位分配，因此"按真正入账时的现有计费规则"与
  旧接口 `/usage-receipts` 完全同口径（含封账后自动出调整单）。

## 关键设计取舍

1. **档位实例化**：把 N 个低价分钟建成 N 行而不是计数器。是否"双卖"退化为
   单行状态的条件更新，配合主键约束在数据库层兜底，而不是依赖应用层加锁顺序。
2. **封账即快照**：账单行写入后不再更新；所有迟到事实（迟来使用、撤销）都是
   带符号调整单，满足"新增只出调整单不修改原账"。
3. **高低价撤销不对称**：高价分钟没有稀缺档位，撤销即确认退款责任；低价分钟
   是稀缺资源且已扣款，必须等到账才释放，避免退款未到账就把同一分钟再卖一次。
4. **确定性**：档位按 `slot_no` 升序分配/释放，测试只断言语义与整数金额，
   不依赖时间戳，用例可任意重跑。
5. **预留与入账解耦**：派工只按高价档冻结金额、不碰低价档位，避免预留即
   占用稀缺资源导致死锁式预算碎片；实际档位分配推迟到终报入账时点，
   与旧记账规则共用 `_book_usage_tx`，口径天然一致。
6. **终报先持久后结算**：受理与入账分两阶段、跨事务。受理事实落库即不受
   进程崩溃影响；结算幂等（确定性回执 ID + 条件更新），可由后台线程或
   重启首轮安全重试，杜绝重复收费与丢失终报。
7. **批次口径冻结在终报上**：`settled_amount` 一经结清不再改变，旧接口
   回执、撤销与模拟退款都不回写批次预算，保证"一批任务共享上限"的核算
   不受后续账务调整扰动。
