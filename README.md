# 工作流平台 · 计算时长收费服务

按"每结算月 N 个低价分钟、超出部分高价"计费的记账/封账/撤销/模拟退款服务，
并提供**按批次预算派工**能力：一批任务共享整数费用上限，执行器失联可换人重试，
每次尝试先按高价档预留预算、终报后按实际入账金额替代预留。
在对公汇款核销之上还提供**合约订阅欠款告警**：双阈值状态机按每次账务提交后的
有效应收未核销合计判断，经 HTTP 回调向催收系统投递有顺序、可去重、失败重试的
alert/recovery 通知，重启与多进程共库保序。
分钟、价格、金额全部为整数；仅依赖 Python 3.11 标准库（含 HTTP 服务与 SQLite）。

## 运行

```bash
# 启动 HTTP 服务（内置终报结算后台线程）
python3 -m billing.httpapp --db /tmp/billing.db --host 127.0.0.1 --port 8080

# 一键复跑全部用例（精金额 + 并发 + 批次派工 + 汇款核销 + 欠款告警）
./run_tests.sh
# 或
python3 -m unittest tests.test_exact_amount tests.test_concurrency \
    tests.test_batch_dispatch tests.test_batch_http \
    tests.test_remittance tests.test_remittance_http \
    tests.test_alerting tests.test_alert_http -v

# 欠款告警端到端可复跑验证（自启临时计费服务 + 本地接收端，36 项断言）
python3 tools/alert_verify.py
# 手工演示用本地接收端（JSONL 留痕，支持 --fail-first/--delay 故障注入）
python3 tools/alert_receiver.py --port 9090 --log /tmp/alert-callbacks.jsonl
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
| 对公汇款到账/冲回登记与流水幂等 | `bank_txn` 统一流水号空间；`POST /remittances`、`POST /remittance-reversals`；原样重放 200 不动账、异参重用 409；冲回累计上限 + LIFO 部分撤回 |
| 回执封账成账项、迟到即账、撤销销账 | `receivable_item` 一行一回执；钩子挂在 `close_month`/`_book_usage_tx`/`cancel_receipt`，批次结算同路径；旧库 `init_db` 幂等回填 |
| 核销顺序/可拆分/旧核销不重排 | `recon_ledger` 只追加；引擎按汇款登记 seq、账项月+回执号贪心追加 writeoff；撤回以 withdraw 分录冲减并触发再核销 |
| 查汇款净额/未核销余额、账项欠款/来源、逐笔核销撤回原因 | `GET /remittances`、`GET /receivables`、`GET /recon-entries`、`GET /reconciliation` 一致快照 + `check_invariants` 恒等式自检 |
| 按合约订阅欠款告警（上限/下限双阈值、初态静默） | `alert_subscription` 记录订阅编号/合约/接收地址/两整数阈值（上限>下限、下限≥0）；创建时按当时欠款定 `normal/alert` 初态且不发通知 |
| 只在跨阈值边界时发 alert/recovery，迟滞带不重复 | `alerting.evaluate_contract_tx` 挂在每个账务事务末尾：normal 且欠款≥上限→alert；alert 且欠款≤下限→recovery；同一提交只按最终欠款判定一次 |
| 封账/迟到用量(含派工结算)/撤销/汇款/冲回全部触发 | 五个事务钩子（`month_closed/late_after_close/receivable_cancelled/remittance_arrival/bank_reversal`）统一调用评估；批次结算复用 `_book_usage_tx` 同路径 |
| 通知稳定编号、内容固定、可去重 | `alert_notification` 每行一条跃迁；`NTF-<全局seq>` 稳定编号 + `payload_json` 固定字节；重试只重发同一内容，附 `X-Alert-Notification-Id` 头 |
| 同订阅有序、失败有间隔重试、2xx 后才下一条 | 队首认领（最小 `sub_seq` 未 delivered）+ 条件 UPDATE；超时/连接失败/非 2xx 指数退避重试；收到 2xx 才标记 delivered 并放行下一条 |
| 重启/多进程共用库仍保序、不重复并发投递 | 认领带 `locked_by/locked_at` 租约；跨进程条件认领互斥，崩溃锁过期可接管；不同订阅各有队首、投递线程并发互不阻塞 |
| HTTP 停用订阅 | `POST /alert-subscriptions/{id}/disable`（或 `/alert-subscriptions/disable` body）；停用后评估跳过；已入队通知按行内 `callback_url` 快照继续投递 |
| 本地接收端可复跑验证 + 调用说明 | `tools/alert_receiver.py`（JSONL 接收端/故障注入）、`tools/alert_verify.py`（36 项端到端断言）、`tests/test_alerting.py` + `tests/test_alert_http.py`（21 组用例） |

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
| `POST /remittances` | 登记对公汇款到账 `{contract_id, bank_serial, amount}`（正整数） | 201 首次 / 200 流水原样重放 / 409 异参重用 / 400 / 404 |
| `POST /remittance-arrivals` | 同上（别名） | 同上 |
| `POST /remittance-reversals` | 登记银行冲回 `{bank_serial, original_serial, amount}` | 201 / 200 重放 / 409 异参或累计超原额 / 400 / 404 |
| `POST /remittance-reversal` | 同上（别名） | 同上 |
| `GET /remittances?contract_id=` | 每笔汇款：实收净额、累计冲回、当前有效核销、未核销余额、逐账项去向、冲回记录 | 200 / 404 |
| `GET /receivables?contract_id=` | 每笔账项：面额、状态、已核销、**欠款**、**当前资金来源**（按汇款聚合） | 200 / 404 |
| `GET /recon-entries?contract_id=` | 逐笔**核销/撤回**台账：金额、原汇款、账项、触发原因、关联被撤回分录 | 200 |
| `GET /recon-ledger?contract_id=` | 台账别名 | 200 |
| `GET /reconciliation?contract_id=` | 上述三份数据的**同一一致性快照** + 合计恒等式 | 200 / 404 |
| `POST /alert-subscriptions` | 建欠款告警订阅 `{subscription_id, contract_id, callback_url, upper_threshold, lower_threshold}`（整数，上限>下限，下限≥0）；返回初态 `state` 与当时 `current_arrears`，**不发通知** | 201 / 400 参数 / 404 合约 / 409 订阅重复 |
| `POST /alert-subscriptions/{id}/disable` | 停用订阅（幂等）；停用后不再产生新通知，已入队通知继续投递原地址 | 200 / 404 |
| `POST /alert-subscriptions/disable` | 停用别名入口，body `{"subscription_id":"..."}` | 200 / 400 / 404 |
| `POST /alert-subscriptions/{id}/enable` | 重新启用：按当前欠款重置初态（不发通知） | 200 / 404 |
| `GET /alert-subscriptions?contract_id=&status=` | 订阅列表：状态机态、启用状态、实时欠款、通知总数/已送达/待投递计数 | 200 |
| `GET /alert-subscriptions/{id}` | 单个订阅详情 | 200 / 404 |
| `GET /alert-notifications?subscription_id=&contract_id=` | 通知队列（按订阅内序号）：稳定编号、类型、触发欠款、原因、固定 payload、投递状态/尝试次数/最近错误 | 200 |
| `GET /alert-notifications/{id}` | 单条通知详情（含解析后的 `payload`） | 200 / 404 |
| `/subscriptions...` | 上述 `/alert-subscriptions...` 的同义别名（建/查/停用/启用） | 同上 |

### 最新应付口径

- 未封账：所有在册（未撤销）回执金额合计。
- 已封账：`bill.total_amount`（封账快照，不变）+ 全部调整单净额
  （迟到使用为正、撤销为负）。在途低价退款另以 `pending_refund` 字段披露，
  不改变"撤销即挂账"的调整金额。

## 对公汇款核销

财务按合约登记银行已到账的对公汇款；银行部分或全部冲回原汇款时也登记。
汇款只核销**已形成的应收账项**，不连接真实银行；金额仍全部为整数。
原发票（`bill` 快照）、调整单（`adjustment`）、价档（`low_slot`）、
派工预算（批次口径冻结）的规则与口径全部不变。

### 账项从哪里来、到哪里去

- 每张**正金额**用量回执（`receipt.total_amount > 0`）在所属月**封账时**
  成为一笔应收账项 `receivable_item`（一行对应一张回执，主键即回执号）。
- **封账后迟到入账**的正金额回执，在入账事务内立即成为账项（批次终报经
  `_book_usage_tx` 结算出的回执走同一路径）。
- **撤销回执时撤销它的账项**：账项置 `cancelled`，其当前有效核销逐笔撤回，
  占用金额分别退回各原汇款的可用余额，随后在同一事务内按规则核销其他账项。
- 模拟退款到账（`/refund-arrivals`）仍只释放低价档位、走既有退款草案规则，
  **不是汇款冲回**，不写任何核销台账、不改变汇款余额。
- 未封账月份的回执尚不是账项，不参与核销；零金额回执不成账。
- 恒等关系（已封账合约月）：`Σ 活跃账项面额 = bill.total + Σ 调整单净额`，
  因此旧接口的应付查询与新的账项查询天然对得上。

### 核销顺序与"只追加、不重排"

每次**汇款到账、冲回、应收增加（封账/迟到）、账项撤销**后，都在触发事件的
同一个 `BEGIN IMMEDIATE` 事务内运行增量核销引擎：

```
汇款（按到账首次登记顺序 bank_txn.seq 升序）
  取可用余额 = 实收净额(到账-累计冲回) - 当前有效核销
    对 账项（使用月升序，同月按回执编号 receipt_id 升序）
      核销额 = min(汇款可用余额, 账项欠款)   # 可拆分，双向多对多
```

- 引擎只**追加新的核销分录**，已有核销永远有效：哪怕更早月份的账项后来才
  出现，旧汇款对晚月账项的核销也不重排；新出现的早月账项只用当时各汇款的
  剩余可用余额（含老汇款结余）按顺序补核。
- 每笔核销是 `recon_ledger` 中一条 `writeoff`；当前资金来源 = 同
  `(汇款, 账项)` 的 writeoff 减 withdraw 净额。

### 银行冲回的特殊撤回顺序

冲回登记自带独立流水号与正整数金额，并必须指向一笔 `arrival` 原汇款；
累计冲回 `Σ reversal.amount ≤ 原汇款金额`，超限 409。冲回金额按以下顺序消化：

1. 先消耗该汇款的**未核销余额**（`净额 - 有效核销`），此部分不撤回任何核销；
2. 不足时，从该笔汇款**最新发生的核销**（`recon_ledger.seq DESC`）开始
   LIFO 撤回，每条核销允许只撤回一部分（`withdraw` 分录通过
   `reverses_entry_id` 记录被撤回的核销与本次金额）；
3. 其他汇款、其他账项上的有效核销一律保留；
4. 撤回后引擎立即重跑：剩余可用汇款按同一顺序填补重新出现的欠款
   （可能来自其他汇款，也可能来自本笔冲回后仍保留的余额）。

### 流水号幂等与冲突

`bank_txn.bank_serial` 在到账/冲回共用的流水号空间内全局唯一：

- 首次受理：插入登记 + 同事务核销/撤回，返回 201；
- **已受理流水原样重发**（到账比对 `contract_id/amount`；冲回比对
  `original_serial/amount`）：返回原登记结果（HTTP 200，
  `idempotent_replay=true`），**不再动账**、不新增台账；
- 同一流水号异参重用（含把到账流水号当冲回流水号）：409。

### 查询与审计

- `GET /remittances`：每笔汇款 `gross_amount / reversed_amount / net_amount`
  （实收净额）、`written_off_amount`、`available_balance`（未核销余额）、
  `reversals[]` 与 `allocations[]`（当前核销了哪些账项、各多少）。
- `GET /receivables`：每笔账项 `amount / covered_amount /
  outstanding_amount`（欠款）与 `funding_sources[]`（当前资金来自哪些
  汇款、各多少）；已撤销账项欠款为 0、来源为空。
- `GET /recon-entries`：按 `seq` 排列的逐笔台账，每条含 `entry_type`
  （writeoff/withdraw）、`amount`、`remittance_serial`（原汇款）、
  `receivable_id`（账项=回执号）、`reason`（触发原因码）、
  `trigger_serial`（触发事件）、`reverses_entry_id`、中文 `reason_desc`。
  余额如何由**核销、撤回、再次核销**形成可逐笔还原。
- `GET /reconciliation`：以上三份数据在一个一致性读快照内返回，并附
  `totals` 恒等式：`实收净额合计 = 有效核销合计 + 未核销余额合计`、
  `活跃账项面额 = 已核销 + 欠款`，两侧核销合计相等。

触发原因码：`remittance_arrival`（到账）、`month_closed`（封账成账）、
`late_after_close`（迟到回执）、`receivable_cancelled`（账项撤销退回重核）、
`bank_reversal`（冲回撤回/补核）；账项另有 `legacy_backfill` 标记。

### 旧库开通与并发/重启安全

- `init_db` 建表后执行**幂等回填**：把旧库中"当时已封账（存在 `bill`）、
  回执 `status='open'`、`total_amount>0`"的回执补登为 `legacy_backfill`
  账项，视为此前从未登记过汇款；重复初始化、服务重启都不会重复建账。
- 所有登记/核销/撤回/账项变动都在 `BEGIN IMMEDIATE` 事务内串行化，
  事件行与台账分录同事务提交；查询走一致性读事务。并发登记、并发冲回、
  与旧接口记账/撤销竞争后，`remittance.check_invariants(conn, contract_id)`
  校验全部恒等式与引用归属（测试中每次关键步骤后调用），不会出现半笔核销、
  同一资金重复使用或找不到资金来源的账项。
- 核销是请求内同步完成的，没有待结算中间态；重启后回填幂等、台账即最终态。

### 手工复跑示例

```bash
python3 -m billing.httpapp --db /tmp/billing.db --host 127.0.0.1 --port 8080
# 建合约（10/30 两档、3 个低价分钟）→ 回执 4 分钟（3*10+30=60）→ 封账
curl -s -X POST localhost:8080/contracts -d '{"contract_id":"C1","low_price":10,"high_price":30,"low_quota":3}'
curl -s -X POST localhost:8080/usage-receipts -d '{"receipt_id":"r1","contract_id":"C1","usage_month":"2026-11","minutes":4}'
curl -s -X POST localhost:8080/months/close -d '{"contract_id":"C1","usage_month":"2026-11"}'
# 登记到账 50：r1 核销 50，欠款 10
curl -s -X POST localhost:8080/remittances -d '{"contract_id":"C1","bank_serial":"B-001","amount":50}'
# 银行冲回 20：先吃 0 未核销余额 => 从最新核销撤回 20（r1 仅剩 30 已核，欠 30）
curl -s -X POST localhost:8080/remittance-reversals -d '{"bank_serial":"R-001","original_serial":"B-001","amount":20}'
# 看同一合约的汇款净额/余额、账项欠款/来源、逐笔台账与快照
curl -s 'localhost:8080/remittances?contract_id=C1'
curl -s 'localhost:8080/receivables?contract_id=C1'
curl -s 'localhost:8080/recon-entries?contract_id=C1'
curl -s 'localhost:8080/reconciliation?contract_id=C1'
```

## 合约订阅欠款告警

财务不必再盯着核销查询：为合约建立欠款订阅后，计费服务在每次账务事务提交的
最终欠款上跑双阈值状态机，把**有顺序、可去重**的 alert/recovery 通知通过
HTTP 回调推给催收系统；投递由服务进程内的后台投递器自行完成，失败按间隔重试。

### 口径与状态机

- 订阅字段：`subscription_id`（调用方提供的稳定编号）、`contract_id`、
  `callback_url`（http/https 接收地址）、`upper_threshold`、`lower_threshold`
  （两个整数；**上限严格大于下限，下限可为 0**，布尔/小数/字符串拒绝）。
- 欠款 = 该合约**当前有效应收**（`receivable_item.status='active'`）的
  `面额 − 有效核销净额` 合计，与 `GET /reconciliation` 的
  `totals.receivable_outstanding` 同口径；已撤销账项不计。
- 建订阅（或重新启用）时用**当时**欠款定初态：`欠款 ≥ 上限 → alert`，
  否则 `normal`；**这一步不发通知**。
- 之后每个账务写事务末尾（与核销引擎同一 `BEGIN IMMEDIATE` 事务，在提交前
  对最终数据评估一次）：

```
 normal ── 欠款 ≥ upper ──▶ alert    （产生一条 type=alert 通知）
 alert  ── 欠款 ≤ lower ──▶ normal   （产生一条 type=recovery 通知）
 两阈值之间为迟滞带，不跃迁、不通知
```

- 判定覆盖全部要求的事务来源，原因码与核销台账一致：
  `month_closed`（封账成账）、`late_after_close`（封账后迟到用量，**含派工
  后台结算**——批次结清复用 `_book_usage_tx`）、`receivable_cancelled`
  （回执撤销销账重核）、`remittance_arrival`（汇款到账）、`bank_reversal`
  （银行冲回撤回/补核）。模拟退款到账只释放低价档位、不动核销与欠款，不触发。
- 一个提交内"先撤回再补核销"（冲回/撤销的既有流程）只在事务末尾评估一次，
  中间欠款不可见；事务回滚则通知一并回滚。相邻两次提交各自评估，即使背靠背
  快速跨过两个阈值，也会留下 `sub_seq=1,2` 两条通知（服务层
  `test_04` 与 HTTP `test_01/verify 场景1` 覆盖）。

### 通知报文（POST 到 callback_url）

每条通知一行 `alert_notification`，稳定编号 `notification_id = NTF-<全局序号>`
（重试不变），`payload_json` 在产生时固化，重试逐字节重发。请求头另带
`X-Alert-Notification-Id / X-Alert-Subscription-Id / X-Alert-Event-Type`。

```json
{
  "notification_id": "NTF-0000000001",
  "subscription_id": "SUB-FIN-01",
  "contract_id": "C-ALERT",
  "type": "alert",
  "arrears_amount": 100,
  "upper_threshold": 80,
  "lower_threshold": 20,
  "reason": "month_closed",
  "reason_desc": "月份封账形成应收账项，欠款变动",
  "trigger_ref": "2026-12",
  "sequence": 1,
  "occurred_at": "2026-12-02T04:43:25.368784+00:00",
  "event_type": "alert",
  "outstanding_amount": 100
}
```

接收方应以 `notification_id` 去重（同一编号可能因重试/进程接管被多次投递，
内容完全相同）；对每条通知返回 **2xx** 即视为送达。

### 顺序、重试与多进程

- **每订阅严格 FIFO**：投递调度器只认领该订阅 `MIN(sub_seq)` 且未
  `delivered` 的队首；认领用条件 UPDATE 置 `delivering + locked_by +
  locked_at`；只有收到 2xx 才置 `delivered`，下一条才会成为队首。
- **失败重试**：连接失败、超时、非 2xx（含 500）都把消息退回 `pending` 并按
  指数退避（默认基数 0.5s、上限 10s；可用环境变量调小）重试**同一编号、
  同一内容**；`attempts/last_error/next_attempt_at` 全部落库可查。
- **跨进程/重启**：所有状态在同一 SQLite 库；认领条件包含
  `pending 且到期` 或 `delivering 且锁租约过期`（默认 30s），因此多个服务
  进程共用库时一条通知同一时刻只被一个投递者尝试；进程崩溃后租约过期可被
  其他进程或重启后的投递器接管，订阅顺序不破坏（`test_07` 重启、
  `test_08` 两个真实子进程共库、服务层 `test_10` 认领互斥）。
- **并发不互相阻塞**：调度线程认领后为每条通知派一个守护投递线程做 HTTP；
  不同订阅并发投递，某个接收端慢/故障只阻塞该订阅自己的队首；账务请求由
  `ThreadingHTTPServer` 请求线程处理，与投递线程完全隔离
  （`test_03b/test_06`）。
- **停用**：`POST /alert-subscriptions/{id}/disable` 后评估只选 `active`
  订阅，不再产生新通知；停用前已落库的通知不取消，且 `callback_url` 在
  通知行内有快照，仍投送到订阅时的原地址，队列排空不受订阅状态影响。
  重新启用（`/enable`）按当时欠款重置初态、不补通知。不同订阅独立判断、
  独立队列。

投递节奏可用环境变量调整（服务启动时读取；测试/验证脚本直接注入更快的参数）：
`BILLING_ALERT_POLL`（调度间隔秒，默认 0.1）、
`BILLING_ALERT_RETRY_BASE`（退避基数，默认 0.5）、
`BILLING_ALERT_RETRY_MAX`（退避上限，默认 10）、
`BILLING_ALERT_HTTP_TIMEOUT`（单次 HTTP 超时，默认 8）、
`BILLING_ALERT_LOCK_STALE`（认领租约秒，默认 30）。

### 手工复跑：本地接收端 + 订阅/停用调用

终端 1 启动本地接收端（回调追加到 JSONL，可用 `--fail-first N` 制造前 N 次
非 2xx 以观察重试去重）：

```bash
python3 tools/alert_receiver.py --host 127.0.0.1 --port 9090 \
    --log /tmp/alert-callbacks.jsonl
# 想观察重试：python3 tools/alert_receiver.py --port 9090 \
#   --log /tmp/alert-retry.jsonl --fail-first 2 --fail-status 500
```

终端 2 启动计费服务：

```bash
python3 -m billing.httpapp --db /tmp/billing-alert.db --host 127.0.0.1 --port 8080
```

终端 3 走完整链路（价格 1/1、配额 0，100 分钟回执金额恰为 100）：

```bash
# 1) 建合约
curl -s -X POST localhost:8080/contracts \
  -d '{"contract_id":"C-ALERT","low_price":1,"high_price":1,"low_quota":0}'

# 2) 建订阅：上限 80、下限 20；此刻欠款 0 -> 初态 normal，不发通知
curl -s -X POST localhost:8080/alert-subscriptions \
  -d '{"subscription_id":"SUB-FIN-01","contract_id":"C-ALERT",
       "callback_url":"http://127.0.0.1:9090/callbacks",
       "upper_threshold":80,"lower_threshold":20}'

# 3) 受理 100 分钟回执并封账：欠款 100 >= 80 -> 接收端收到 alert(NTF-...)
curl -s -X POST localhost:8080/usage-receipts \
  -d '{"receipt_id":"r-a","contract_id":"C-ALERT","usage_month":"2026-12","minutes":100}'
curl -s -X POST localhost:8080/months/close \
  -d '{"contract_id":"C-ALERT","usage_month":"2026-12"}'

# 4) 登记汇款 100：核销后欠款 0 <= 20 -> 接收端收到 recovery
curl -s -X POST localhost:8080/remittances \
  -d '{"contract_id":"C-ALERT","bank_serial":"B-A","amount":100}'

# 5) 查询通知队列与投递状态（attempts/delivery_status/last_error）
curl -s 'localhost:8080/alert-notifications?subscription_id=SUB-FIN-01'

# 6) 停用订阅（幂等）：此后欠款再变化也不再产生新通知；
#    停用前已产生但未送达的通知仍会重试到原地址
curl -s -X POST localhost:8080/alert-subscriptions/SUB-FIN-01/disable
# 等价别名：curl -s -X POST localhost:8080/alert-subscriptions/disable \
#   -d '{"subscription_id":"SUB-FIN-01"}'
```

接收端留痕在 `/tmp/alert-callbacks.jsonl`（每行一条记录，含完整 `body` 与
`response_status`）；`curl -s localhost:9090/__control/state` 可看故障规则。
上面的 curl 示例使用固定编号与 `/tmp/billing-alert.db`，重复手工执行前先
`rm -f /tmp/billing-alert.db*`（或换用新的合约/订阅编号）；**可复跑验证**请用
`python3 tools/alert_verify.py`（每次临时目录 + 随机端口 + 快速重试节奏）或
`./run_tests.sh`（含 21 组告警用例的完整回归）。

## 代码结构

```
billing/
  store.py        # SQLite 建表、连接、BEGIN IMMEDIATE / 一致性读事务
  service.py      # 记账/撤销/退款到账/封账/查询；_book_usage_tx 供批次结清复用；
                  # 账项生命周期钩子（封账/迟到成账、撤销销账）
  remittance.py   # 对公汇款登记/冲回、账项与核销台账、顺序核销引擎、LIFO 撤回、
                  # 旧库回填、查询快照与不变量自检
  batch_service.py# 批次/任务/派工凭证/终报领域规则与后台结算器
  alerting.py     # 订阅/通知表领域服务：欠款口径、双阈值状态机评估钩子、
                  # 稳定编号与固定载荷、AlertDeliveryWorker 有序重试投递器
  httpapp.py      # 标准库 ThreadingHTTPServer 适配层（挂载结算器、核销与告警路由）
tests/
  test_exact_amount.py  # 精金额可复跑用例（服务层，6 组）
  test_concurrency.py   # 真实线程打 HTTP 的并发与端到端用例（4 组）
  test_batch_dispatch.py# 批次派工服务层规则用例（11 组）
  test_batch_http.py    # 批次派工 HTTP 端到端/并发/重启用例（7 组）
  test_remittance.py    # 对公汇款核销服务层精规则用例（10 组，含旧库回填/跨汇款补核）
  test_remittance_http.py# 核销 HTTP 端到端/并发冲回/重启/旧库启动用例（7 组）
  test_alerting.py      # 欠款告警服务层规则用例（10 组：初态/边界/双提交/
                        #   同事务最终口径/停用/独立订阅/认领互斥）
  test_alert_http.py    # 告警 HTTP+本地接收端端到端（11 组：顺序载荷/500 与
                        #   超时与拒连重试同内容/FIFO/停用/订阅隔离/重启/
                        #   双进程共库/派工结算触发/并发不阻塞/路由校验）
  alert_receiver.py     # 测试与验证共用的可编程本地 HTTP 接收端
tools/
  alert_receiver.py     # 独立本地接收端 CLI（JSONL 留痕、--fail-first/--delay、
                        #   /__control/* 运行时故障注入）
  alert_verify.py        # 可复跑端到端验证脚本（36 项断言，退出码即结果）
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
8. **告警判定与账务同事务、只看最终态**：评估挂在五个核销事务钩子的末尾、
   提交之前，复用同一把 `BEGIN IMMEDIATE` 写锁与最终欠款；一次提交内的
   撤回/补核中间态不会产生假跃迁，通知行与状态机更新随账务原子提交或回滚，
   不需要额外的事件表/消息总线。
9. **顺序靠"订阅队首认领"、可靠靠稳定编号 + 租约**：通知一旦产生即固化
   `notification_id` 与 `payload_json`，重试字节不变供接收方去重；投递侧
   只认领每订阅最小未送达序号，2xx 才推进，跨进程用条件 UPDATE + 锁租约
   互斥与接管。投递是异步并发的守护线程，网络等待绝不阻塞账务请求或其他
   订阅；语义为 at-least-once + 稳定去重键，而不是追求"恰好一次"的分布式
   事务（接收方去重是需求明确的协作方式）。
