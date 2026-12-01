# 工作流平台 · 计算时长收费服务

按"每结算月 N 个低价分钟、超出部分高价"计费的记账/封账/撤销/模拟退款服务。
分钟、价格、金额全部为整数；仅依赖 Python 3.11 标准库（含 HTTP 服务与 SQLite）。

## 运行

```bash
# 启动 HTTP 服务
python3 -m billing.httpapp --db /tmp/billing.db --host 127.0.0.1 --port 8080

# 一键复跑全部用例（精金额规则用例 + 真实线程并发用例）
./run_tests.sh
# 或
python3 -m unittest tests.test_exact_amount tests.test_concurrency -v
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

### 最新应付口径

- 未封账：所有在册（未撤销）回执金额合计。
- 已封账：`bill.total_amount`（封账快照，不变）+ 全部调整单净额
  （迟到使用为正、撤销为负）。在途低价退款另以 `pending_refund` 字段披露，
  不改变"撤销即挂账"的调整金额。

## 代码结构

```
billing/
  store.py     # SQLite 建表、连接、BEGIN IMMEDIATE 事务
  service.py   # 全部业务规则（记账/撤销/退款到账/封账/查询）
  httpapp.py   # 标准库 ThreadingHTTPServer 适配层
tests/
  test_exact_amount.py  # 精金额可复跑用例（服务层，6 组）
  test_concurrency.py   # 真实线程打 HTTP 的并发与端到端用例（4 组）
run_tests.sh
```

## 关键设计取舍

1. **档位实例化**：把 N 个低价分钟建成 N 行而不是计数器。是否"双卖"退化为
   单行状态的条件更新，配合主键约束在数据库层兜底，而不是依赖应用层加锁顺序。
2. **封账即快照**：账单行写入后不再更新；所有迟到事实（迟来使用、撤销）都是
   带符号调整单，满足"新增只出调整单不修改原账"。
3. **高低价撤销不对称**：高价分钟没有稀缺档位，撤销即确认退款责任；低价分钟
   是稀缺资源且已扣款，必须等到账才释放，避免退款未到账就把同一分钟再卖一次。
4. **确定性**：档位按 `slot_no` 升序分配/释放，测试只断言语义与整数金额，
   不依赖时间戳，用例可任意重跑。
