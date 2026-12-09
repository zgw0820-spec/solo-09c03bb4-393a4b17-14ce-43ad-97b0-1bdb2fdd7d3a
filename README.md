# 压力表封签换签（双工位）

检定员的封签撕坏了，从封签盒里取一张预印封签换上。本系统提供双工位换签页，
用一条 WAL（预写日志）记录保证“作废旧号 + 绑定新号”一起生效、落盘后才回执。

## 快速开始

```bash
docker compose up --build     # 打开 http://localhost:8080
```

本地裸跑（开发/自测）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --port 8000
```

预置数据在 `seed/preset.json`：5 台仪表（PG-001~005，绑定 SL-1001~1005）、
封签盒 10 张预印号（SL-2001~2010）。首次启动自动播种进 WAL，之后全部状态由 WAL 重放推导。
`data/` 下会生成两份文件：`wal.log`（耐久日志，唯一事实来源）和
`ledger.db`（单据/单号的磁盘索引，可由 WAL 随时重建）。

## 台账内存

检定员补查前几班的换签单时，仪表可能已经换过几次签：单量会一直涨，
但服务不再把所有旧单留在内存里。

- **常驻内存只有当前状态**：仪表当前绑定、封签盒余号，数量与历史单量无关。
- **单据与单号索引落盘**（`ledger.db`，SQLite）：查单、原单重试都是按单号点查，
  旧签作废去向按旧签号点查，都不通读 WAL，也不把整张单表读进内存。
- **成功回执前先提交索引**：工位一收到成功回执，立刻就能按单号查到该单。
- **重启只补检查点之后的 WAL 尾部**；旧版只有 `wal.log`、没有索引的存档，
  首次启动做一次全量迁移建索引，之后正常重启不再通读整份 WAL。
- **台账列表接口只回最近一段**：页面用 `/api/state?orders_limit=50`（默认 50 笔，
  `ORDERS_LIMIT` 环境变量可调），更早的旧单仍可按单号查到；
  不带参数的 `/api/state` 保持旧版行为（全量台账），并新增 `orders_count` 总数。


## 网页能试什么

- **两工位各自换签**：填旧封签号 + 换签单号。
- **两工位并发换同一旧号**：一键同时提交 A、B 两单，只准一单成功；
  另一单收到 `already_replaced`，响应里带换出的新号和胜出的单号。
- **凭原单重试**：同一单号同一旧号重发，取回当次的新号（哪怕该号后来又换过），
  且不产生新的 WAL 同步。
- **按单号查旧单**：台账卡片里的“查单”框可补查前几班的单，直接走磁盘索引。
- **换签并模拟回执丢失**：服务端 WAL 落盘后立刻崩溃，回执永远送不到；
  Docker `restart` 策略拉起后，页面自动凭单号查到盘上记录。
- **重启服务**：演示重启后续办，盘上完整换签全部找回。
- **模拟半写退出**：WAL 尾部留半条帧后崩溃，重启时截断丢弃，可继续换签。
- 顶栏实时显示：WAL 有效记录数、**本进程实际 fsync 次数**、文件大小、
  上次启动重放条数 / 丢弃半写字节数；每单结果显示**等锁耗时、全程耗时、本单 WAL 同步次数**。

## 规则与对应实现

| 规则 | 实现 |
|---|---|
| 新号从未用过的号里取 | 封签盒按序取第一张 `unused` |
| 作废旧号+绑定新号一起生效 | 二者写进**同一条** WAL 记录，一次 fsync 落盘 |
| 落盘后才回执 | 先 `write+fsync` WAL，再提交磁盘索引、再回响应 |
| 盒里没余号保留原绑定 | 不写 WAL、不改状态、单号不消耗，返回 `no_stock` |
| 两工位同旧号只准一单 | 进程内全局锁串行化临界区；后到单查 `voided` 得 `already_replaced`+新号 |
| 原单重试取回当次新号 | 台账按单号幂等，磁盘索引点查命中直接返回历史记录 |
| 旧单改填另一个封签号退回 | 单号已存在但旧号不符 → `409 order_mismatch` |
| 重启找回完整换签（含回执没送到的） | 从落盘检查点补 WAL 尾部；旧版 WAL 首次启动全量迁移建索引 |
| 丢弃半写尾记录后继续 | 逐帧校验长度+CRC32，第一个坏帧处 `ftruncate` |

## WAL 格式

`wal.log` 由帧组成：`[4B 小端 payload 长度][4B crc32(payload)][payload(JSON)]`。
记录类型：`instrument` / `pool_seal`（播种）、`replace`（换签）。
只有换签成功才写 WAL，因此幂等重试、冲突退回、缺号保留的 `wal_synced` 都是 0。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/replace` | 换签。体：`{order_no, old_seal, simulate_crash?}` |
| GET | `/api/orders/{order_no}` | 查换签单（含重启找回的、很早的旧单） |
| GET | `/api/seals/{seal_no}` | 封签溯源：当前绑定 / 作废去向 / 盒中未用 |
| GET | `/api/state` | 仪表、封签盒、台账（默认全量；`?orders_limit=N` 取最近 N 笔）、WAL 统计 |
| GET | `/api/health` | 健康检查（含 pid，用于判断重启） |
| POST | `/admin/kill` | 进程退出（重启续办演示） |
| POST | `/admin/torn` | 写半条帧后退出（半写恢复演示） |

## 半写退出样例

`samples/torn-wal/wal.log` 是预生成的现场：播种 + 两笔完整换签 + 尾部半条帧。
把它复制为 `data/wal.log` 再启动即可看到恢复过程，详见 `samples/torn-wal/README.md`。
重新生成：`python3 scripts/make_torn_sample.py`。

## 自测

```bash
python3 tests/selftest.py
```

起真实 uvicorn 子进程跑 26 项断言：正常换签、幂等重试、改号退回、双工位并发、
回执丢失后重启找回、半写截断续办、盒空保留绑定、封签溯源、二次重启台账完整、
旧版 WAL 迁移后查旧单/重试且常驻内存不随单量增长。

## 目录

```
app/main.py            FastAPI 端点（同步端点 + 线程池 + 全局锁）
app/store.py           WAL 引擎、磁盘台账索引与换签规则
app/static/index.html  双工位换签页（含按单号查旧单）
seed/preset.json       预置仪表与封签号
samples/torn-wal/      半写退出样例
scripts/make_torn_sample.py
tests/selftest.py      端到端自测（26 项）
Dockerfile / docker-compose.yml
```

说明：单进程单实例设计（双工位共用后端）。若要多实例横向扩展，
需要把锁和 WAL 换成外部存储（如 PostgreSQL 事务），不在本演示范围内。
