# sluice

嵌入式网关的「总线 + 存储」基础库，对应 `docs/design.md`。
纯标准库实现，零第三方运行时依赖（`sqlite3` / `asyncio` / `threading`）。

> 👈 **新手请先阅读[《使用手册》](docs/使用手册.md)**：5 分钟跑通第一个程序、七大场景现成代码、常见坑 FAQ。

## 模块

| 文件 | 职责 |
|---|---|
| `sluice/bus.py` | 内存扇出、通配符路由（`#` 多级 / `+` 单级）、每订阅者独立有界队列、四种背压策略 |
| `sluice/store.py` | 唯一写入口 `commit(ops, durability)`；攒批（100ms / 500 条）；FULL 插队；checkpoint 归属；读线程池；版本自检；`read_samples` 按天路由查询（强制日期范围契约）；任务事务与遥测分列排队（遥测优先） |
| `sluice/ops.py` | 声明式 Op：样本、事件、位点、死信、KV、outbox，全部在存储线程事务内执行 |
| `sluice/kv.py` | 命名空间 KV、TTL、内存镜像读、提交后变更通知 |
| `sluice/log.py` | 位点消费、重放、DLQ（写库类 handler 与位点同事务；副作用类至少一次）；`consume_batch` 批量快路径（每批一次提交，fsync 摊批，失败降级逐事件） |
| `sluice/tasks.py` | 库内任务：`drop_expired`、`rollup_1m/5m/1h`、`kv_sweep`、`dlq_prune`、`event_prune`（按消费位点清理事件，无消费者的 stream 不删）、`outbox_prune`（只清已发送/失败终态条目），增量分片可续跑。**属存储层组件（非门面）**，换后端时随 `store.py`/`ops.py` 一并替换 |
| `sluice/readpool.py` | 只读线程池（`query_only=1`、`wal_autocheckpoint=0`、短事务） |
| `sluice/source.py` | 采集源 `Source` 协议（应用侧实现） |
| `sluice/metrics.py` | `Metrics` 协议、`NullMetrics`、`InMemoryMetrics` |
| `sluice/compat.py` | SQLite WAL-reset 缺陷版本自检（修复于 3.51.3，回移 3.44.6 / 3.50.7；已撤回的 3.52.0 亦判为不安全）；旧版本可 `allow_old_sqlite=True` 进入单连接降级模式（仅存储线程持有连接，读经存储线程排队） |

## 环境

Python ≥ 3.11；SQLite ≥ 3.51.3（或回移版 3.44.6 / 3.50.7；已撤回的 3.52.0 除外）。SQLite 版本过低时 `Store()`
构造直接抛 `SqliteVersionError`——确需运行旧版请显式传 `allow_old_sqlite=True` 进入
单连接降级模式（仅存储线程持有连接，读也经存储线程排队，吞吐下降）。

## 用法

库为 asyncio 设计：**事件循环线程不碰 SQLite**，涉及存储的门面 API（`commit`/
`append`/`consume`/`kv.set`/`read`/`close` 等）都是协程；`Bus.publish`/`Bus.subscribe`/
`Kv.get`/`Store.offer` 等内存操作为同步方法。非事件循环线程（如采集源线程）只允许
`offer()` 非阻塞提交、`read_sync()` 同步读、`run_in_store_sync()` 与 `close_sync()`。

```python
import asyncio
from sluice import Bus, Durability, DurableLog, Kv, Policy, Retention, SeriesId, Store, Tasks, TimestampMs
from sluice.ops import SampleOp, AppendEventOp

async def main():
    store = Store("gateway.db", retention=Retention(raw_days=7, keep_1m_days=30, keep_5m_days=180))
    kv = Kv(store)
    log = DurableLog(store)
    tasks = Tasks(store)

    await kv.reload()   # 启动必调：从库重建 KV 内存镜像（漏调则重启后 get 返回 MISSING）

    # 高频遥测批量走 offer（非阻塞；返回 False 表示队列满，需退避）。
    # SeriesId/TimestampMs 是零开销类型标签：传错位（ts 当点位）在 IDE/类型检查期即报错
    sid = SeriesId(1)
    store.offer([SampleOp(sid, TimestampMs(1_700_000_000_000), 21.5)], Durability.NORMAL)
    await store.commit([SampleOp(sid, TimestampMs(1_700_000_000_000), 21.5)], Durability.NORMAL)  # 需确认时用 commit
    seq = await log.append("cmd", "reboot", {"by": "remote"})   # 事件默认 FULL

    # 位点消费：handler 返回的 ops 与位点推进合并为同一次提交（写库类恰好一次）；
    # 副作用类 handler 至少一次，按 ev.seq 幂等去重
    async def handle_cmd(ev):
        return None                                             # 不产生写操作；写库则返回 [op, ...]
    n = await log.consume("cmd", "local", handle_cmd)           # 同一 (consumer, stream) 并发消费抛 ConsumeConflictError

    # 库内不起定时器，由应用调度；建议节奏：rollup_1m 每分钟、kv_sweep 每分钟、
    # drop_expired / event_prune / outbox_prune 每天
    await tasks.rollup_1m()
    await tasks.drop_expired()
    await tasks.kv_sweep()
    await tasks.event_prune()

    bus = Bus()
    sub = bus.subscribe("gw1/+/temp", policy=Policy.DROP_NEWEST, maxsize=1024)
    bus.publish("gw1/dev1/temp", 21.5)
    async for msg in sub:          # 内存订阅消费（进程内扇出，与存储无关）
        ...

    await store.close()            # 等待队列清空后关库；此后提交抛 StoreClosed

asyncio.run(main())
```

### 写路径选择

| API | 语义 | 适用 |
|---|---|---|
| `offer(ops)` | 非阻塞入队，队列满返回 `False`，无逐批确认 | 高频遥测、采集线程热路径 |
| `commit(ops, durability)` | 有确认（攒批 100ms / 500 条窗口），失败整批回滚抛回 | 低频命令/配置；**不要**在高频循环逐条 commit（受攒批窗口限流） |

Durability：遥测样本 `NORMAL`（掉电可能丢上次 checkpoint 后的批）；命令/配置/位点默认
`FULL`（逐批 fsync，插队立即提交）。

### 错误处理速查

| 异常 | 含义 | 处置 |
|---|---|---|
| `StoreBusy` | 有界事务队列满 | 退避重试（`offer` 以返回 `False` 表达同一语义） |
| `SluiceTimeout` | FULL 在自适应阈值内未确认落盘，**结果未知** | 按幂等重试 |
| `StoreClosed` | 库已关闭 | 停止提交，走关停流程 |
| `BusClosed` | Bus 已关闭 | 停止 `publish`/`subscribe`，走关停流程 |
| `ConsumeConflictError` | 同一 (consumer, stream) 已有 consume | v1 单消费者：等待结束或换 consumer |
| `StoreWriteError` | 存储后端错误（`__cause__` 保留根因） | 记录告警；整批已回滚，可安全重提 |
| `SqliteVersionError` | SQLite 版本低于安全线 | 升级 SQLite 或 `allow_old_sqlite=True` 降级 |

## 北向投递（outbox）

`OutboxAddOp` 与业务写入同事务入库（业务成功 ⇔ 消息必达本地队列），发送驱动由应用
调度器周期调用（库不起定时器）；投递语义为**至少一次**，靠稳定 `outbox_id` 由下游
幂等去重（崩溃在「已读未发」窗口会重发）：

```python
import time
from sluice.ops import OutboxAddOp, OutboxDoneOp, OutboxFailOp, OutboxRetryOp

async def dispatch(store, send_to_cloud):
    now = int(time.time() * 1000)
    for oid, topic, payload, attempts, next_at, created_at in await store.read_outbox_pending(limit=100):
        if await send_to_cloud(topic, payload):
            await store.commit([OutboxDoneOp(oid)], Durability.NORMAL)
        elif attempts >= 8:
            await store.commit([OutboxFailOp(oid)], Durability.NORMAL)   # 失败终态：不再投递，留待运维排查
        else:
            await store.commit([OutboxRetryOp(oid, now + min(60_000, 1000 * 2 ** attempts))], Durability.NORMAL)
```

已发送（state=1）/ 失败（state=2）条目由 `tasks.outbox_prune` 到期清理（保留期按入队
时间计）；待发送（state=0）永不清理。三个状态 op 都只作用于待发送条目并返回命中数，
重复标记幂等可见。**应用必须设置重试上限**（如示例的 `attempts >= 8`）：上限策略库不
强制（原语与策略分工），漏判会导致失败条目无限重试、attempts 无界增长。`OutboxFailOp`
可附失败原因（落库 `last_error`），运维经 `store.read` 查询 `state=2` 条目排查。

人工重投失败终态条目（根因修复后）：`OutboxRequeueOp` 把条目重置回待发送
（清空 `last_error`、`attempts` 归零、`created_at` 刷新为重投时刻——全新投递周期，
重试上限与 `outbox_prune` 保留期均重新计时，重投后再失败不会被立即清理）：

```python
from sluice.ops import OutboxRequeueOp

n = (await store.commit([OutboxRequeueOp(oid)], Durability.FULL)).results[0]
# n == 1：已重新可投递；n == 0：条目不在失败终态（已发送/已是待发送）
```

## 设计约束的落地位置

- **事件循环不碰 SQLite**：写走 `Store.commit/offer` 入队；读走 `store.read()`（线程池）；`read_sync()` 在事件循环线程调用会直接抛 `RuntimeError`。
- **跨线程只走 `call_soon_threadsafe`**：`Store._deliver`、`Kv._dispatch`、`Subscription._wake` 三处。
- **热路径只传不可变对象**：Op、Event、KvChange、PublishResult 均为 frozen dataclass。
- **checkpoint 只由存储线程发起**：写连接 `wal_autocheckpoint=0`，读连接同样关闭自动 checkpoint，`_maybe_checkpoint` 仅在存储线程的批处理间隙执行。
- **不静默吞数据**：队列满 `offer()` 返回 `False` / `commit()` 抛 `StoreBusy`；BLOCK 订阅者拒绝体现在 `PublishResult.rejected`；提交失败整批回滚并抛回调用方。
- **错误包装**：写事务（`_flush`）与读查询（`_fetch_all`）的 sqlite 后端错误在 Store 边界包装为 `StoreWriteError`（`__cause__` 保留根因）；应用 op 抛出的异常原样透传。
- **任务让位**：`run_in_store` 的任务片走独立有界队列（默认 32），遥测优先，每 4 个遥测批让出一个任务片，避免大任务事务挤压 NORMAL 攒批窗口。
- **SQL 收拢**：门面层（log/kv/bus）不书写 SQL；读查询语义化在 `Store`（`read_events`/`read_offset`/`read_dlq` 等），换后端改动面圈定在 `store.py`/`ops.py`/`tasks.py`。
- **指标安全封装**：Bus/Log/Store/Tasks 的所有指标调用统一走安全封装（`metrics.safe_count/safe_observe`），坏 Metrics 实现不影响业务路径；非阻塞提交（`offer`）无等待者，其失败经 `store.commit_fail` / `store.worker_error` 指标暴露，不回传调用方。
- **构造即初始化**：`Store(path)` 返回即完成版本自检、schema 初始化/迁移（迁移前自动 backup），可能阻塞秒级；不要在热路径构造。
- **Q7 自适应标定**：`full_timeout` 默认按设备实测自适应（阈值 = 4×FULL 端到端 p99，50ms 起步 / 5s 上限；显式传参钉死）；`wal_fsync_bytes` 保持静态参数（eMMC 的 fsync 固定开销主导延迟，水位收缩收益有限）。

## 数据模型与保留

- 原始样本按天分表 `sample_YYYYMMDD`，过期整表 `DROP TABLE`；启动时预建未来 2 天表。
- 降采样阶梯：`sample_1m`（30 天）/ `sample_5m`（180 天）/ `sample_1h`（永久，可配），按 `(series_id, ts)` 主键前缀分批删除，水位记在 `task_state`。
- 以 `store` 复用同一 SQLite 文件时 `PRAGMA user_version` 记录 schema 版本，升级前用 `conn.backup()` 留一致快照。

## 测试

```bash
python -m pytest -q
```

当前 123 个用例覆盖：背压四策略与计数、通配符匹配、FULL 插队合并与超时（结果未知语义）、FULL 优先于任务片、批次原子性（失败整批回滚）、有界队列拒绝与计数、任务片让位与独立预算、KV CAS/INCR/TTL/通知/重启重建（含过期键 INCR、非数值 INCR 报错、sweep 清镜像、镜像快照隔离）、日志位点消费/重放/DLQ/单消费者守卫原子性（多线程抢占恰一成功）与 replay 守卫、`SeriesEnsureOp` 点位注册、任务清理与降采样链路（1m→5m→1h）及桶数/行数预算续跑、事件位点清理与 outbox 清理（安全删除线/分片续跑/只清已终结）、outbox 领取/退避/失败终态/幂等（只作用 state=0）/topic 过滤/定时投递/人工重投/失败原因落库与 v1→v2 迁移（含备份快照验证）、按天分表范围查询契约与分片查询（含 series_ids 参数预算分片）、旧 SQLite 单连接降级模式、读线程池约束（read_sync 连接数收敛为池大小）、并发写入、重开库数据留存、周期 checkpoint 触发、后端错误包装、写线程在指标故障下的存活与 SQLite 版本自检。

性能基准（设计 §2/§9 指标口径实测与达标对照，含空载/负载两档 fsync 基线；开发机结果供回归对照，eMMC 真机需复测标定）：

```bash
python benchmarks/bench_sluice.py
```

读写极限压测（容量探索口径：并发写灌入、commit 往返、并发读、混合读写；单机结果受
环境负载影响，重要结论建议复跑取稳态）：

```bash
python benchmarks/bench_stress.py
```

## 已知边界

- outbox 只提供存储原语（领取 / 完成 / 退避 / 失败终态 + 到期清理），发送实现与调度
  由应用承担；投递为**至少一次**语义，靠稳定 `outbox_id` 幂等去重。
- 尚未搭建设计 §9 要求的**真实掉电测试装置**（硬件断电/进程 kill -9 注入）；当前仅从 SQLite WAL 语义与整批回滚层面验证「同批全成或全不成」。
- FULL 提交的端到端延迟继承 NORMAL 攒批积累的 WAL 刷盘量：峰值负载下尾部可达数十 ms，`full_timeout` 默认按设备实测自适应（4×FULL 端到端 p99，50ms 起步 / 5s 上限；显式传 `full_timeout_ms` 钉死），负载异常时仍可能触发 `SluiceTimeout`（结果未知语义，按幂等重试）；实测与标定工具见 `benchmarks/bench_sluice.py`。
- 降采样按桶求均值，不含 min/max/采样数等扩展列（设计表 `sample_*` 只有 `(series_id, ts, value)`）。
- `Source` 仅提供协议定义，轮询/订阅实现由应用侧插件承担。
- 多进程访问同一数据库不在支持范围（单写者线程为进程内假设）。
