# sluice 设计文档

| 项 | 内容 |
|---|---|
| 名称 | sluice |
| 定位 | 嵌入式网关的「总线 + 存储」基础库（纯标准库依赖） |
| 规模假设 | 2000 点、混合轮询/订阅、常态 ~260 行/秒、峰值 2,000 行/秒 |
| 运行环境 | 单进程、ARM/Ubuntu、eMMC、Python 3.12+（推荐 3.13+）、可能上 Android |
| 对应实现 | 0.4.0（`sluice/__init__.py`、`pyproject.toml`）；本文为唯一权威设计文档 |
| 版本 | v0.4（由 v0.1 评审稿、v0.2 修订稿与 v0.3 稿合并，并同步至 0.4.0 实现） |

> 本文是 sluice 的单一设计文档。早期 v0.1 评审稿（`design.md`）与 v0.2 修订稿
> （`design-v0.2.md`）已合并至此，原两份文件不再并存。v0.1→v0.2 的关键取舍见
> §0 修订历史；v0.2→0.3.0 与 0.3.0→0.4.0 的实现增补在正文各节标注。

---

## 0. 修订历史

### v0.1 → v0.2（评审修订）

| # | v0.1 的问题 | v0.2 的修订 | 位置 |
|---|---|---|---|
| R1 | 攒批 100ms 与 commit p99 < 20ms 相互冲突 | 把「commit 延迟」拆为写事务执行、NORMAL 端到端、FULL 端到端三个指标；FULL 插队：不等待窗口，立即把队列中已有 ops 一并提交 | §2、§4.2 |
| R2 |「快而不丢」把原子性和持久性混在一起 | 拆开：原子性两档都有；持久性仅 FULL；量化 NORMAL 的丢失窗口 | §2、§4.2 |
| R3 |「重放不重」对非写库副作用不成立 | 写库类恰好一次，副作用类至少一次 + 幂等键；offset 与 handler 返回的 ops 同事务 | §4.3 |
| R4 | BLOCK 与「发布侧永远非阻塞 + 有界队列」不相容 | BLOCK 定义为「发布侧可感知拒绝」，publish 返回每订阅者受理/拒绝结果 | §4.1 |
| R5 | 按时间删数据会全表扫描；「1 分钟永久」不可持续 | 原始数据按天分表 + DROP TABLE；降采样改阶梯保留（1m/5m/1h） | §5 |
| R6 | 事件循环线程持有只读连接，查库拖累扇出 p99 | 事件循环线程不持有 SQLite 连接；查库走读线程池，经 `call_soon_threadsafe` 回投 | §6 |
| R7 | SQLite 版本隐患与 checkpoint 归属未定 | 启动版本自检；仅存储线程发起 checkpoint；读连接关闭自动 checkpoint | §4.2、§6、§7 |
| R8 | checkpoint 饥饿未覆盖 | 读连接强制短事务 + 按内容量计数触发 checkpoint | §6、§7 |
| R9 | v0.1 §11 Q1–Q6 全部未决 | 逐条给出决议 | §11 |

### v0.2 → 0.3.0（实现增补）

- **北向 outbox 原语化**：`OutboxAddOp` 与业务同事务入库；配套 `OutboxDoneOp` /
  `OutboxRetryOp` / `OutboxFailOp` / `OutboxRequeueOp` 状态流转；`read_outbox_pending`
  领取（支持 `topic` 过滤、定时投递 `next_at`）；投递至少一次，靠稳定 `outbox_id` 幂等去重。
- **单调计数器取代裸 rowid**：`__event_seq` / `__outbox_id` 在 `task_state` 中显式分配
  单调 seq/id，避免事件/outbox 清理后 rowid 复用导致漏读或错标。
- **生命周期治理任务**：新增 `event_prune`（按消费位点清理，无消费者 stream 不删）、
  `outbox_prune`（只清已发送/失败终态）。
- **schema v1→v2 自动迁移**：outbox 补 `last_error` 列，迁移前用 `conn.backup()` 生成
  一致快照并检查磁盘空间；`PRAGMA user_version` 记录 schema 版本。
- **自适应标定与 Full 让位**：`full_timeout` 按实测 FULL e2e p99 自适应；checkpoint 在
  有 FULL 等待时让位；`wal_fsync_bytes` 水位 fsync 收紧 NORMAL 丢失窗口。
- **旧 SQLite 单连接降级模式**：版本低于安全线且显式 `allow_old_sqlite=True` 时，
  仅存储线程持有连接，读也经存储线程排队。
- **读线程池收口**：`read_sync` 改经读线程池执行（连接数收敛为池大小），每连接一把锁
  串行化使用与关闭，规避 `check_same_thread=False` 下的 use-after-free。

### 0.3.0 → 0.4.0（全库审查收口 + 类型层约束）

- **清理任务行数预算**：`kv_sweep` / `dlq_prune` / `outbox_prune` 单事务删除量有界
  （`max_rows` 参数），返回值等于预算说明可能有残留、再次调用即可——防大批键同时
  过期或宕机恢复后集中超限形成超大事务/WAL（§4.6）。
- **入队指标移出条件锁**：`Store._enqueue` / `_enqueue_task` 的 metrics 锁内取深度
  快照、锁外上报——慢 Metrics 后端不再可能拖住存储线程与入队热路径（§6）。
- **迁移备份治理**：磁盘剩余空间无法确认时计量 `store.disk_free_unknown` 放行；
  迁移成功后仅保留最近 3 份自产 `.pre-migrate-*.bak`（§10）。
- **类型层约束（PEP 561 + mypy strict 全绿）**：`py.typed` 标记；领域标识符
  `SeriesId` / `OutboxId` / `Seq` / `TimestampMs`（NewType，运行时零开销，参数错位
  在类型检查期报错）；`Tasks.run` 参数类型化为 `TaskName` Literal；`run_in_store` /
  `run_in_store_sync` / `ReadPool.submit` 泛型化（§4、§9）。
- **契约文档化与可观测性补充**：`store.close_worker_timeout` / `store.disk_free_unknown`
  指标；`Kv.on_change` 返回退订函数；`commit` 单批规模、`Retention` None 语义、降级
  模式读背压等契约入文档；架构骨架图（`docs/assets/architecture.svg`）入档 §3。

---

## 1. 背景与问题

网关需要一条从**采集 → 总线 → 落库 → 订阅/北向**的数据通路。若无专门设计，这条通路的风险集中在四点：慢订阅者拖垮全局延迟、落库 fsync 打穿 p99、重启后数据重复或丢失、后端（SQLite）细节泄漏到调用方。

v0.2 补充一条被 v0.1 漏掉的风险：**保留策略的执行方式本身就是写入放大源**（行级大 DELETE 的 WAL、eMMC 擦除），需要和写入路径一起设计（见 §5）。

---

## 2. 设计目标

| 目标 | 含义 | 验收指标 |
|---|---|---|
| **快** | 内存扇出不受慢订阅者影响；UI 类允许丢但有计数 | 扇出 p99 < 5ms（**不含 handler 执行时间**）；`bus.rejected` / `bus.dropped{policy}` 可查 |
| **原子** | 一次提交全成或全不成 | 崩溃/断电无半条记录（NORMAL、FULL 两档都成立）；同批 ops 同生共死 |
| **持久** | FULL 提交成功即落盘；NORMAL 的丢失窗口有界且被计量 | FULL 返回后掉电不丢；NORMAL 丢失窗口由 `wal_fsync_bytes`（默认 64KB）水位 fsync 与周期 checkpoint（30 秒 / 2MB 内容量）共同收紧：按 48B/op 估算约 1.3k 条，260 行/秒下约 5 秒量级，且 `store.bytes_unflushed` 可查 |
| **不慢** | 攒批把 fsync 次数降一个量级 | **写事务执行** p99 < 20ms（从开始写本批到 COMMIT 返回，不含等待批次窗口）；端到端提交延迟 = 批次等待（≤100ms）+ 写事务，端到端 p99 ≤ 120ms；**FULL 插队**不受 100ms 窗口约束：端到端 p99 ≤ 3× 单次 fsync p99 + 5ms（真机标定，见 §11 Q7）。三个指标分列，不能混算 |
| **重放不重** | 写库类消费恰好一次；副作用类至少一次可幂等去重 | 重启后位点正确、写库类不重不漏；每条消息带稳定 `seq` 供业务幂等 |
| **后端可换** | 调用方不感知存储实现 | 换后端只改实现层（门面层不书写 SQL） |

### 非目标

多进程/跨机总线、分片存储、自研存储引擎、热路径序列化、通用消息中间件功能、跨 await 的事务句柄。

---

## 3. 架构

```
应用层    UI · 规则引擎 · 北向 outbox · 报表
             │ 仅使用四个门面
┌────────────┴─────────────────────────────┐
│ 门面层                                     │
│  Bus        内存扇出 · 通配符 · 四种背压     │
│  Store      commit(ops, durability)       │
│  DurableLog 位点消费 · 重放 · DLQ           │
│  Kv         命名空间 · TTL · 变更通知        │
└────────────┬─────────────────────────────┘
             │ 契约：一次提交 = 一个工作单元
┌────────────┴─────────────────────────────┐
│ 存储层  sqlite3 · WAL · 单写者线程 · 攒批   │
│         Tasks（库内任务组件）              │
└──────────────────────────────────────────┘
采集层（解耦）Source Protocol → 只向 Bus 投递（应用侧实现）
```

线程模型与数据通路的可视化骨架（绿虚线 = 写主路径，灰实线 = 读 / 依赖）：

![sluice 架构骨架](assets/architecture.svg)

要点：事件循环与采集线程共用同一组门面，但写路径全部收敛到 `Store`（唯一写入口）经有界队列进入单写者存储线程；读路径经读线程池的短事务只读连接；两条通路在 SQLite 层汇合，全程无第二把写连接。

**四条铁律**：

1. 事件循环内不碰 SQLite（**事件循环线程不持有任何 SQLite 连接**）；
2. 跨线程只走 `call_soon_threadsafe`（`Store._deliver`、`Kv._dispatch`、`Subscription._wake` 三处）；
3. 热路径只传不可变对象（Op、Event、KvChange、PublishResult 均为 frozen dataclass）；
4. **WAL checkpoint 只能由存储线程发起**（读连接关闭自动 checkpoint）。

---

## 4. 模块职责与 API

| 模块 | 职责 | 不负责 |
|---|---|---|
| **Bus** | 发布/订阅、通配符路由（`#` / `+`）、每订阅者独立有界队列、背压策略 | 持久化、重放、保证送达 |
| **Store** | **唯一写入口**；`commit(ops, durability)` 定义事务边界；攒批（100ms 或 500 条） | 业务语义、消费位点逻辑 |
| **DurableLog** | 位点消费、重放、DLQ | UI 推送、采集、自己起定时器 |
| **Kv** | 命名空间 KV、TTL、内存镜像读、写时变更通知 | 复杂查询 |
| **Tasks（存储层组件）** | 库内任务实现（见 §4.6），SQL 允许留在本层；非门面，换后端时随存储层替换 | 任务调度时机（应用侧定时触发） |
| **Source（Protocol）** | 定义采集源接口与健康状态 | 协议实现（放在应用侧插件） |

### 4.1 Bus

```python
@dataclass(frozen=True)
class PublishResult:
    accepted: int                          # 受理该条的订阅者数（每个匹配订阅者最多计 1，BLOCK 被拒不计）
    rejected: tuple[tuple[str, int], ...]  # (subscriber_id, 被拒条数)，仅 BLOCK 订阅者可能非空
```

- `publish(topic, item) -> PublishResult`：关闭后抛 `BusClosed`，否则永不阻塞。
- 通配符：`+` 匹配单层，`#` 匹配零个或多个层级且**只能独占末级**（非法模式在 `subscribe` 时抛 `ValueError`）。
- 四种策略（均按订阅者独立生效）：

| 策略 | 队列满时 | 发布侧返回 | 计数 |
|---|---|---|---|
| `BLOCK` | 该订阅者拒绝本条，且**不驱逐**其队列中已有条目 | 该订阅者在 `rejected` 中 | `bus.rejected` |
| `DROP_OLDEST` | 丢弃该订阅者最旧一条，入队新条 | accepted | `bus.dropped{policy=drop_oldest}` |
| `DROP_NEWEST` | 丢弃本条 | accepted（库内部策略） | `bus.dropped{policy=drop_newest}` |
| `LATEST_ONLY` | 覆盖为该订阅者仅保留最新一条 | accepted | `bus.dropped{policy=latest_only}` |

> v0.1 的「BLOCK 体现在消费侧」作废：有界队列 + 发布侧永不阻塞的约束下，BLOCK 只能是「发布侧可感知拒绝」。

### 4.2 Store

```python
class Store:
    async def commit(self, ops: Sequence[Op], durability: Durability = NORMAL) -> CommitResult: ...
    def offer(self, ops: Sequence[Op], durability: Durability = NORMAL) -> bool: ...  # 非阻塞，队列满返回 False
```

**Durability 两档：**

| 档位 | 适用 | 实现 | 提交成功意味着 | 掉电可能丢 |
|---|---|---|---|---|
| `NORMAL` | 遥测（sample、降采样） | 攒批后 `synchronous=NORMAL` 提交 | 已写入 WAL，同进程其他连接可读 | 上一次 fsync/checkpoint 之后的**整批**（原子性不丢，不会留半条） |
| `FULL` | 命令、配置、状态、`consumer_offset`、`outbox` | 立即提交且 `synchronous=FULL` | 已 fsync 落盘 | 不丢 |

**FULL 插队规则（解决 R1）：**

- `commit(..., FULL)` 到达时，若批次窗口未到，**立刻唤醒存储线程**，把队列中已有的 ops 与本批合并成一个事务，以 `synchronous=FULL` 提交。
- 该批中原本 `NORMAL` 的 ops 随之获得 FULL 持久性（只增强、不削弱，不违反对其调用方的承诺）。因此**同一批内不存在「FULL 与 NORMAL 混用而互相污染」**：升档的是整批。
- `commit` 返回的等待时间 = 当前在途事务剩余时间 + 一次 fsync；超过 `full_timeout` 抛 `SluiceTimeout`，**不静默降级**（结果未知，须按幂等重试）。`full_timeout` 默认**自适应**（Q7）：存储线程实测每次 FULL 端到端时长，阈值 = clamp(4×p99, 50ms 起步, 5s 上限)，随设备与负载自动贴合；显式传 `full_timeout_ms` 则钉死（禁用自适应）。`wal_fsync_bytes`（默认 64KB）保持静态参数——eMMC 的 fsync 固定开销（cache flush）主导延迟，水位收缩收益有限，真机实测若刷盘量敏感再调。
- `offer()` 用于采集线程/热路径：不等待结果，队列满返回 `False`，调用方决定重试或丢弃；批次提交失败同样不回传调用方（无等待者），整批回滚并计数 `store.commit_fail`。
- 整批提交失败：该批所有等待者收到同一错误（sqlite 后端错误包装为 `StoreWriteError`，`__cause__` 保留根因；应用 op 异常原样透传），不自动重试；库计数 `store.commit_fail`。

**攒批**：`100ms` 或 `500 条` 先到者触发。常态 260 行/秒 ≈ 每次 26 行、10 次/秒；峰值 2000 行/秒 = 每 250ms 满 500 条，仍为 4 次/秒量级。攒批时允许按 `(series_id, ts)` 排序后再写入，提升按天表的页局部性——纯样本批进一步按天表分组 `executemany` 批量写入（一条 C 级语句写整组，压缩 Python 逐行开销）。NORMAL 攒批以 `wal_fsync_bytes`（默认 64KB）为水位、在批间间隙周期性 fsync 收口：FULL 插队继承的 WAL 刷盘量有界（尾延迟可控），NORMAL 丢失窗口收紧为 min(checkpoint, 水位)——只增强不削弱；fsync 不占用任何调用方事务。

**指标口径**：v0.1 的「commit p99 < 20ms」在 100ms 攒批窗口下对两档都不成立。v0.2 把指标拆成三个，各自可测：

| 指标 | 口径 | 目标 |
|---|---|---|
| `store.commit_exec_us{durability}` | 存储线程开始写本批 → COMMIT 返回；按整批实际档位 NORMAL/FULL 分列 | p99 < 20ms（**仅 NORMAL 批**；FULL 批含 fsync 尾，不适用此目标） |
| `store.commit_e2e_us{durability}` | 调用 `commit()` → 收到结果（含批次等待）；按请求档位分列 | p99 ≤ 120ms（NORMAL） |
| `store.commit_full_us` | FULL 插入 → 收到结果（含在途事务 + fsync） | p99 ≤ 3×fsync p99 + 5ms，真机标定 |

### 4.3 DurableLog

```python
async def consume(self, stream, consumer, handler) -> int: ...  # 返回本次成功处理条数
# handler(ev) -> Sequence[Op] | None | Awaitable[...]
```

- handler 返回的 ops 与 `consumer_offset.next_seq = ev.seq + 1` **合并为同一次 Store.commit**（默认 FULL 档）→ 写库类 handler 恰好一次。可显式传 `durability=NORMAL` 削弱位点持久性（崩溃后可能重放，由消息 `seq` 幂等去重）。
- 副作用句柄（发 MQTT/HTTP/写文件）：库**不承诺**恰好一次。承诺是「至少一次，消息携带稳定 `seq` 供业务幂等去重」。
- handler 抛错（或其 ops 提交失败）：`attempts += 1` 并经 `BumpAttemptsOp` 持久化；`attempts >= max_attempts` 时，**写 DLQ 与推进位点在同一次 commit 内**，随后 `log.dead_letter` 计数、`log.dlq_size` 观测。
- v1 每 stream 单消费者（原子守卫 `_active`；同一 `(consumer, stream)` 并发 `consume` 抛 `ConsumeConflictError`）；`consumer_offset` 主键 `(consumer, stream)` 支持多个 consumer 各自独立位点，并发分片留 v2。
- `consume_batch`：handler 批量处理一批事件，ops 与位点推进合并为**单次提交**（fsync 摊批，吞吐大幅提升）；handler 抛错或批量提交失败时整批降级为逐事件处理，重试 / DLQ 语义与逐事件 `consume` 完全一致。
- `replay` 重置位点后重放，全程持单消费者守卫，防止位点重置与重放交错。

### 4.4 Kv

- 读：`kv.get(ns, key)`；最新值走内存镜像（提交成功后由存储线程同步更新，事件循环读内存不读库），容器值返回副本做快照隔离；变更经 `call_soon_threadsafe` 回调 `on_change`。启动必调 `await kv.reload()` 从库重建镜像（重载期间的提交通知暂存回放，防丢更新）。
- 写：全部走 Store 的**声明式 op**，在存储线程事务内执行：`KvSetOp`、`KvIncrOp`、`KvCasOp`、`KvDeleteOp`、`KvSweepOp`（门面 TTL 参数 `ttl_ms` 换算为绝对毫秒 `expire_at`）。CAS 比较按落库 JSON 形态类型保真、键序无关、tuple 等价于 list。不提供读-改-写式事务句柄（Q4 决议）。
- TTL：读时惰性判过期；存储线程通过 `tasks()` 的 `kv_sweep` 按 `expire_at` 索引定期清扫并通知镜像。

### 4.5 北向投递（outbox）

- `OutboxAddOp(topic, payload, next_at=None)` 与业务写入同事务入库（业务成功 ⇔ 消息必达本地队列），`outbox_id` 由 `task_state.__outbox_id` 单调分配（防删行后 rowid 复用错标）。
- `read_outbox_pending` 领取 `state=0` 且到点的条目（`topic` 等值过滤防单通道饿死），payload 已解码。
- 状态流转：`OutboxDoneOp`（已发送）、`OutboxRetryOp`（退避重试、`attempts+1`）、`OutboxFailOp`（失败终态 + `last_error`）、`OutboxRequeueOp`（人工重投，重置为新投递周期并刷新 `created_at`）；均只作用于对应状态条目并返回命中数，重复标记幂等可见。
- **投递语义为至少一次**：崩溃在「已读未发」窗口会重发，靠稳定 `outbox_id` 由下游幂等去重。发送实现、重试上限与调度由应用承担（库只提供原语，不起定时器）。

### 4.6 库内任务：`tasks()`

库**不起定时器**。对外暴露具名任务，由应用调度触发：

| 任务 | 作用 | 预算 / 续跑 |
|---|---|---|
| `drop_expired` | 原始数据整表 DROP；降采样表按 `(series_id, ts)` 主键前缀删除 | 原始按天 DROP；降采样按 `max_series_per_call` + 水位续跑 |
| `rollup_1m` / `rollup_5m` / `rollup_1h` | 从细粒度向粗粒度按桶均值聚合 | `max_buckets` / `max_rows` 双预算，以整桶为原子单位、时间水位续跑 |
| `kv_sweep` | 清扫过期 KV 并通知镜像 | 行预算 `KvSweepOp(max_rows)`，超预算再次调用 |
| `dlq_prune` | 清理超过保留期的 DLQ 记录 | 行预算 `DELETE`（`older_than_days` + `max_rows`），超预算再次调用 |
| `event_prune` | 按各 stream 全部消费者最小位点清理事件；无消费者 stream 不删 | `max_streams_per_call` / `max_rows_per_call` + stream 水位续跑 |
| `outbox_prune` | 清理已发送/失败终态且超保留期的条目；待发送永不清理 | 行预算 `DELETE`（`older_than_days` + `max_rows`），超预算再次调用 |

增量任务一次一个小事务，做完让出，未完成部分记水位在 `task_state`，下次接着跑（本节设计意图；`kv_sweep`/`dlq_prune`/`outbox_prune` 为低频清理，采用单条行预算事务，无分片水位——返回值等于预算说明可能有残留，再次调用即可）。

---

## 5. 数据模型

### 5.1 表清单（schema v2）

| 表 | 主键 | 用途 | 备注 |
|---|---|---|---|
| `sample_YYYYMMDD` | `(series_id, ts)` | 时序窄表，**按天分表** | `WITHOUT ROWID`；`ts` 为 Unix 毫秒 `INTEGER` |
| `sample_1m` / `sample_5m` / `sample_1h` | `(series_id, ts)` | 降采样阶梯 | `WITHOUT ROWID` |
| `series` | `id`（整型） | 点位元数据 | `key TEXT NOT NULL UNIQUE`；`sample.*.series_id` 只存整型 id |
| `event` | `seq` | 通用事件流（审计/命令/报文） | `seq` 由 `task_state.__event_seq` 计数器显式单调分配（不依赖裸 rowid，防清理后复用导致消费者漏读） |
| `kv` | `(ns, key)` | 配置与最新值 | `WITHOUT ROWID`；含 `expire_at` 列并建部分索引 |
| `consumer_offset` | `(consumer, stream)` | 消费位点 | `WITHOUT ROWID`；含 `next_seq`、`attempts`、`updated_at` |
| `dlq` | `id` | 死信 | `consumer, stream, seq, error, attempts, created_at` |
| `outbox` | `id` | 北向待发队列 | `id` 由 `task_state.__outbox_id` 单调分配；`state / attempts / next_at / created_at / last_error` |
| `task_state` | `task` | 任务水位与内部计数器 | `WITHOUT ROWID`；`watermark` 为动态类型列（各任务整数水位，或 `prune_event` 的 stream 名 TEXT）；私有键 `__event_seq`、`__outbox_id`、`__fsync__` |

Schema 版本由 `PRAGMA user_version` 记录（当前 `2`），迁移前用 `conn.backup()` 生成一致快照并检查磁盘空间；v1→v2 为 outbox 补 `last_error` 列。

### 5.2 原始数据的保留：按天分表 + DROP TABLE

**为什么不用行级 DELETE**：`sample(series_id, ts)` 主键下 `DELETE ... WHERE ts < ?` 的执行计划是**全表 SCAN**。即便加了 `day` 前缀列可以走 `SEARCH`，一次删除仍可能是百万行级的大事务，WAL 膨胀、eMMC 擦除、写线程被长事务占住，三个问题一起来。

**方案**：

- 每一天一张表 `sample_YYYYMMDD`，零点前**预建未来 2 天**的表（避免运行中临时建表）。
- 过期整表 `DROP TABLE sample_YYYYMMDD`——几乎瞬时，不产生大事务 WAL。
- 被 DROP 的页进 freelist 后被新一天的表复用，文件总量稳定在「保留天数 × 日增量」附近；`journal_size_limit` 只负责 WAL 截断上限。
- 跨天查询由 `Store.read_samples` 按天路由：日期列表 → 逐表 `UNION ALL`，并按 SQLite 变量上限分片。**查点位数据必须带 `[start_ms, end_ms)` 日期范围**——这是按天分表的代价，写进 API 契约。

### 5.3 保留策略与容量（阶梯）

默认由 `Retention(raw_days=7, keep_1m_days=30, keep_5m_days=180, keep_1h_days=None)` 声明（1h 默认永久，可配）：

| 层 | 粒度 | 默认保留 | 最坏行/天（2000 点全报） | 稳态行数 | 估算容量（30–40B/行） |
|---|---|---|---|---|---|
| 原始 | 常态 ~260 行/秒 | 7 天 | ~2,246 万 | ~1.57 亿 | 4.7–6.3 GB |
| 1m | 每点每分钟 | 30 天 | 288 万 | 8,640 万 | 2.6–3.5 GB |
| 5m | 每点每 5 分钟 | 180 天 | 57.6 万 | 1.04 亿 | 3.1–4.2 GB |
| 1h | 每点每小时 | 永久（可配） | 4.8 万 | 1,750 万/年 | 0.5–0.7 GB/年 |

- v0.1 的「1 分钟永久」不可持续：288 万行/天 × 365 = 10.5 亿行/年，按 30–40B/行是 32–42 GB/年。改阶梯后稳态最坏约 11–15 GB。
- **以上是最坏上界**：降采样只在「死区命中」时才落行，实际行数取决于变化率；容量规划按最坏算。
- 削减写入主要靠应用侧死区 + 最小上报间隔（见 §11 Q3）。
- 「峰值 2000 行/秒」按测试口径「5× 峰值持续 10 分钟」理解，不按持续峰值算容量。

---

## 6. 并发模型

| 线程 | 职责 | SQLite 连接 |
|---|---|---|
| **事件循环线程** | Bus 扇出、UI/规则引擎、Source 网络 IO；`commit()` 只入队并 await | **无** |
| **存储线程（唯一写者）** | write 连接；BEGIN/COMMIT、PRAGMA；**唯一 checkpoint 发起者**；执行 `tasks()` 与 `run_in_store` 任务片 | 1 个读写连接 |
| **读线程池（默认 2，可配）** | 报表、历史曲线、纯 SQL 查询等必须查库的读 | 每线程各自只读连接：`query_only=1`、`wal_autocheckpoint=0`；**强制短事务**（autocommit，禁止跨语句持有），每连接一把锁串行化使用与关闭 |
| **采集线程（可选）** | 阻塞 IO；只允许 `offer()` / `read_sync()` 等非阻塞或同步入口 | 无 |

**规则引擎查库怎么办**：循环上的读只允许内存态（Kv 最新值走内存镜像）；必须查库的提到读线程池，结果用 `call_soon_threadsafe` 回投循环。`read_sync()` 在事件循环线程调用直接抛 `RuntimeError`。

**checkpoint 归属**：

- 读连接一律 `PRAGMA wal_autocheckpoint=0`；
- 存储线程负责 checkpoint：以自上次成功完整回填以来的**估计写入内容量**（2MB）或时间间隔（30 秒）触发 `PRAGMA wal_checkpoint(PASSIVE)`（以内容量计数而非 WAL 文件大小，后者是高水位不回落，按文件大小触发会退化成每批一次 checkpoint）；**只有 `checkpointed >= log`（完整回填）才清零字节计数器**，部分回填计 `wal.checkpoint_blocked`；**有 FULL 等待时让位**（checkpoint 摊销不得计入等待中 FULL 的端到端；让位上限 max(3×间隔,1s)/4×内容防持续 FULL 流饿死，让位次数经 `wal.checkpoint_deferred` 观测）；
- 这样「两个连接同时写或同时 checkpoint」在结构上不可能出现，也是应对 §7 SQLite 版本缺陷的兜底。

**任务让位**：`run_in_store` 的任务片走独立有界队列（默认 32，不占遥测队列预算），遥测优先，每 4 个遥测批让出一个任务片，避免大任务事务挤压 NORMAL 攒批窗口。

---

## 7. 失效模式与对策

| 失效 | 对策 |
|---|---|
| handler 阻塞 | 代码评审 + 阻塞注入测试；扇出指标不含 handler 时间 |
| fsync 卡顿 | 有界 tx 队列 + `offer()` 返回 `False` 降级 + 告警；FULL 走 `full_timeout` 抛 `SluiceTimeout`（不静默降级） |
| 毒消息卡死 | 重试上限 → DLQ 写入与位点推进**同事务**；`dlq_prune` 定期清理 |
| 位点与业务不一致 | 写库类同事务；副作用类至少一次 + 幂等键 |
| **SQLite 版本缺陷** | 启动自检 `sqlite_version`：WAL-reset bug 存在于 3.7.0–3.51.2，修复 3.51.3（官方 bug 页称回移 3.44.6 / 3.50.7；版本年表中实际的跨分支补丁为 2026-11-13 的 3.44.7 / 3.50.8，阈值口径可覆盖）。撤回版 3.52.0（2026-03-06 发布，早于修复，3.53.0 变更首条即本修复）虽版本号更大，同样判为不安全。不安全：拒启（`SqliteVersionError`）或显式 `allow_old_sqlite=True` 退「仅存储线程持有连接」单连接模式；因只有存储线程 checkpoint，结构上已规避触发条件 |
| WAL 增长 / **checkpoint 饥饿** | 读连接 `wal_autocheckpoint=0`、强制短事务、禁止跨 await 持读事务；观测 `wal.size_bytes`、`wal.checkpoint_blocked`；`journal_size_limit` 只负责截断上限，不是增长控制手段 |
| 磁盘满 | 写前检查剩余空间（`min_free_bytes`，默认 0 即关闭；迁移前强制检查）；`store.disk_free_bytes`、`store.bytes_written` 指标 |
| eMMC 磨损 | 写入量指标（`store.bytes_written`） |

**原则：库只报告、不决策——不静默吞数据。**

> **未落地的安全对策（规划）**：v0.1/v0.2 曾列出「每点 `last_seen` 指标 + 超时告警」、应用侧死区、库内每点速率熔断、`life_time` 磨损预警等，0.3.0 尚未实现；当前背压由有界事务队列 + `offer()` 返回 `False` / `commit()` 抛 `StoreBusy` 承担。

---

## 8. 可观测性

只依赖一个 `Metrics` Protocol（count / observe），默认 `NullMetrics` 零开销；所有指标调用走 `safe_count` / `safe_observe` 封装，坏 Metrics 实现不影响业务路径。关键指标：

| 指标 | 说明 |
|---|---|
| `bus.publish_us` | 发布耗时直方图（不含 handler） |
| `bus.rejected` / `bus.dropped{policy}` | 背压拒绝与丢弃 |
| `store.commit_exec_us{durability}` | 写事务执行时间（不含批次等待）；两档分开统计（20ms 目标仅约束 NORMAL 批） |
| `store.commit_e2e_us{durability}` / `store.commit_full_us` | 调用方端到端 / FULL 端到端 |
| `store.wal_fsync_us` | 攒批 WAL 水位 fsync 耗时（批间间隙执行，不占调用方事务） |
| `store.full_timeout_effective_us` | 当前生效的 FULL 超时阈值（自适应演变，Q7） |
| `store.commit_fail` / `store.offer_rejected` / `store.task_rejected` | 提交失败、入队被拒、任务片队列满 |
| `store.bytes_written` / `store.disk_free_bytes` | 写入量（eMMC 磨损）、磁盘剩余空间 |
| `wal.size_bytes` / `wal.checkpoint_blocked` / `wal.checkpoint_deferred` | WAL 大小、checkpoint 被读者挡住、FULL 让位次数 |
| `kv.notify_error` | KV 变更通知回调失败 |
| `log.lag` / `log.dead_letter` / `log.dlq_size` | 消费延迟、死信计数、死信存量 |

（规划未实现：`source.last_seen`、`kv.items`、`life_time`。）

---

## 9. 测试策略

| 类型 | 内容 |
|---|---|
| 单元 | 背压四策略与计数、通配符匹配、KV 编解码与类型保真比较、虚拟时钟边界 |
| 契约 | 批次原子性（失败整批回滚）、FULL 插队合并与超时（结果未知语义）、FULL 优先于任务片、单消费者守卫原子性、outbox 幂等与 v1→v2 迁移（含备份快照）、单调 seq/id 跨清理、读线程池约束与连接收口 |
| 性能 | 5× 峰值持续 10 分钟；按 §2 三个延迟指标分别断言；扇出口径不含 handler（`benchmarks/bench_sluice.py`、`bench_stress.py`） |
| 恢复 | 分两类：**进程崩溃**（`kill -9`，验证位点正确、已确认 FULL 不丢）；**设备掉电**（验证 NORMAL 只丢「上次 fsync/checkpoint 之后的整批」且窗口有界）。**真实掉电测试装置与 kill -9 注入尚未搭建**（见 README「已知边界」）；当前仅从 SQLite WAL 语义与整批回滚层面验证 |
| Chaos | 2000 点同时重订阅 |
| 容量 | 连跑 7 天，写入 < 3GB/天；任务让出不抬高 p99 |
| 计划断言 | `EXPLAIN QUERY PLAN` 断言：过期清理走 DROP TABLE；不带日期范围的跨天查被 API 拒绝 |

---

## 10. 交付边界

- **库**：类型、四门面、背压/批量策略、SQLite 实现、`tasks()`、Metrics Protocol、Source Protocol、契约测试。
- **应用**：Source 协议实现、点表与业务语义、死区与最小上报间隔、UI/北向（含 outbox 发送驱动与重试上限）、指标后端、任务调度（定时触发 `tasks()`）、系统运维。
- **依赖**：零第三方依赖（仅标准库 `sqlite3` / `asyncio` / `threading` 等）。
- **运行前置**：SQLite ≥ 3.51.3（或含修复的回移版本 3.44.6 / 3.50.7；已撤回的 3.52.0 不满足，见 §7）；不满足则拒启或显式降级单连接模式。
- **版本**：契约变化 major / 加字段 minor / 修复 patch；Schema 用 `PRAGMA user_version` 迁移；**迁移前备份必须用 `conn.backup()` 生成一致快照**（WAL 模式下直接拷 `.db` 会丢 `-wal` 里已提交的内容），且先检查剩余空间。

---

## 11. 问题决议

| # | 问题 | 决议 |
|---|---|---|
| Q1 | BLOCK 下发布侧是否可感知背压 | **是**：返回 `PublishResult`（含每订阅者 rejected），不阻塞；`DROP_*` 是库内部策略、返回成功但计数 |
| Q2 | 位点消费是否支持并发 | **v1 单消费者/流**；`(consumer, stream)` 支持多 consumer 各自独立位点；分片并发 v2 |
| Q3 | 死区与速率熔断放哪 | 死区、最小上报间隔 → 应用侧（业务语义）；库内每点速率熔断为规划项，**0.3.0 未实现**，当前背压由有界队列承担 |
| Q4 | 是否提供跨 await 的事务句柄 | **不提供**。原子读改写用声明式 op；多步原子写由应用表达为 ops 列表一次 `commit` |
| Q5 | 降采样任务放库内还是应用 | **库提供增量分片任务，应用调度触发**；库内不起定时器；每片小事务、可续跑 |
| Q6 | Android SQLite 差异 | **真机探测后才谈支持**；探测失败退单连接降级模式 |
| Q7 | `full_timeout` 默认值、FULL p99 目标 | **已自动化**：full_timeout 自适应 = clamp(4×实测 FULL e2e p99, 50ms 起步, 5s 上限)，显式传参钉死；`wal_fsync_bytes` 保持静态（默认 64KB）。开发机实测负载 FULL e2e p99 达标、0 超时；eMMC 真机需用 `benchmarks/bench_sluice.py` 复测标定 |
| Q8 | eMMC 容量预算与保留期默认值 | §5.3 默认值（1m 30 天 / 5m 180 天 / 1h 永久）是估算；拿到设备容量后定死 |
| Q9 | 峰值 2000 行/秒的持续时间假设 | 暂按「5× 峰值 10 分钟」；若可持续更久，原始层容量与 tx 队列深度需重算 |
| Q10 | 按天分表 vs day 前缀单表 | 已采用按天分表（§5.2） |

---

## 12. 落地状态

| 阶段 | 内容 | 状态 |
|---|---|---|
| 0 | Bus + Store + 攒批/FULL 插队 + 版本自检 + 读线程池 + 按天分表 | 已落地 |
| 1 | DurableLog + DLQ + Kv + `tasks()`（rollup/drop_expired/kv_sweep/dlq_prune/event_prune/outbox_prune）+ outbox 原语 + v1→v2 迁移 + 旧 SQLite 降级模式 | 已落地（0.3.0） |
| 1a | 全库审查收口（清理行数预算、迁移备份治理、锁外指标）+ 类型层约束（py.typed + 领域标识符 + Literal + 泛型化） | 已落地（0.4.0） |
| 2 | 自适应标定、极限压测基准、指标观测 | 已落地（软件侧） |
| 待办 | 真实掉电测试装置 / `kill -9` 注入、eMMC/ARM 真机标定与容量验证、Android 真机探测、速率熔断与 `source.last_seen` 等指标 | 未落地 |
