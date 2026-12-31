# Changelog

本文件记录 sluice 的显著变更。格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循[语义化版本](https://semver.org/lang/zh-CN/)。

## [Unreleased]

### 新增

- **Apache-2.0 许可证**：补 LICENSE 文件（Copyright 2026 Jzhenli）与包元数据
  （`License-Expression: Apache-2.0` + `License-File`，PEP 639 SPDX 表达式，
  build-system 升级 setuptools>=77）；PyPI 页面将在下个版本展示许可证徽章

## [0.4.4] - 2026-12-31

文档英文化发布（无库代码变更，schema 未变）。

### 变更

- README 与包描述英文化：PyPI 项目页（pypi.org/project/sluicegate）内容全部为英文
  且精简（快速上手 / 线程模型 / 已知边界）；中文细节文档保留在 docs/（使用手册 /
  design.md），README 收敛为英文门店页

### 兼容性

- 对 0.4.3 无任何运行时行为变化；Python ≥ 3.12 要求不变；schema 未变（v2）

## [0.4.3] - 2026-12-31

PyPI 首发布：发布名定为 `sluicegate`（import 名不变）。无库代码变更，schema 未变。

### 变更

- **PyPI 发布名定为 `sluicegate`**（PyPI 上的 `sluice` 已被 2015 年的既有项目占用）：
  `pip install sluicegate`，**import 名保持 `sluice` 不变**（`from sluice import …`
  照旧），GitHub 仓库名不变；wheel 文件名随之变为 `sluicegate-*.whl`

## [0.4.2] - 2026-12-31

Python 版本要求提升 + CI 基建优化（无库代码变更，schema 未变）。

### 变更

- **Python 版本要求提升**：`requires-python` 由 ≥ 3.11 提升至 **≥ 3.12（推荐 3.13+）**——
  CI 与开发环境标定基于 python-build-standalone 3.12；pyproject 的 mypy
  `python_version` 目标同步调整为 3.12
- CI 基建优化：release 复用 build 产物（workflow artifact 交接，不重复构建）、
  workflow token 收敛为最小权限（默认只读，仅 release 可写）、步骤名统一英文、
  新增 `workflow_dispatch` 手动触发

### 修复

- 测试：TTL 存活断言与虚拟时钟偏移抗 CI fsync 抖动（`test_kv_sweep_cleans_mirror`
  在 CI 上概率性失败——TTL 50ms 小于一次 FULL 提交端到端延迟；TTL 放大至 2s、
  偏移放大至 3s，同款竞态 `test_kv_ttl_expiry_lazy` 一并修复）。仅测试变更，
  库代码零改动

### 兼容性

- **3.11 用户安装 0.4.2 会被 `requires-python` 自动挡下**（保留在 0.4.1 即可，两者
  库代码行为一致）；3.12+ 用户无感
- schema 未变（v2），旧数据库打开即用

## [0.4.1] - 2026-12-30

文档与 CI 基建发布（无库代码变更，运行时行为与 0.4.0 完全一致）。

### 新增

- **GitHub Actions CI**（`.github/workflows/ci.yml`）：
  - test：ubuntu 单作业 py3.12，发行版为 python-build-standalone（PBS 构建时静态
    集成新版 SQLite——官方 hostedtoolcache 发行版捆绑 3.46.1，低于 3.51.3 硬门槛）；
    环境自检显式断言 SQLite 版本；测试依赖走可选依赖组 `.[test]`（pytest），
    运行时仍零依赖
  - typecheck：mypy strict（钉版 2.5.0，配置读自 pyproject）
  - build：sdist + wheel，断言 wheel 携带 `py.typed`，twine 元数据校验
  - release：`v*` tag 推送且三道验证全绿后，校验 tag 与 pyproject 版本一致、
    复用 build 产物（workflow artifact 交接，不重复构建）、提取 CHANGELOG 对应
    小节、自动创建 GitHub Release 并挂上安装包；workflow token 收敛为最小权限
    （默认只读，仅 release 可写）

### 变更

- README 精简为门店页（定位 / 文档导航 / 环境 / 快速上手 / 测试基准 / 已知边界）：
  模块表、写路径选择、错误速查、outbox 详解、设计约束、数据模型移交《使用手册》
  与 design.md
- pyproject 补 `readme` 字段：wheel 元数据接入 README，消除 twine 警告

### 兼容性

- 对 0.4.0 无任何运行时行为变化；schema 未变（v2），旧数据库打开即用

## [0.4.0] - 2026-12-30

全库深度 review 收口 + 类型层约束落地：清理任务行数预算、入队指标移出锁外、迁移备份
治理、PEP 561 类型标记与 mypy strict 全绿（领域标识符 / Literal / 泛型化）、架构骨架图入档。

### 新增

- **类型层约束（PEP 561 + mypy strict 全绿）**：
  - 包内新增 `py.typed` 标记，下游 IDE / mypy / pyright 首次真正吃到全量类型
  - 领域标识符 `SeriesId` / `OutboxId` / `Seq` / `TimestampMs`（NewType，运行时
    零开销）：`SampleOp` 三参数错位（ts 当 series_id）、手写裸 int 冒充 outbox
    状态 op 的 `outbox_id` 等传参错误在类型检查期即报错；位点/派生值参数保留裸
    `int`（运算密集）
  - `Tasks.run(name)` 参数类型化为 `TaskName` Literal 白名单（IDE 自动补全 +
    拼写红线）；运行时白名单校验保留，兜住动态调用
  - `Kv.get` 提供 overload 签名：无 default 调用可能返回 MISSING 哨兵在签名层
    可见（IDE 提示级；强检查需对 JSON 值域建模，暂不在范围内）
  - `Store.run_in_store` / `run_in_store_sync` / `ReadPool.submit` 泛型化：回调返回
    类型直达调用方，消除门面读路径的 Any 泄漏
- **架构骨架图**：`docs/assets/architecture.svg` 入档 design.md §3，呈现
  线程模型与读写数据通路
- `Kv.on_change` 返回退订函数：动态订阅场景（会话级订阅）可注销监听器，
  防监听器与事件循环引用累积

### 修复

- **清理任务行数预算**：`kv_sweep` / `dlq_prune` / `outbox_prune` 单事务删除量有界
  （`KvSweepOp` 新增 `max_rows` 字段默认 5000；两个 prune 任务新增 `max_rows` 参数
  默认 50_000），返回值等于预算说明可能有残留、再次调用即可——大批键同时过期或
  宕机恢复后集中超限时不再形成超大事务/WAL 与同量级通知风暴
- **入队指标移出条件锁**：`Store._enqueue` / `_enqueue_task` 的 metrics 调用改为
  锁内取深度快照、锁外上报——用户 Metrics 实现慢（如走网络后端）不再可能拖住
  存储线程 `_collect` 与生产者入队热路径
- `event_prune` 的消费位点聚合改按本批流过滤：`consumer_offset`（消费者×流，无界
  增长）不再全量载入内存，结果集限定在本批 ≤ budget 个流；流数超旧版 SQLite 参数
  上限时自动分片查询
- 迁移备份治理：磁盘剩余空间无法确认（stat 失败）时计量 `store.disk_free_unknown`
  并放行（原为静默跳过检查）；迁移成功后仅保留最近 3 份自产 `.pre-migrate-*.bak`
  （时间戳段纯数字才识别，用户同前缀手工文件不动），防反复迁移累积占盘
- `close` / `close_sync` 等待写线程超时（10s）时计量 `store.close_worker_timeout`，
  并在 docstring 明确「close 返回 ≠ 写连接已关闭」（写线程收尾当前事务后自净）
- 注解缺陷修正（mypy strict 评估中发现的隐患）：`Retention(raw_days/keep_1m_days/
  keep_5m_days)` 补 `| None`（None=永久保留是文档化行为，此前会被类型检查器误拒）；
  `wal_fsync_bytes` 由 `int | None` 收窄为 `int`（0=关闭，原注解虚设了运行时不支持
  的 None 分支）；`Kv.reload` 异常路径极端场景（通知合并中抛错）不再以 TypeError
  掩盖原始异常

### 变更

- `DurableLog.append` 返回类型标注为 `Seq`、`Kv.incr` 按数值塔标注为 `float`、
  outbox 状态 op 的 `outbox_id` 标注为 `OutboxId`——运行时行为全部不变
- 文档补充契约说明：`commit` 单批 ops 规模受 `max_queued_ops` 约束（即单事务上限）、
  `Retention` 任一层传 `None` 永久保留、降级模式下读并发高可能收到 `StoreBusy`、
  `consumer_offset` 位点行不自动清理（删位点 = 恢复从头消费）需应用侧自管
- 清理 `Bus.Subscription.__anext__` 的无效 catch-rethrow 死代码

### 兼容性

- schema 未变（v2）：0.2.0 / 0.3.0 的旧数据库打开即用，无需迁移
- **行为变化**：`kv_sweep` 单次最多清 5000 键、`dlq_prune` / `outbox_prune` 单次最多删
  50_000 行（原为整量清完）——返回值等于预算说明可能有残留，再次调用即可
- **类型检查软不兼容**：`SampleOp` / outbox 状态 op 参数为领域类型（NewType），开启
  mypy/pyright 的下游传裸 int 会报错；运行时完全兼容（NewType 是恒等函数，零开销），
  仅类型检查期报错
- `.pre-migrate-*.bak` 仅保留最近 3 份（时间戳段纯数字的自产备份），更早的自动清理
- `Kv.on_change` 返回退订函数（原返回 `None`）：忽略返回值的既有调用方不受影响
- 环境要求不变：Python ≥ 3.11、SQLite ≥ 3.51.3（或回移版；旧版 `allow_old_sqlite=True`）

## [0.3.0] - 2026-12-28

北向投递（outbox）完整落地、事件/outbox 生命周期治理、两轮全库审查收口。
schema 自动迁移 v1 → v2（打开旧库即升级，迁移前自动生成一致快照备份）。

### 新增

- **outbox 北向投递原语**（至少一次投递，靠稳定 `outbox_id` 幂等去重）：
  - `OutboxAddOp`：与业务写入同事务入库；支持 `next_at` 定时投递；id 由
    `task_state.__outbox_id` 计数器单调分配（防删除后 rowid 复用错标）
  - `Store.read_outbox_pending`：领取待发送条目（payload 已解码），支持 `topic`
    等值过滤（多通道投递互不饿死）
  - `OutboxDoneOp` / `OutboxRetryOp` / `OutboxFailOp`（失败终态 + `last_error`
    失败原因落库）/ `OutboxRequeueOp`（人工重投：全新投递周期，重试上限与
    `outbox_prune` 保留期均重新计时）——四个状态 op 均只作用于待发送条目并返回
    命中数，重复标记幂等可见
  - 投递驱动由应用调度器周期调用（库不起定时器）；崩溃在「已读未发」窗口会重发
- **库内任务**（增量分片可续跑，水位记 `task_state`）：
  - `event_prune`：按消费位点清理事件——只删该 stream 全部消费者都已确认的事件，
    无消费者的 stream 不删；删除行数受单次预算约束（防超大事务/WAL）
  - `outbox_prune`：清理已发送 / 失败终态的超龄条目，待发送永不清理
- **schema v1 → v2 自动迁移**：outbox 表补 `last_error` 列（`ALTER TABLE ADD COLUMN`
  免表重建），迁移前磁盘空间检查 + 一致快照备份（`.pre-migrate-*.bak`）
- `Store.read_sync` 改经读线程池执行：连接数收敛为池大小，瞬时线程反复调用不再
  积累连接
- `benchmarks/bench_stress.py`：读写极限压测（并发写灌入 / commit 往返 / 四类并发
  读 / 混合读写，内置 `wal_fsync` / `checkpoint` / `exec` 指标诊断）
- README 用法小节完善：环境要求（Python ≥ 3.11、SQLite ≥ 3.51.3）、线程模型前提、
  `Kv.reload()` 启动必调、`log.consume` 位点消费示例、commit/offer 写路径选择、
  Durability 指引、错误处理速查表

### 修复

- **事件 seq 复用导致消费者永久漏读**（P1）：`AppendEventOp` 弃用裸 rowid（`lastrowid`），
  改由 `task_state.__event_seq` 计数器在存储线程事务内显式分配单调 seq——事件清理
  删光后新插入行曾复用已删除编号，seq 小于已推进位点而被 `read_events` 永久过滤
- **重投后保留期未重算**（P2）：`OutboxRequeueOp` 现刷新 `created_at` 为重投时刻——
  此前超龄失败条目重投后再失败会被 `outbox_prune` 立即删除，运维无排查窗口
- **event/outbox 无生命周期任务**：两表曾只增不删，长期运行必然撑爆磁盘（嵌入式
  磁盘有界原则缺口）
- `read_samples` 的 `series_ids` 纳入单条查询参数预算分片——旧版 SQLite（变量上限
  999）下单次超过 599 个点位会超限报错
- `DurableLog` 单消费者守卫原子化（check-then-add 收进锁内）：多事件循环线程共享
  时不再可能竞态穿透双消费破坏位点；`replay` 全程持守卫（消除位点重置与重放之间
  的守卫释放窗口）
- `_drop_expired_conn` 单次取时：双调 `now_ms()` 在跨 UTC 午夜时 cutoff 可能偏差一天
- 测试基建：`conftest` 将普通用例的 `full_timeout` 钉到 5s（消除负载抖动下的
  `SluiceTimeout` 误报）；修正 rollup 测试的时间边界 flake

### 变更

- `OutboxDoneOp` 返回值由 `None` 改为命中行数（与 Retry/Fail/Requeue 对称，
  幂等标记可见）——无既有调用方依赖旧行为
- `task_state` 表的 `watermark` 列文档化：动态类型列，各任务水位一般为整数，
  `prune_event` 分片水位存 stream 名 TEXT

### 兼容性

- 打开 0.2.0 的旧数据库即自动迁移到 v2（迁移前自动备份）；无需手工干预
- 旧 SQLite（低于 3.51.3 / 3.44.6 / 3.50.7）仍需 `allow_old_sqlite=True` 显式降级，
  行为与 0.2.0 一致
