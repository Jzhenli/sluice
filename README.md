# sluice

嵌入式网关的「总线 + 存储」基础库。纯标准库实现（`sqlite3` / `asyncio` / `threading`），零第三方运行时依赖，面向 eMMC/ARM 单进程网关场景。

四个门面：**Bus**（内存扇出）· **Store**（唯一写入口）· **DurableLog**（位点消费）· **Kv**（镜像 KV），外加库内任务 **Tasks**（降采样 / 保留期清理 / 事件与 outbox 治理，由应用调度触发）。

> 📚 **文档**
> - 新手入门：[《使用手册》](docs/使用手册.md) —— 5 分钟跑通、七大场景配方、API 速查、常见坑 FAQ
> - 设计与取舍：[docs/design.md](docs/design.md) —— 架构骨架图、失效模式与对策、问题决议（唯一权威设计文档）
> - 版本变更：[CHANGELOG.md](CHANGELOG.md)

## 环境

- Python ≥ 3.12（推荐 3.13+）；SQLite ≥ 3.51.3（或回移版 3.44.6 / 3.50.7；已撤回的 3.52.0 除外）
- SQLite 版本过低时 `Store()` 构造即抛 `SqliteVersionError`；确需运行请显式传 `allow_old_sqlite=True` 进入单连接降级模式（仅存储线程持有连接，读也经存储线程排队）
- 安装：克隆仓库后 `pip install -e .`，或直接把 `sluice/` 目录放进项目（详见手册第二步）；PyPI 发布名为 **`sluicegate`**（`pip install sluicegate`，import 名保持 `sluice` 不变）

## 快速上手

```python
import asyncio, time
from sluice import DurableLog, Kv, SeriesId, Store, Tasks, TimestampMs
from sluice.ops import SampleOp

async def main():
    store = Store("gateway.db")             # 构造即完成版本自检与 schema 初始化
    kv, log, tasks = Kv(store), DurableLog(store), Tasks(store)

    await kv.reload()                       # 启动必调：从库重建 KV 内存镜像

    ts = TimestampMs(int(time.time() * 1000))
    await store.commit([SampleOp(SeriesId(1), ts, 21.5)])      # 写一条采样（遥测档 NORMAL）
    seq = await log.append("cmd", "reboot", {"by": "remote"})  # 追加事件（默认 FULL 持久化）

    rows = await store.read_samples([1], ts, ts + 1)           # 按天分表查询（左闭右开）

    # 库不起定时器：rollup / kv_sweep / drop_expired 等任务由应用按节奏调度
    await tasks.rollup_1m()

    await store.close()

asyncio.run(main())
```

- **写路径**：高频采集用 `store.offer()`（非阻塞，队列满返回 `False`）；需确认用 `commit()`。采集用 `NORMAL`，命令/配置/位点用 `FULL`；不要在高频循环逐条 `commit`（受攒批窗口限流）——详见手册第五节。
- **线程模型一句话**：事件循环线程不碰 SQLite——读走只读线程池，写走存储线程队列；非事件循环线程只允许 `offer()` / `read_sync()` 等同步 API。
- **类型标签**：`SeriesId` / `TimestampMs` 等是零开销的领域类型（NewType），参数错位（ts 当点位）在 IDE / mypy 下直接报错。

## 测试与基准

```bash
python -m pytest -q                # 130 个用例
python benchmarks/bench_sluice.py  # 指标口径基准（开发机结果供回归对照，eMMC 真机需复测）
python benchmarks/bench_stress.py  # 读写极限压测
```

## 已知边界

- 投递语义分层：写库类 handler **恰好一次**（ops 与位点同事务）；副作用类（发 MQTT/HTTP）**至少一次**，靠稳定 `seq` 幂等去重。
- outbox 只提供存储原语（领取/完成/退避/失败终态 + 到期清理），发送实现与调度由应用承担；**应用必须自设重试上限**。
- 未搭真实掉电测试装置（硬件断电 / `kill -9` 注入），持久性验证基于 SQLite WAL 语义与整批回滚。
- 降采样仅按桶求均值（不含 min/max 列）；`Source` 仅协议定义，采集实现由应用插件承担；多进程访问同一数据库不在支持范围。
