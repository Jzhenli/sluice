"""sluice 性能基准：按 design.md §2/§8/§9 指标口径实测并对照达标线。

用法：python benchmarks/bench_sluice.py

口径说明：
- 延迟指标全部取自库自身的 Metrics 埋点（bus.publish_us / store.commit_exec_us /
  store.commit_e2e_us{durability} / store.commit_full_us），同时验证指标管线本身；
- 设计目标（§2）：扇出 p99 < 5ms；写事务执行 p99 < 20ms；NORMAL 端到端 p99 ≤ 120ms；
  FULL 端到端 ≤ 3×fsync p99 + 5ms（真机标定，design Q7）；
- 本脚本在开发机（SSD/NTFS）上运行，结果作回归对照用；目标平台 eMMC/ARM 需真机复测。

环境噪声判别（重要）：
- 开发机上整机瞬时负载（AV 扫描 / 后台进程）可让 FULL e2e 尾部波动数倍，
  与代码改动无关。复跑结果异常时，先做对照实验排除环境因素：
  monkeypatch 读池入口使其抛 AssertionError（如
  ``sluice.readpool.ReadPool._entry = lambda self: (_ for _ in ()).throw(AssertionError())``），
  再跑负载段——负载段（offer/commit）不触碰读池，若尾部仍异常即为环境因素；
- 干净环境（或目标真机）复测通过后方可对延迟指标下结论。
"""

from __future__ import annotations

import asyncio
import os
import shutil
import sqlite3
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sluice import Bus, Durability, DurableLog, InMemoryMetrics, Kv, SluiceTimeout, Store  # noqa: E402
from sluice.ops import AppendEventOp, SampleOp  # noqa: E402


def _pct(values: list[float], p: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    idx = max(0, min(len(s) - 1, int(round((p / 100) * (len(s) - 1)))))
    return s[idx]


def _dist(values: list[float]) -> str:
    if not values:
        return "n=0"
    return (
        f"n={len(values)}  p50={_pct(values, 50):.0f}  p95={_pct(values, 95):.0f}  "
        f"p99={_pct(values, 99):.0f}  max={max(values):.0f}  (µs)"
    )


def bench_raw_fsync(db: str) -> list[float]:
    """裸 sqlite FULL 小事务基线（≈1×fsync），用于换算空载 FULL 目标线。"""
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("CREATE TABLE t(x INTEGER)")
    lat: list[float] = []
    try:
        for i in range(200):
            t0 = time.perf_counter()
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("INSERT INTO t VALUES(?)", (i,))
            conn.execute("COMMIT")
            lat.append((time.perf_counter() - t0) * 1e6)
    finally:
        conn.close()
    return lat


def bench_load_fsync(db: str) -> list[float]:
    """负载口径 fsync 基线：500 行 NORMAL 攒批（不 fsync）后紧跟 1 行 FULL 提交。

    FULL 事务的 COMMIT 会把攒批积累的 WAL 一并刷盘，故设计公式里的 fsync
    必须按同负载口径测量，否则目标线失真（2026-12 开发机实测发现）。
    """
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE t(x INTEGER)")
    lat: list[float] = []
    try:
        for i in range(20):
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("BEGIN IMMEDIATE")
            conn.executemany("INSERT INTO t VALUES(?)", [(j,) for j in range(500)])
            conn.execute("COMMIT")
            conn.execute("PRAGMA synchronous=FULL")
            t0 = time.perf_counter()
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("INSERT INTO t VALUES(?)", (i,))
            conn.execute("COMMIT")
            lat.append((time.perf_counter() - t0) * 1e6)
    finally:
        conn.close()
    return lat


async def bench_bus() -> dict:
    metrics = InMemoryMetrics()
    bus = Bus(metrics=metrics)
    patterns = ["gw/#", "gw/+/temp", "gw1/#", "gw2/+/temp", "gw1/dev1/temp",
                "gw3/#", "gw4/+/hum", "gw5/#", "gw6/+/temp", "#"]
    for p in patterns:
        bus.subscribe(p, maxsize=100_000)
    n = 20_000
    t0 = time.perf_counter()
    for i in range(n):
        bus.publish(f"gw{i % 50}/dev{i % 7}/temp", i)
    elapsed = time.perf_counter() - t0
    # bus.dropped 上报带 policy 标签（bus.dropped{policy=...}），无标签 get_count 恒为 0
    dropped = sum(v for k, v in metrics.counters.items() if k.startswith("bus.dropped"))
    return {
        "pub_us": metrics.values("bus.publish_us"),
        "msg_per_s": n / elapsed,
        "rejected": metrics.get_count("bus.rejected"),
        "dropped": dropped,
    }


async def bench_normal_commit(db: str) -> dict:
    """提交方视角：25ms 间隔的单 op NORMAL commit（端到端含批次等待）。"""
    metrics = InMemoryMetrics()
    store = Store(db, metrics=metrics)
    base = int(time.time() * 1000)
    n = 200
    t0 = time.perf_counter()
    for i in range(n):
        await store.commit([SampleOp(1, base + i, float(i))], Durability.NORMAL)
        await asyncio.sleep(0.025)
    wall = time.perf_counter() - t0
    batches = len(metrics.values("store.commit_exec_us", durability="normal"))
    out = {
        "exec_us": metrics.values("store.commit_exec_us", durability="normal"),
        "e2e_us": metrics.values("store.commit_e2e_us", durability="normal"),
        "batches": batches,
        "avg_batch_rows": n / max(batches, 1),
        "wall_s": wall,
    }
    await store.close()
    return out


async def bench_full_idle(db: str) -> dict:
    metrics = InMemoryMetrics()
    store = Store(db, metrics=metrics)
    for i in range(200):
        await store.commit([AppendEventOp("bench", "k", i)], Durability.FULL)
    out = {"full_us": metrics.values("store.commit_full_us")}
    await store.close()
    return out


async def bench_load_2000(db: str) -> dict:
    """峰值口径：2000 行/s（每 250ms 一批 500 行）持续 60s，期间穿插 FULL 提交。

    60s / 240 批是为了让 p99 成为真分位数（n=40 时 p99≈max，会被单次环境离群顶高）。
    """
    metrics = InMemoryMetrics()
    store = Store(db, metrics=metrics)
    rows = 0
    base = int(time.time() * 1000)
    t0 = time.perf_counter()
    timeouts = 0
    full_attempts = 0
    for b in range(240):
        ops = [SampleOp(1 + (j % 100), base + b * 500 + j, float(j)) for j in range(500)]
        store.offer(ops)
        rows += 500
        await asyncio.sleep(0.25)
        if b % 2 == 1:  # 每 500ms 一次 FULL：60s 得 120 个样本，p99 才有统计意义
            full_attempts += 1
            try:
                await store.commit([AppendEventOp("load", "f", b)], Durability.FULL)
            except SluiceTimeout:
                # 调用方放弃等待，但 store.commit_full_us 仍会记录该 op 的真实端到端耗时
                timeouts += 1
    wall = time.perf_counter() - t0
    while store._queued_ops:
        await asyncio.sleep(0.01)
    out = {
        "rows": rows,
        "wall_s": wall,
        "rows_per_s": rows / wall,
        "exec_us": metrics.values("store.commit_exec_us", durability="normal"),
        "exec_full_us": metrics.values("store.commit_exec_us", durability="full"),
        # 不叠加调用方截断的等待耗时：store.commit_full_us 已含所有（含超时）op 的真实端到端
        "full_us": metrics.values("store.commit_full_us"),
        "timeouts": timeouts,
        "full_attempts": full_attempts,
        "offer_rejected": metrics.get_count("store.offer_rejected"),
        "commit_fail": metrics.get_count("store.commit_fail"),
    }
    await store.close()
    return out


async def bench_throughput(db: str) -> dict:
    """持续写入吞吐：尽快灌 2 万行（遇 10k 队列上限退避重试），统计端到端速率。"""
    metrics = InMemoryMetrics()
    store = Store(db, metrics=metrics)
    n = 20_000
    sent = 0
    rejected = 0
    base = int(time.time() * 1000)
    t0 = time.perf_counter()
    while sent < n:
        batch = min(500, n - sent)
        ops = [SampleOp(2, base + sent + j, float(j)) for j in range(batch)]
        if store.offer(ops):
            sent += batch
        else:
            rejected += 1
            await asyncio.sleep(0.002)
    ingest = time.perf_counter() - t0
    while store._queued_ops:
        await asyncio.sleep(0.005)
    total = time.perf_counter() - t0
    out = {
        "rows": n,
        "ingest_s": ingest,
        "total_s": total,
        "rows_per_s": n / total,
        "rejected": rejected,
        "exec_us": metrics.values("store.commit_exec_us", durability="normal"),
        "commit_fail": metrics.get_count("store.commit_fail"),
    }
    await store.close()
    return out


async def bench_consume(db: str) -> dict:
    metrics = InMemoryMetrics()
    store = Store(db, metrics=metrics)
    log = DurableLog(store)
    for i in range(500):
        await log.append("bench", "evt", i)
    seen = 0

    def handler(ev):
        nonlocal seen
        seen += 1
        return None

    t0 = time.perf_counter()
    await log.consume("bench", "c", handler)
    wall = time.perf_counter() - t0
    out = {"events": seen, "wall_s": wall, "events_per_s": seen / wall}
    await store.close()
    return out


async def bench_consume_batch(db: str) -> dict:
    metrics = InMemoryMetrics()
    store = Store(db, metrics=metrics)
    log = DurableLog(store)
    for i in range(500):
        await log.append("bench", "evt", i)

    seen = 0

    def handler(events):
        nonlocal seen
        seen += len(events)
        return None

    t0 = time.perf_counter()
    await log.consume_batch("bench", "c", handler, batch_size=100)
    wall = time.perf_counter() - t0
    out = {"events": seen, "wall_s": wall, "events_per_s": seen / wall}
    await store.close()
    return out


async def bench_kv(db: str) -> dict:
    metrics = InMemoryMetrics()
    store = Store(db, metrics=metrics)
    kv = Kv(store)
    for i in range(200):
        await kv.set("cfg", f"k{i}", i)
    full = metrics.values("store.commit_full_us")
    gets = 10_000
    t0 = time.perf_counter()
    for i in range(gets):
        kv.get("cfg", f"k{i % 200}")
    get_us = (time.perf_counter() - t0) / gets * 1e6
    out = {"full_us": full, "get_us_avg": get_us}
    await store.close()
    return out


async def main() -> None:
    tmp = tempfile.mkdtemp(prefix="sluice-bench-")
    try:
        await _run_all(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


async def _run_all(tmp: str) -> None:
    line = "-" * 72
    print(line)
    print("sluice 性能基准（design.md §2/§8/§9 口径）")
    print(f"python {sys.version.split()[0]}  sqlite {sqlite3.sqlite_version}")
    print(line)

    fsync = bench_raw_fsync(os.path.join(tmp, "fsync.db"))
    fsync_p99 = _pct(fsync, 99)
    full_target = 3 * fsync_p99 + 5000
    load_fsync = bench_load_fsync(os.path.join(tmp, "loadfsync.db"))
    load_fsync_p99 = _pct(load_fsync, 99)
    full_target_load = 3 * load_fsync_p99 + 5000
    print("\n[基线] 裸 sqlite FULL 小事务（空载口径 ≈1×fsync）")
    print(f"  {_dist(fsync)}")
    print(f"  空载 FULL 达标线 = 3×fsync_p99 + 5ms = {full_target:.0f} µs")
    print("[基线] 负载口径 fsync（500 行 NORMAL 攒批后紧跟 FULL 提交）")
    print(f"  {_dist(load_fsync)}")
    print(f"  负载 FULL 达标线 = 3×负载口径 fsync_p99 + 5ms = {full_target_load:.0f} µs")

    r = await bench_bus()
    ok = _pct(r["pub_us"], 99) < 5000
    print("\n[Bus 扇出] 目标 publish p99 < 5ms（不含 handler）")
    print(f"  {_dist(r['pub_us'])}")
    print(f"  吞吐 {r['msg_per_s']:.0f} msg/s  rejected={r['rejected']}  dropped={r['dropped']}")
    print(f"  结论: {'达标' if ok else '未达标'}")

    r = await bench_normal_commit(os.path.join(tmp, "normal.db"))
    exec_p99 = _pct(r["exec_us"], 99)
    e2e_p99 = _pct(r["e2e_us"], 99)
    ok = exec_p99 < 20000 and e2e_p99 <= 120000
    print("\n[NORMAL 写] 目标 exec p99 < 20ms；e2e p99 ≤ 120ms")
    print(f"  exec: {_dist(r['exec_us'])}")
    print(f"  e2e : {_dist(r['e2e_us'])}")
    print(f"  批次 {r['batches']} 个（{r['wall_s']:.1f}s），平均 {r['avg_batch_rows']:.1f} 行/批")
    print(f"  结论: {'达标' if ok else '未达标'}")

    r = await bench_full_idle(os.path.join(tmp, "full.db"))
    full_p99 = _pct(r["full_us"], 99)
    ok = full_p99 <= full_target
    print("\n[FULL 空载] 目标 p99 ≤ 3×fsync p99 + 5ms")
    print(f"  {_dist(r['full_us'])}")
    print(f"  结论: {'达标' if ok else '未达标'}（{full_p99:.0f} vs {full_target:.0f} µs）")

    r = await bench_load_2000(os.path.join(tmp, "load.db"))
    exec_p99 = _pct(r["exec_us"], 99)
    full_p99 = _pct(r["full_us"], 99)
    ok = exec_p99 < 20000 and full_p99 <= full_target_load and r["commit_fail"] == 0 and r["offer_rejected"] == 0
    print("\n[负载 2000 行/s × 60s + 穿插 FULL(500ms)] 目标 NORMAL exec p99 < 20ms；FULL p99 ≤ 负载口径达标线；零失败")
    print(f"  实测 {r['rows']} 行 / {r['wall_s']:.1f}s = {r['rows_per_s']:.0f} 行/s")
    print(f"  exec(normal): {_dist(r['exec_us'])}")
    print(f"  exec(full)  : {_dist(r['exec_full_us'])}")
    print(f"  FULL e2e    : {_dist(r['full_us'])}")
    print(f"  FULL 超时(SluiceTimeout, 自适应阈值) = {r['timeouts']}/{r['full_attempts']}")
    print(f"  offer_rejected={r['offer_rejected']}  commit_fail={r['commit_fail']}")
    print(f"  结论: {'达标' if ok else '未达标'}（FULL 目标线按负载口径 fsync 换算：{full_target_load:.0f} µs）")

    r = await bench_throughput(os.path.join(tmp, "tp.db"))
    ok = r["rows_per_s"] >= 2000 and r["commit_fail"] == 0
    print("\n[吞吐] 目标 ≥ 2000 行/s（常态 260 行/s，峰值按 5×10min 口径）")
    print(f"  灌入 {r['rows']} 行：ingest {r['ingest_s']:.1f}s（含 {r['rejected']} 次队列满退避），"
          f"端到端 {r['total_s']:.1f}s = {r['rows_per_s']:.0f} 行/s")
    print(f"  exec: {_dist(r['exec_us'])}")
    print(f"  commit_fail={r['commit_fail']}")
    print(f"  结论: {'达标' if ok else '未达标'}")

    r = await bench_consume(os.path.join(tmp, "log.db"))
    print("\n[消费] 逐事件 FULL 提交（每事件一次 fsync，设计语义）")
    print(f"  {r['events']} 事件 / {r['wall_s']:.1f}s = {r['events_per_s']:.0f} 事件/s")

    r = await bench_consume_batch(os.path.join(tmp, "logbatch.db"))
    print("[批量消费] 每批一次 FULL 提交（batch_size=100，fsync 摊批）")
    print(f"  {r['events']} 事件 / {r['wall_s']:.2f}s = {r['events_per_s']:.0f} 事件/s")

    r = await bench_kv(os.path.join(tmp, "kv.db"))
    print("\n[KV] set 为 FULL 提交；get 走内存镜像")
    print(f"  set: {_dist(r['full_us'])}")
    print(f"  get 平均 {r['get_us_avg']:.2f} µs")

    print(line)
    print("说明：开发机（SSD/NTFS）结果供回归对照；eMMC/ARM 目标平台需真机复测（design Q7）。")
    print(line)


if __name__ == "__main__":
    asyncio.run(main())
