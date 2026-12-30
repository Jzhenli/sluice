"""sluice 读写极限压测：回答「这台设备能支撑多大读写」。

与 bench_sluice.py（设计指标达标验证）互补：本脚本不做达标判定，只给出
当前设备上的并发写极限、commit 往返极限、并发读吞吐与混合读写表现，
供容量规划与建模参考。

口径注意：
- 库的存储吞吐上限以 **workers=1** 的灌入段为准（多提交方灌入受 asyncio 单线程
  事件循环的 worker 轮转与队列满退避交互节流，exec 批执行时间与 worker 数无关）；
- 单机结果受环境负载影响，重要结论建议复跑取稳态。

用法：python benchmarks/bench_stress.py
"""
from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from bench_sluice import _dist, _pct  # noqa: E402

from sluice import Durability, DurableLog, InMemoryMetrics, Kv, SluiceTimeout, Store, StoreBusy  # noqa: E402
from sluice.ops import AppendEventOp, SampleOp  # noqa: E402

WRITE_SECONDS = 10.0
READ_SECONDS = 8.0
LINE = "-" * 72


async def _seed(store: Store, kv: Kv, log: DurableLog) -> tuple[int, int]:
    """准备读压测数据：5 万样本（200 点位）+ 2000 事件 + 200 KV。"""
    base = int(time.time() * 1000)
    for chunk in range(25):
        ops = [
            SampleOp(1 + (j % 200), base - 3600_000 + chunk * 500 + j, float(j % 1000))
            for j in range(500)
        ]
        while not store.offer(ops):
            await asyncio.sleep(0.002)
    while store._queued_ops:
        await asyncio.sleep(0.01)
    for i in range(2000):
        await log.append("stress", "evt", i)
    for i in range(200):
        await kv.set("cfg", f"k{i}", i)
    return base, 2000


async def bench_write_ingest(store: Store, metrics: InMemoryMetrics, workers: int = 8, batch: int = 500) -> dict:
    """写极限：N 提交方 offer 灌入（非阻塞，攒批 500/100ms 主导）。"""
    sent = 0
    rejected = 0
    seq = 0
    base = int(time.time() * 1000)
    # 诊断指标取本段增量，避免混入 _seed 与前一段（workers=1）的累计样本
    fs0 = len(metrics.values("store.wal_fsync_us"))
    ck0 = len(metrics.values("wal.checkpoint_us"))
    ex0 = len(metrics.values("store.commit_exec_us", durability="normal"))

    async def worker():
        nonlocal sent, rejected, seq
        while time.perf_counter() < _deadline:
            # 批内每条 op 的 ts 必须唯一（SampleOp 主键 (series_id, ts)），否则
            # INSERT OR REPLACE 会把整批折叠为 1 行，行/s 与 exec 口径严重失真
            ops = [
                SampleOp(1 + (seq + j) % 200, base + seq + j, float((seq + j) % 1000))
                for j in range(batch)
            ]
            seq += batch
            if store.offer(ops):
                sent += batch
            else:
                rejected += 1
                await asyncio.sleep(0.001)
            if workers > 1:
                await asyncio.sleep(0)  # 多 worker 公平轮转

    _deadline = time.perf_counter() + WRITE_SECONDS
    t0 = time.perf_counter()
    await asyncio.gather(*[worker() for _ in range(workers)])
    wall = time.perf_counter() - t0
    while store._queued_ops:
        await asyncio.sleep(0.01)
    fs = metrics.values("store.wal_fsync_us")[fs0:]
    ck = metrics.values("wal.checkpoint_us")[ck0:]
    ex = metrics.values("store.commit_exec_us", durability="normal")[ex0:]
    return {
        "rows": sent,
        "wall_s": wall,
        "rows_per_s": sent / wall,
        "rejected": rejected,
        "diag": (f"exec(normal) {_dist(ex)}\n  诊断: wal_fsync {len(fs)} 次 {_dist(fs)}"
                 f"\n        checkpoint {len(ck)} 次 {_dist(ck)}"),
    }


async def bench_commit_roundtrip(store: Store) -> dict:
    """commit 往返极限：8 提交方逐条 commit NORMAL（含 future 回投，攒批窗口主导）。"""
    n = 0
    base = int(time.time() * 1000)

    async def worker(wid):
        nonlocal n
        i = 0
        while time.perf_counter() < _deadline:
            await store.commit([SampleOp(wid, base + i, float(i))], Durability.NORMAL)
            i += 1
            n += 1

    _deadline = time.perf_counter() + WRITE_SECONDS
    t0 = time.perf_counter()
    await asyncio.gather(*[worker(w) for w in range(8)])
    wall = time.perf_counter() - t0
    return {"commits": n, "per_s": n / wall}


async def bench_read(store: Store, kv: Kv, base_ms: int, kind: str, workers: int = 8) -> dict:
    """并发读吞吐：events / samples / sql / kv 四类，记录每 op 延迟。"""
    lat: list[float] = []
    n = 0

    async def worker():
        nonlocal n
        while time.perf_counter() < _deadline:
            t0 = time.perf_counter()
            if kind == "events":
                await store.read_events("stress", 0, 500)
            elif kind == "samples":
                await store.read_samples([1, 2, 3, 4, 5], base_ms - 3600_000, base_ms)
            elif kind == "sql":
                await store.read("SELECT count(*) FROM event")
            elif kind == "kv":
                kv.get("cfg", f"k{n % 200}")
            lat.append((time.perf_counter() - t0) * 1e6)
            n += 1
            await asyncio.sleep(0)

    _deadline = time.perf_counter() + READ_SECONDS
    t0 = time.perf_counter()
    await asyncio.gather(*[worker() for _ in range(workers)])
    wall = time.perf_counter() - t0
    return {"ops": n, "per_s": n / wall, "lat": lat}


async def bench_mixed(store: Store, kv: Kv, base_ms: int) -> dict:
    """混合读写：写持续灌入 + 读并发，观察读衰减与 FULL 尾部。"""
    sent = 0
    seq = 0
    base = int(time.time() * 1000)
    full_lat: list[float] = []

    async def writer():
        nonlocal sent, seq
        while time.perf_counter() < _deadline:
            # 批内 ts 唯一，避免 INSERT OR REPLACE 折叠整批为 1 行
            ops = [
                SampleOp(1 + (seq + j) % 200, base + seq + j, float((seq + j) % 1000))
                for j in range(500)
            ]
            seq += 500
            if store.offer(ops):
                sent += 500
            else:
                await asyncio.sleep(0.001)
            await asyncio.sleep(0)

    async def reader(kind):
        n = 0
        while time.perf_counter() < _deadline:
            if kind == "events":
                await store.read_events("stress", 0, 500)
            else:
                await store.read_samples([1, 2, 3], base_ms - 3600_000, base_ms)
            n += 1
            await asyncio.sleep(0)
        return n

    async def fuller():
        nonlocal full_timeouts
        while time.perf_counter() < _deadline:
            t0 = time.perf_counter()
            try:
                await store.commit([AppendEventOp("stress", "f", 1)], Durability.FULL)
                full_lat.append((time.perf_counter() - t0) * 1e6)
            except SluiceTimeout:
                full_timeouts += 1  # FULL 超时（阈值起步 50ms，负载下超时说明提交极慢）
            except StoreBusy:
                pass  # 有界事务队列满，本轮入队被拒（背压语义，非超时亦非后端故障）
            await asyncio.sleep(0.5)

    full_timeouts = 0

    _deadline = time.perf_counter() + 12.0
    t0 = time.perf_counter()
    r_events, r_samples, _, _ = await asyncio.gather(
        reader("events"), reader("samples"), writer(), fuller()
    )
    wall = time.perf_counter() - t0
    while store._queued_ops:
        await asyncio.sleep(0.01)
    return {
        "rows": sent,
        "write_per_s": sent / wall,
        "events_per_s": r_events / wall,
        "samples_per_s": r_samples / wall,
        "full_lat": full_lat,
        "full_timeouts": full_timeouts,
    }


async def main() -> None:
    tmp = tempfile.mkdtemp(prefix="sluice-stress-")
    try:
        print(LINE)
        print("sluice 读写极限压测（容量探索口径，非达标判定）")
        print(f"python {sys.version.split()[0]}  sqlite {__import__('sqlite3').sqlite_version}")
        print(LINE)

        store = Store(os.path.join(tmp, "stress.db"), read_pool_size=4, metrics=InMemoryMetrics())
        try:
            metrics = store.metrics
            kv = Kv(store)
            log = DurableLog(store)
            base_ms, _ = await _seed(store, kv, log)

            for w in (1, 8):
                r = await bench_write_ingest(store, metrics, workers=w)
                print(f"\n[写·灌入] {w} 提交方 offer，{WRITE_SECONDS:.0f}s")
                print(f"  {r['rows']} 行 / {r['wall_s']:.1f}s = {r['rows_per_s']:.0f} 行/s（队列满退避 {r['rejected']} 次）")
                print(f"  {r['diag']}")

            r = await bench_commit_roundtrip(store)
            print(f"\n[写·commit 往返] 8 提交方逐条 commit NORMAL")
            print(f"  {r['commits']} 次 / {WRITE_SECONDS:.0f}s = {r['per_s']:.0f} 次/s"
                  "（攒批 100ms 窗口主导：高频单条应改用 offer，往返模式适合低频命令）")

            for kind in ("events", "samples", "sql", "kv"):
                workers = 1 if kind == "kv" else 8
                r = await bench_read(store, kv, base_ms, kind, workers=workers)
                tag = {"events": "事件流读取", "samples": "样本范围查询", "sql": "通用 SQL", "kv": "KV 内存镜像"}[kind]
                print(f"\n[读·{tag}] {workers} 并发，{READ_SECONDS:.0f}s")
                print(f"  {r['ops']} 次 = {r['per_s']:.0f} 次/s")
                print(f"  延迟: {_dist(r['lat'])}")

            r = await bench_mixed(store, kv, base_ms)
            print(f"\n[混合] 写持续灌入 + 事件/样本读并发 + 500ms 穿插 FULL，12s")
            print(f"  写 {r['write_per_s']:.0f} 行/s | 读 {r['events_per_s']:.0f} 次/s（事件）"
                  f" + {r['samples_per_s']:.0f} 次/s（样本）")
            print(f"  FULL: 成功 {len(r['full_lat'])} 次 / 超时 {r['full_timeouts']} 次 | e2e: {_dist(r['full_lat'])}")
        finally:
            await store.close()
        print(LINE)
        print("说明：单机极限受环境负载影响；嵌入式容量判定以 eMMC/ARM 真机复测为准。")
        print(LINE)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    asyncio.run(main())
