"""Store 测试：提交/攒批/原子性、FULL 插队与自适应超时、任务队列、读路径、checkpoint/fsync 策略。"""

from __future__ import annotations

import asyncio
import sqlite3
import threading
import time

import pytest

from conftest import run
from sluice import (
    Durability,
    InMemoryMetrics,
    Kv,
    SluiceTimeout,
    Store,
    StoreBusy,
    StoreClosed,
    StoreWriteError,
)
from sluice.ops import AppendEventOp, KvSetOp, SampleOp, SeriesEnsureOp


# ----------------------------------------------------------------------
# 提交与原子性
# ----------------------------------------------------------------------
def test_store_commit_and_read(db):
    async def main():
        store = Store(db)
        res = await store.commit(
            [SampleOp(1, 1_700_000_000_000, 21.5), SampleOp(1, 1_700_000_000_001, 22.5)],
            Durability.NORMAL,
        )
        assert res.results == (None, None)
        rows = await store.read("SELECT series_id, ts, value FROM sample_20231114 ORDER BY ts")
        assert rows == [(1, 1_700_000_000_000, 21.5), (1, 1_700_000_000_001, 22.5)]
        await store.close()

    run(main())


def test_store_write_after_failed_batch(db):
    """失败批次回滚后，后续写入仍应能正常建表并落库。"""

    class Boom:
        def apply(self, conn, ctx):
            raise RuntimeError("boom")

    async def main():
        store = Store(db)
        with pytest.raises(RuntimeError):
            await store.commit([SampleOp(1, 1_700_000_000_000, 1.0), Boom()], Durability.NORMAL)
        await store.commit([SampleOp(1, 1_700_000_000_000, 2.0)], Durability.NORMAL)
        rows = await store.read("SELECT value FROM sample_20231114")
        assert rows == [(2.0,)]
        await store.close()

    run(main())


def test_store_batch_atomicity(db):
    """同批失败必须整批回滚，不留半条。"""

    class Boom:
        def apply(self, conn, ctx):
            raise RuntimeError("boom")

    async def main():
        store = Store(db)
        with pytest.raises(RuntimeError):
            await store.commit([SampleOp(1, 1_700_000_000_000, 1.0), Boom()], Durability.NORMAL)
        rows = await store.read("SELECT count(*) FROM sqlite_master WHERE name='sample_20231114'")
        assert rows[0][0] == 0  # 整批回滚：连同按天表创建一起撤销，不留半条
        await store.close()

    run(main())


def test_store_offer_bounded_queue(db):
    async def main():
        metrics = InMemoryMetrics()
        store = Store(db, max_queued_ops=1, batch_interval_ms=10_000, metrics=metrics)
        # 先塞满队列：一个 2-op 的请求会被拒
        ok = store.offer([SampleOp(1, 1_700_000_000_000, 1.0), SampleOp(1, 1_700_000_000_001, 2.0)])
        assert ok is False
        assert metrics.get_count("store.offer_rejected") == 1
        assert store.offer([SampleOp(1, 1_700_000_000_000, 1.0)]) is True
        with pytest.raises(StoreBusy):
            await store.commit([SampleOp(1, 1_700_000_000_002, 3.0), SampleOp(1, 1_700_000_000_003, 4.0)])
        assert metrics.get_count("store.offer_rejected") == 2
        await store.close()

    run(main())


def test_store_metrics(db):
    async def main():
        metrics = InMemoryMetrics()
        store = Store(db, batch_interval_ms=10, metrics=metrics)
        before = len(metrics.values("store.commit_exec_us", durability="normal"))
        await store.commit([SampleOp(1, 1_700_000_000_000, 1.0)])
        assert len(metrics.values("store.commit_exec_us", durability="normal")) >= before + 1
        await store.commit([SampleOp(1, 1_700_000_000_001, 2.0)], Durability.FULL)
        assert len(metrics.values("store.commit_exec_us", durability="full")) >= 1
        assert metrics.get_count("store.commit_exec_us") == 0  # observe 不是 count
        assert len(metrics.values("store.commit_full_us")) >= 1
        await store.close()

    run(main())


def test_offer_and_failing_commit_same_batch(db):
    """offer() 与失败提交同批：等待者必须拿到真实错误，而非悬挂或被兜底篡改（P0-1）。"""

    class Boom:
        def apply(self, conn, ctx):
            raise RuntimeError("boom")

    async def main():
        store = Store(db, batch_interval_ms=10_000)
        base = int(time.time() * 1000)
        store.offer([SampleOp(1, base, 1.0)])  # 非阻塞、无等待者
        with pytest.raises(RuntimeError, match="boom"):
            await store.commit([Boom()], Durability.FULL)  # FULL 插队与 offer 同批
        # 失败批整批回滚：offer 的样本也不应落库
        assert await store.read_samples(None, base, base + 1000) == []
        await store.close()

    run(main())


def test_full_timeout_samples_e2e(db):
    """自适应样本是端到端口径：在途等待计入并抬升阈值（P2-6，exec 口径不会抬升）。"""

    class Sleeper:
        def __init__(self, seconds):
            self.seconds = seconds

        def apply(self, conn, ctx):
            time.sleep(self.seconds)
            return None

    async def main():
        store = Store(db, batch_interval_ms=5, full_timeout_ms=None)  # 显式声明自适应（conftest 默认钉 5s）
        for _ in range(10):
            store.offer([Sleeper(0.2)])  # 慢在途事务：FULL 排队等待
            await asyncio.sleep(0.02)
            try:
                await store.commit([AppendEventOp("s", "k", 1)], Durability.FULL)
            except SluiceTimeout:
                pass  # 起步阈值（50ms）下的预期引导期误报——样本仍被 worker 记录
        while store._queued_ops:
            await asyncio.sleep(0.05)
        # 样本是 e2e 口径（含 ~0.2s 在途等待），而非 exec（~2ms）
        assert max(store._full_lat) > 100_000
        # 阈值随 e2e p99 抬升
        assert store.full_timeout_effective_s > 0.4
        # 抬升后慢提交不再误报
        await store.commit([Sleeper(0.2)], Durability.FULL)
        await store.close()

    run(main())


def test_backend_error_wrapped(db):
    """sqlite 后端错误包装为 StoreWriteError（__cause__ 保留根因）；应用异常原样透传。"""

    class BadSQL:
        def apply(self, conn, ctx):
            conn.execute("INSERT INTO no_such_table VALUES (1)")

    class AppError(RuntimeError):
        pass

    class BoomOp:
        def apply(self, conn, ctx):
            raise AppError("app-level")

    async def main():
        store = Store(db)
        with pytest.raises(StoreWriteError) as ei:
            await store.commit([BadSQL()])
        assert isinstance(ei.value.__cause__, sqlite3.Error)
        with pytest.raises(AppError):
            await store.commit([BoomOp()])
        await store.close()

    run(main())


def test_worker_survives_metrics_failure(db):
    """用户 Metrics 实现抛错不得杀死存储线程或让 commit 悬挂。"""

    class BadMetrics:
        def count(self, *args, **kwargs):
            raise RuntimeError("metrics broken")

        def observe(self, *args, **kwargs):
            raise RuntimeError("metrics broken")

    class Boom:
        def apply(self, conn, ctx):
            raise RuntimeError("boom")

    async def main():
        store = Store(db, batch_interval_ms=10, metrics=BadMetrics())
        with pytest.raises(RuntimeError):
            await store.commit([Boom()])
        await store.commit([AppendEventOp("s", "k", 1)], Durability.FULL)  # 写线程仍存活
        await store.close()

    run(main())


def test_series_ensure_op(db):
    """SeriesEnsureOp get-or-create：重复调用返回同一 id。"""
    async def main():
        store = Store(db)
        r1 = await store.commit([SeriesEnsureOp("gw1/dev1/temp")], Durability.FULL)
        sid = r1.results[0]
        r2 = await store.commit([SeriesEnsureOp("gw1/dev1/temp", {"unit": "C"})], Durability.FULL)
        assert r2.results[0] == sid
        rows = await store.read("SELECT key FROM series WHERE id=?", (sid,))
        assert rows == [("gw1/dev1/temp",)]
        await store.close()

    run(main())


# ----------------------------------------------------------------------
# FULL 插队与超时
# ----------------------------------------------------------------------
def test_store_full_commit_bypasses_batch_window(db):
    async def main():
        store = Store(db, batch_interval_ms=60_000)  # 窗口极长，只有 FULL 能立刻完成
        t0 = time.perf_counter()
        await store.commit([AppendEventOp("s", "k", {"a": 1})], Durability.FULL)
        elapsed = time.perf_counter() - t0
        assert elapsed < 2.0
        rows = await store.read("SELECT count(*) FROM event")
        assert rows[0][0] == 1
        await store.close()

    run(main())


def test_store_full_commit_swallows_pending_normal_batch(db):
    """FULL 到达后，队列中已有的 NORMAL 批次与它合并成一次 FULL 提交。"""
    from sluice.ops import AppendEventOp as A

    async def main():
        store = Store(db, batch_interval_ms=60_000)
        metrics = InMemoryMetrics()
        store.metrics = metrics
        # NORMAL 先入队（窗口很长，不会自己提交）
        task = asyncio.create_task(store.commit([A("s", "n", 1)], Durability.NORMAL))
        await asyncio.sleep(0.05)
        assert not task.done()
        # FULL 立刻插队
        await store.commit([A("s", "f", 2)], Durability.FULL)
        await asyncio.wait_for(task, timeout=2)
        rows = await store.read("SELECT count(*) FROM event")
        assert rows[0][0] == 2
        await store.close()

    run(main())


def test_store_full_timeout_result_unknown(db):
    """FULL 超时抛 SluiceTimeout（结果未知语义），op 稍后仍会实际提交。"""

    class Sleeper:
        def __init__(self, seconds):
            self.seconds = seconds

        def apply(self, conn, ctx):
            time.sleep(self.seconds)
            return None

    async def main():
        metrics = InMemoryMetrics()
        store = Store(db, full_timeout_ms=20, batch_interval_ms=60_000, metrics=metrics)
        assert store.offer([Sleeper(0.3)])  # 占住存储线程，让 FULL 无法及时确认
        with pytest.raises(SluiceTimeout):
            await store.commit([AppendEventOp("s", "f", 1)], Durability.FULL)
        assert metrics.get_count("store.full_timeout") == 1
        await asyncio.sleep(0.5)  # 等存储线程把合并批真正提交
        rows = await store.read("SELECT count(*) FROM event")
        assert rows[0][0] == 1
        await store.close()

    run(main())


def test_full_timeout_adaptive(db):
    """Q7 标定自动化：full_timeout 默认自适应（慢设备实测抬升阈值，不误报）；显式传参钉死。"""

    class Sleeper:
        def __init__(self, seconds):
            self.seconds = seconds

        def apply(self, conn, ctx):
            time.sleep(self.seconds)
            return None

    async def main():
        store = Store(db, batch_interval_ms=5, full_timeout_ms=None)  # 显式声明自适应（conftest 默认钉 5s）
        assert store.full_timeout_effective_s == 0.05  # 起步 = 设计暂定值
        for _ in range(10):  # 制造慢 FULL 样本（0.12s ≫ 50ms 起步阈值）
            store.offer([Sleeper(0.12)], Durability.FULL)
            await asyncio.sleep(0.03)
        while store._queued_ops:
            await asyncio.sleep(0.05)  # 等 worker 全部实测完毕
        assert store.full_timeout_effective_s > 0.3  # 阈值随实测 p99 抬升
        await store.commit([Sleeper(0.12)], Durability.FULL)  # 慢提交不再误报超时
        await store.close()

        # 钉死模式：显式传参保持原语义（50ms 阈值下慢提交超时）
        store2 = Store(db + "2", full_timeout_ms=50)
        assert store2.full_timeout_effective_s == 0.05
        with pytest.raises(SluiceTimeout):
            await store2.commit([Sleeper(0.12)], Durability.FULL)
        store2.close_sync()

    run(main())


def test_run_in_store_sync_timeout(db):
    """run_in_store_sync 超时必须抛 TimeoutError，不得静默返回 None。"""

    class Sleeper:
        def apply(self, conn, ctx):
            time.sleep(0.4)
            return None

    store = Store(db, batch_interval_ms=60_000)
    store.offer([Sleeper()], Durability.FULL)  # 占住存储线程
    with pytest.raises(TimeoutError):
        store.run_in_store_sync(lambda conn: 1, timeout=0.1)
    store.close_sync()


# ----------------------------------------------------------------------
# 任务片队列（遥测优先 / 有界 / FULL 优先）
# ----------------------------------------------------------------------
def test_task_queue_yields_to_telemetry(db):
    """任务片让位遥测：遥测在队时任务不执行，遥测清空后才运行。"""
    async def main():
        store = Store(db, batch_interval_ms=10_000)
        store.offer([SampleOp(1, int(time.time() * 1000), 1.0)])  # 占住遥测队列
        task = asyncio.create_task(store.run_in_store(lambda conn: "task-done"))
        await asyncio.sleep(0.15)
        assert not task.done()  # 遥测在队：任务被让位
        await store.commit([AppendEventOp("s", "k", 1)], Durability.FULL)  # 清空遥测队列
        assert await asyncio.wait_for(task, 2) == "task-done"
        await store.close()

    run(main())


def test_task_queue_bounded(db):
    """任务片队列独立有界：满时抛 StoreBusy，不占遥测预算。"""
    async def main():
        store = Store(db, batch_interval_ms=60_000, max_queued_tasks=1)
        store.offer([SampleOp(1, int(time.time() * 1000), 1.0)])  # 遥测占住存储线程（窗口 60s）
        t1 = asyncio.create_task(store.run_in_store(lambda conn: 1))  # 占满任务队列 1/1
        await asyncio.sleep(0.05)
        with pytest.raises(StoreBusy):
            await store.run_in_store(lambda conn: 2)
        await store.close()  # 关闭前排空两条队列，t1 正常完成
        assert await asyncio.wait_for(t1, 2) == 1

    run(main())


def test_full_pending_blocks_task_take(db):
    """_collect 重入时队列中已有 FULL：任务片让位，FULL 延迟不得被任务事务拉长。"""

    class Sleeper:
        def __init__(self, seconds):
            self.seconds = seconds

        def apply(self, conn, ctx):
            time.sleep(self.seconds)
            return None

    async def main():
        store = Store(db, batch_interval_ms=5, batch_max_ops=1, full_timeout_ms=5000)
        store.offer(
            [
                SampleOp(1, int(time.time() * 1000), 1.0),
                SampleOp(1, int(time.time() * 1000) + 1, 1.0),
                SampleOp(1, int(time.time() * 1000) + 2, 1.0),
                Sleeper(0.3),  # 第 4 批：长事务，制造批间间隙
            ]
        )
        t1 = asyncio.create_task(store.run_in_store(lambda conn: time.sleep(0.3) or "task"))
        await asyncio.sleep(0.1)  # 前 3 批完成，公平计数达 4，第 4 批长事务执行中
        t0 = time.perf_counter()
        await store.commit([AppendEventOp("s", "k", 1)], Durability.FULL)  # FULL 在间隙入队
        elapsed = (time.perf_counter() - t0) * 1000
        # 判据用「顺序」而非时长：FULL 完成时任务片必须还没执行（无守卫时任务先跑 0.3s，
        # FULL 会拖到 ~500ms 后）；FULL 先等在途 Sleeper 事务（~200ms）属设计语义
        assert not t1.done(), "FULL 完成前任务片不应已被执行（FULL 被任务事务拉长）"
        assert elapsed < 450
        assert await asyncio.wait_for(t1, 3) == "task"
        await store.close()

    run(main())


# ----------------------------------------------------------------------
# 读路径
# ----------------------------------------------------------------------
def test_read_sync_forbidden_in_event_loop(db):
    async def main():
        store = Store(db)
        with pytest.raises(RuntimeError):
            store.read_sync("SELECT 1")
        await store.close()

    run(main())


def test_read_pool_works_from_other_thread(db):
    async def main():
        store = Store(db)
        await store.commit([AppendEventOp("s", "k", 1)], Durability.FULL)
        box = {}

        def worker():
            box["rows"] = store.read_sync("SELECT count(*) FROM event")

        t = threading.Thread(target=worker)
        t.start()
        t.join()
        assert box["rows"][0][0] == 1
        await store.close()

    run(main())


def test_readpool_close_actually_closes_conns(db):
    """close 后所有连接确定性关闭（check_same_thread=False 允许调用方线程统一关闭）（P2-7）。"""
    from sluice.readpool import ReadPool

    pool = ReadPool(db, size=2)
    pool.query("SELECT 1")  # 调用方线程连接
    assert pool.submit(lambda conn: 7).result() == 7  # 池工作线程连接
    with pool._conns_lock:
        entries = list(pool._conns)
    assert len(entries) >= 2
    pool.close()
    for entry in entries:
        with pytest.raises(sqlite3.Error):
            entry.conn.execute("SELECT 1")  # 已确定性关闭，无泄漏
    with pytest.raises(StoreClosed):
        pool.query("SELECT 1")  # 池已关闭


def test_readpool_closed_does_not_recreate_db_file(db):
    """close 后直连 ReadPool 查询：拒绝且不得在磁盘上重建空库文件（P3-2）。"""
    import os

    from sluice.readpool import ReadPool

    pool = ReadPool(db, size=1)
    pool.query("SELECT 1")
    pool.close()
    os.remove(db)
    with pytest.raises(StoreClosed):
        pool.query("SELECT 1")  # _entry 先于 connect 检查 _closed
    assert not os.path.exists(db)  # 空库文件未重建


def test_read_sync_concurrent_close_no_crash_no_leak(db):
    """read_sync 并发 close()：无段错误、无残留连接（P0 回归——段错误是进程级的，只能断言存活与收口）。"""
    async def main():
        store = Store(db, read_pool_size=2)
        await store.commit([AppendEventOp("s", "k", 1)], Durability.FULL)
        pool = store.read_pool()
        stop = threading.Event()
        errors: list[str] = []
        queries = 0

        def hammer():
            nonlocal queries
            while not stop.is_set():
                try:
                    store.read_sync("SELECT 1")
                    queries += 1
                except Exception as exc:  # noqa: BLE001 - 关闭竞态窗口只允许关闭类异常
                    errors.append(type(exc).__name__)

        threads = [threading.Thread(target=hammer) for _ in range(4)]
        for t in threads:
            t.start()
        await asyncio.sleep(0.3)  # 并发查询与 close 竞争
        await store.close()  # 必须无段错误（走到这里即进程存活）
        stop.set()
        for t in threads:
            t.join(timeout=2)
        assert not any(t.is_alive() for t in threads)
        # 收口检查：无关闭后新登记的连接（登记竞态会在此留残留）
        with pool._conns_lock:
            assert pool._conns == []
        # 竞态窗口内的失败只允许 StoreClosed（统一异常类型；绝不出现 sqlite3.Error）
        assert set(errors) <= {"StoreClosed"}
        assert queries > 0

    run(main())


def test_single_conn_degraded_mode(monkeypatch, db):
    """旧 SQLite + allow_old_sqlite：仅存储线程持有连接，读经存储线程排队（design §11-Q6）。"""
    import sqlite3 as _sqlite3

    async def main():
        monkeypatch.setattr(_sqlite3, "sqlite_version", "3.51.2")
        store = Store(db, allow_old_sqlite=True)
        assert store.single_conn_mode is True
        with pytest.raises(StoreClosed):
            store.read_pool()
        await store.commit([KvSetOp("ns", "k", "v")], Durability.FULL)
        rows = await store.read("SELECT value FROM kv WHERE ns='ns' AND key='k'")
        assert rows == [("v",)]

        box = {}

        def worker():
            try:
                store.read_sync("SELECT 1")
            except Exception as exc:  # noqa: BLE001
                box["error"] = exc

        t = threading.Thread(target=worker)
        t.start()
        t.join()
        assert isinstance(box["error"], StoreClosed)
        await store.close()

    run(main())


def test_read_samples_requires_range_and_routes_days(db):
    """按天分表查询契约：必须带日期范围；跨天 UNION ALL 按 ts 排序（design §5.2）。"""
    from sluice._util import DAY_MS

    async def main():
        store = Store(db)
        d0 = int(time.time() * 1000) // DAY_MS * DAY_MS
        await store.commit(
            [SampleOp(1, d0 + 1000, 1.0), SampleOp(1, d0 + DAY_MS + 1000, 2.0)],
            Durability.NORMAL,
        )
        rows = await store.read_samples([1], d0, d0 + 2 * DAY_MS)
        assert rows == [(1, d0 + 1000, 1.0), (1, d0 + DAY_MS + 1000, 2.0)]
        assert await store.read_samples(None, d0, d0 + 2 * DAY_MS) == rows
        assert await store.read_samples([], d0, d0 + DAY_MS) == []
        with pytest.raises(ValueError):
            await store.read_samples([1], d0 + DAY_MS, d0)
        await store.close()

    run(main())


def test_read_samples_chunked_wide_range(monkeypatch, db):
    """宽日期范围按 _SAMPLE_QUERY_CHUNK 分片查询，跨片结果仍按 ts 排序。"""
    import sluice.store as store_mod
    from sluice._util import DAY_MS

    async def main():
        monkeypatch.setattr(store_mod, "_SAMPLE_QUERY_CHUNK", 1)
        store = Store(db)
        d0 = int(time.time() * 1000) // DAY_MS * DAY_MS
        await store.commit(
            [
                SampleOp(1, d0 + 1000, 3.0),
                SampleOp(1, d0 + DAY_MS + 1000, 1.0),
                SampleOp(1, d0 + 2 * DAY_MS + 1000, 2.0),
            ],
            Durability.NORMAL,
        )
        rows = await store.read_samples([1], d0, d0 + 3 * DAY_MS)
        assert rows == [
            (1, d0 + 1000, 3.0),
            (1, d0 + DAY_MS + 1000, 1.0),
            (1, d0 + 2 * DAY_MS + 1000, 2.0),
        ]
        await store.close()

    run(main())


def test_read_samples_ids_chunked_under_param_budget(monkeypatch, db):
    """series_ids 纳入单条查询参数预算：预算缩小时 ids 自动分片，结果仍完整有序。

    缺陷背景：ids 曾整体追加到每片 UNION ALL，旧版 SQLite（变量上限 999）下
    单次 >599 个点位会超限报错。
    """
    import sluice.store as store_mod
    from sluice._util import DAY_MS

    async def main():
        monkeypatch.setattr(store_mod, "_QUERY_PARAM_LIMIT", 8)  # 迫使 ids_per_query=1，逐点分片
        store = Store(db)
        d0 = int(time.time() * 1000) // DAY_MS * DAY_MS
        ops = [SampleOp(sid, d0 + sid * 1000, float(sid)) for sid in range(1, 5)]
        await store.commit(ops, Durability.NORMAL)
        rows = await store.read_samples([1, 2, 3, 4], d0, d0 + DAY_MS)
        assert rows == [
            (1, d0 + 1000, 1.0),
            (2, d0 + 2000, 2.0),
            (3, d0 + 3000, 3.0),
            (4, d0 + 4000, 4.0),
        ]
        await store.close()

    run(main())


def test_read_sync_uses_pool_threads(db):
    """回归：read_sync 经池线程执行，瞬时线程反复调用不积累连接。

    缺陷背景：read_sync 曾用调用线程自己的 thread-local 连接（每线程一条，
    仅 close 清理），瞬时线程场景连接登记无上界。
    """
    import threading

    async def main():
        store = Store(db, read_pool_size=2)
        await store.commit([AppendEventOp("s", "k", 1)], Durability.FULL)
        results: list[list[tuple]] = []

        def worker():
            results.append(store.read_sync("SELECT count(*) FROM event"))

        threads = [threading.Thread(target=worker) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert results == [[(1,)]] * 6
        assert len(store.read_pool()._conns) == 2  # 连接数收敛为池大小
        await store.close()

    run(main())


# ----------------------------------------------------------------------
# checkpoint / fsync 策略
# ----------------------------------------------------------------------
def test_periodic_checkpoint_fires_when_idle(db):
    """空闲时也应按 checkpoint 周期触发（回归：曾因唤醒即重置计时导致永不触发）。"""
    async def main():
        metrics = InMemoryMetrics()
        store = Store(db, checkpoint_interval_s=0.2, metrics=metrics)
        await store.commit([SampleOp(1, int(time.time() * 1000), 1.0)])
        await asyncio.sleep(1.0)
        n = len(metrics.values("wal.checkpoint_us"))
        await store.close()
        assert n >= 2

    run(main())


def test_checkpoint_trigger_is_content_based(db):
    """checkpoint 触发按自上次以来的写入内容量，而非 WAL 文件高水位（防每批一次退化）。"""
    async def main():
        metrics = InMemoryMetrics()
        # 内容水位 1000B ≈ 21 ops；WAL 文件头部即 >1000B——
        # 旧实现（getsize 高水位）会在首次越阈后每批触发一次（25 次）
        store = Store(
            db,
            batch_interval_ms=10,
            checkpoint_wal_bytes=1000,
            checkpoint_interval_s=3600,
            metrics=metrics,
        )
        base = int(time.time() * 1000)
        for i in range(25):  # 25 ops ≈ 1200B → 越阈一次，之后计数清零不再触发
            await store.commit([SampleOp(1, base + i, float(i))], Durability.NORMAL)
        await asyncio.sleep(0.1)
        n = len(metrics.values("wal.checkpoint_us"))
        assert 1 <= n <= 3, f"checkpoint 触发 {n} 次（内容量口径应为 1~3 次）"
        await store.close()

    run(main())


def test_wal_fsync_watermark(db):
    """NORMAL 攒批越过 wal_fsync_bytes 水位后，批间间隙周期性 fsync 收口。"""
    async def main():
        metrics = InMemoryMetrics()
        store = Store(db, batch_interval_ms=10, wal_fsync_bytes=200, metrics=metrics)
        base = int(time.time() * 1000)
        for i in range(6):  # 6 ops ≈ 288B > 200B 水位
            await store.commit([SampleOp(1, base + i, float(i))], Durability.NORMAL)
        await asyncio.sleep(0.05)  # 等最后一次批间收口
        assert len(metrics.values("store.wal_fsync_us")) >= 1
        assert store.bytes_unflushed < 200  # 收口后水位重置
        await store.close()

    run(main())


def test_bytes_unflushed_window(db):
    """NORMAL 提交后 bytes_unflushed 可查（NORMAL 掉电丢失窗口量级，design §2）。"""
    async def main():
        store = Store(db, checkpoint_interval_s=3600)
        await store.commit([SampleOp(1, int(time.time() * 1000), 1.0)], Durability.NORMAL)
        assert store.bytes_unflushed >= 48
        await store.close()

    run(main())


def test_offer_counts_bytes_unflushed(db):
    """offer() 遥测路径同样计入 bytes_written / bytes_unflushed。"""
    async def main():
        store = Store(db, checkpoint_interval_s=3600, batch_interval_ms=10)
        store.offer([SampleOp(1, int(time.time() * 1000), 1.0)])
        await asyncio.sleep(0.2)  # 等批次刷盘
        assert store.bytes_unflushed >= 48
        await store.close()

    run(main())


def test_checkpoint_partial_backfill_not_counted_complete(db):
    """回归：PASSIVE checkpoint 被活跃读事务挡住时仅部分回填（busy=0 但 checkpointed<log），
    不得误判为「完整回填成功」而清零 bytes_unflushed / bytes_since_checkpoint。"""
    async def main():
        metrics = InMemoryMetrics()
        # checkpoint_wal_bytes=1 使存储线程每次批后检查点都触发（interval 极大避免时间触发）
        store = Store(
            db, checkpoint_interval_s=3600, checkpoint_wal_bytes=1, wal_fsync_bytes=0, metrics=metrics
        )
        base = int(time.time() * 1000)
        await store.commit([SampleOp(1, base + i, float(i)) for i in range(10)], Durability.NORMAL)
        await store.close()

        # 重开库，模拟一个持有旧快照的读事务，阻止新帧被 checkpoint 回填
        store = Store(
            db, checkpoint_interval_s=3600, checkpoint_wal_bytes=1, wal_fsync_bytes=0, metrics=metrics
        )
        reader = sqlite3.connect(db, isolation_level=None)
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM sqlite_master").fetchall()
        try:
            await store.commit(
                [SampleOp(1, base + 100 + i, float(i)) for i in range(20)], Durability.NORMAL
            )
            await asyncio.sleep(0.05)  # 等存储线程批后 checkpoint 完成
            assert store.bytes_unflushed > 0  # 部分回填：水位估计不得清零
            assert metrics.get_count("wal.checkpoint_blocked") >= 1
        finally:
            reader.close()
        await store.close()

    run(main())


# ----------------------------------------------------------------------
# 并发、生命周期与持久化
# ----------------------------------------------------------------------
def test_concurrent_commits_single_writer(db):
    async def main():
        store = Store(db)

        async def worker(start):
            for i in range(30):
                await store.commit([SampleOp(start, i, float(i))], Durability.NORMAL)

        await asyncio.gather(*(worker(s) for s in range(1, 6)))
        rows = await store.read("SELECT count(*) FROM sample_19700101")
        assert rows[0][0] == 150
        await store.close()

    run(main())


def test_close_is_idempotent(db):
    async def main():
        store = Store(db)
        await store.close()
        await store.close()
        assert True

    run(main())


def test_close_sync_idempotent(db):
    """close_sync 并发/重复调用直接返回，不二次 join（P3-8）。"""
    store = Store(db)
    store.close_sync()
    store.close_sync()
    store.close_sync()


def test_close_concurrent_wait(db):
    """并发 close()：后到者等待首调完成，返回时 _closed 必为 True 且读池已收口（新-3 + P4-2 窗口）。"""
    async def main():
        store = Store(db, read_pool_size=2)
        pool = store.read_pool()
        first = asyncio.create_task(store.close())
        await asyncio.sleep(0.05)  # 首调进入 join 等待
        t0 = time.perf_counter()
        await store.close()  # 后到者：等待而非立即返回
        assert store._closed is True  # 旧实现此处为 False（未关完即返回）
        assert store._pool is None and pool._closed is True  # 收尾窗口已过（P4-2）
        assert time.perf_counter() - t0 > 0  # 确有等待
        await first

    run(main())


def test_init_failure_releases_file(db):
    """初始化失败（user_version 过高）关闭写连接，db 文件可立即删除（新-6）。"""
    import os as _os

    import sqlite3 as _s3

    conn = _s3.connect(db)
    conn.execute("PRAGMA user_version=99")
    conn.close()
    with pytest.raises(RuntimeError, match="user_version"):
        Store(db)
    _os.remove(db)  # 修复前 WinError 32（文件被写连接占用）
    assert not _os.path.exists(db)


def test_offer_raises_when_closed(db):
    """已关闭时 offer 抛 StoreClosed，与队列满的 False 可区分（新-7）。"""
    store = Store(db)
    store.close_sync()
    with pytest.raises(StoreClosed):
        store.offer([SampleOp(1, int(time.time() * 1000), 1.0)])


def test_closed_store_rejects_empty_ops(db):
    """已关闭时 commit([])/offer([]) 同样抛 StoreClosed（关闭契约先于空操作短路）。"""
    async def main():
        store = Store(db)
        await store.close()
        with pytest.raises(StoreClosed):
            await store.commit([])
        with pytest.raises(StoreClosed):
            store.offer([])

    run(main())


def test_close_cancelled_still_closes_pool(db, monkeypatch):
    """close() 被取消：finally 仍收口读池并置 _closed，状态不残留半关闭（六-1）。

    注入慢 join 制造确定性的取消窗口（此前用 10 万行积压制造慢 join，
    但积压超出 max_queued_ops 被 offer 拒绝，取消窗口靠调度抖动，属用例缺陷）。
    """
    async def main():
        store = Store(db, read_pool_size=2)
        pool = store.read_pool()
        await store.read("SELECT 1")  # 建读连接
        monkeypatch.setattr(store._worker, "join", lambda timeout=None: time.sleep(0.3), raising=False)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(store.close(), 0.02)  # join 注入为 0.3s，必超时取消
        assert store._closed is True
        assert pool._closed is True  # 修复前 False（_pool.close 被取消跳过）
        with pool._conns_lock:
            entries = list(pool._conns)
        for entry in entries:
            with pytest.raises(sqlite3.Error):
                entry.conn.execute("SELECT 1")  # 读连接已确定性关闭
        await asyncio.wait_for(store.close(), 2)  # 二次调用安全返回

    run(main())


def test_close_pool_failure_does_not_stall_waiters(db, monkeypatch):
    """ReadPool.close 意外抛错：_closed 仍先置位，等待者不被轮询卡死（P4-2 纯防御）。"""
    from sluice.readpool import ReadPool

    async def main():
        store = Store(db, read_pool_size=1)
        await store.read("SELECT 1")  # 建读连接
        orig = ReadPool.close

        def boom(self):
            orig(self)
            raise RuntimeError("pool close boom")

        monkeypatch.setattr(ReadPool, "close", boom)
        with pytest.raises(RuntimeError, match="pool close boom"):
            await store.close()
        assert store._closed is True  # 修复前 False → 后续 close 卡轮询
        await asyncio.wait_for(store.close(), 0.5)  # 二次调用立即返回，不卡 0.6s

    run(main())


def test_checkpoint_defers_when_full_pending(db):
    """FULL 等待时 checkpoint 让位；超过让位上限（4×内容 / max(3×间隔,1s)）则照常执行防饿死。"""
    from sluice import InMemoryMetrics

    metrics = InMemoryMetrics()
    store = Store(
        db,
        metrics=metrics,
        checkpoint_interval_s=0.0,  # 间隔阈值恒满足
        checkpoint_wal_bytes=1,  # 内容阈值恒满足
        wal_fsync_bytes=1 << 30,  # 关闭水位 fsync，排除干扰
    )

    def probe(fn):
        """在 worker 上下文运行探针，验证 _maybe_checkpoint 的分支走向。

        两个约束使真实执行在探针内不可行：run_in_store 任务持有写事务（真实 PASSIVE
        会报 table is locked——生产路径在批间隙执行，无此问题）；sqlite3.Connection
        不可拦截。故临时置空 _conn：守卫判定先于 conn 检查，让位分支以
        ``wal.checkpoint_deferred`` 计数器区分（真实执行+清零由 checkpoint 触发回归覆盖）。
        """
        def wrapped(_conn):
            real_conn = store._conn
            store._conn = None
            try:
                return fn()
            finally:
                store._conn = real_conn
                store._full_pendings = 0  # 探针是模拟：必须还原，否则 _collect 的任务抽取条件被破坏

        return store.run_in_store_sync(wrapped)

    # 有 FULL 等待且未超上限 → 让位（阈值未清零、计数 +1，checkpoint 未执行）
    def probe_defer():
        store._bytes_since_checkpoint = 1  # 满足内容阈值
        store._full_pendings = 1
        store._maybe_checkpoint()
        return store._bytes_since_checkpoint

    assert probe(probe_defer) == 1
    assert metrics.counters["wal.checkpoint_deferred"] == 1

    # 超上限 → 即使有 FULL 等待也走执行分支（未再让位；真实执行+清零由触发回归覆盖）
    def probe_starvation():
        store._bytes_since_checkpoint = store.checkpoint_wal_bytes * 4 + 1  # 超让位上限
        store._full_pendings = 1
        store._maybe_checkpoint()
        return store._bytes_since_checkpoint

    assert probe(probe_starvation) == 5  # conn 置空使执行不可达，阈值未动
    assert metrics.counters["wal.checkpoint_deferred"] == 1  # 未再让位 → 执行分支

    # 无 FULL 等待 → 正常执行分支
    def probe_normal():
        store._bytes_since_checkpoint = 1
        store._maybe_checkpoint()
        return store._bytes_since_checkpoint

    assert probe(probe_normal) == 1
    assert metrics.counters["wal.checkpoint_deferred"] == 1
    store.close_sync()


def test_store_open_existing_db_preserves_data(db):
    async def main():
        store = Store(db)
        await store.commit([KvSetOp("ns", "k", "v")], Durability.FULL)
        await store.close()

        store2 = Store(db)
        rows = await store2.read("SELECT value FROM kv WHERE ns='ns' AND key='k'")
        assert rows == [("v",)]
        await store2.close()

    run(main())


def test_data_survives_reopen(db):
    async def main():
        store = Store(db)
        await store.commit([SampleOp(1, 1_700_000_000_000, 1.0)], Durability.FULL)
        await store.commit([KvSetOp("ns", "k", "v")], Durability.FULL)
        await store.close()

        store2 = Store(db)
        assert await store2.read("SELECT value FROM sample_20231114") == [(1.0,)]
        kv2 = Kv(store2)
        assert await kv2.reload() == 1
        assert kv2.get("ns", "k") == "v"
        await store2.close()

    run(main())


def test_normal_batch_intact_after_restart(db):
    """正常关闭后重开：NORMAL 批次整批留存（整批原子性在SQLite事务层保证；
    真实掉电/崩溃注入尚未搭建，见 README「已知边界」）。"""
    async def main():
        store = Store(db, batch_interval_ms=10, checkpoint_interval_s=3600)
        now = int(time.time() * 1000)
        batch = [SampleOp(1, now + i, float(i)) for i in range(50)]
        await store.commit(batch, Durability.NORMAL)
        # 关闭前把 WAL 保留下来：直接用底层连接关闭而不做 TRUNCATE checkpoint 不易控制，
        # 这里改为直接检查关闭后重开的数据完整性（整批 50 条齐全）。
        await store.close()

        store2 = Store(db)
        rows = await store2.read("SELECT count(*) FROM sqlite_master WHERE name LIKE 'sample_%'")
        assert rows[0][0] >= 1
        names = [r[0] for r in await store2.read("SELECT name FROM sqlite_master WHERE name LIKE 'sample_%'")]
        day_tables = [n for n in names if len(n) == 15]
        total = 0
        for n in day_tables:
            cnt = await store2.read(f"SELECT count(*) FROM {n}")
            total += cnt[0][0]
        assert total == 50
        await store2.close()

    run(main())


def test_sustained_write_throughput(db):
    """稳态写入：2000 点规模下持续写入，不应出现提交失败或明显卡顿。"""
    async def main():
        store = Store(db, batch_interval_ms=50, batch_max_ops=500)
        metrics = InMemoryMetrics()
        store.metrics = metrics
        now = int(time.time() * 1000)
        n_series = 200
        n_rows = 4000
        for i in range(n_rows):
            sid = i % n_series
            ok = store.offer([SampleOp(sid, now + i, float(i))])
            assert ok
        t0 = time.perf_counter()
        # 等队列排空
        while True:
            depth = store._queued_ops
            if depth == 0:
                break
            await asyncio.sleep(0.01)
            if time.perf_counter() - t0 > 10:
                break
        elapsed = time.perf_counter() - t0
        rows = await store.read("SELECT count(*) FROM sqlite_master WHERE name LIKE 'sample_%'")
        assert rows[0][0] >= 1
        assert metrics.get_count("store.commit_fail") == 0
        await store.close()
        assert elapsed < 10

    run(main())


def test_explain_query_plan_kv_expire_uses_index(db):
    async def main():
        store = Store(db)
        rows = await store.read(
            "EXPLAIN QUERY PLAN DELETE FROM kv WHERE expire_at IS NOT NULL AND expire_at <= 0"
        )
        joined = " ".join(str(r) for r in rows)
        assert "idx_kv_expire" in joined
        await store.close()

    run(main())


def test_sqlite_version_gate(monkeypatch, db):
    from sluice import SqliteVersionError, compat

    assert compat.is_wal_reset_safe("3.51.3") is True
    assert compat.is_wal_reset_safe("3.51.2") is False
    assert compat.is_wal_reset_safe("3.44.6") is True
    assert compat.is_wal_reset_safe("3.44.5") is False
    assert compat.is_wal_reset_safe("3.50.7") is True
    assert compat.is_wal_reset_safe("3.50.6") is False
    # 3.52.0 发布早于修复且被官方撤回，整支 3.52 判为不安全（版本号却 ≥ 3.51.3）
    assert compat.is_wal_reset_safe("3.52.0") is False
    assert compat.is_wal_reset_safe("3.52.1") is False
    assert compat.is_wal_reset_safe("3.53.0") is True
    assert compat.is_wal_reset_safe("3.44.7") is True
    assert compat.is_wal_reset_safe("3.50.8") is True

    import sqlite3 as _sqlite3

    monkeypatch.setattr(_sqlite3, "sqlite_version", "3.51.2")
    with pytest.raises(SqliteVersionError):
        Store(db)

    # 显式允许降级时能打开，且自检结论被记住
    store = Store(db, allow_old_sqlite=True)
    store.close_sync()


def test_store_init_failure_reaps_worker(db):
    """回归：ReadPool 构造失败（如 read_pool_size 非法）时写线程与连接须收口，不得泄漏。"""
    before = threading.active_count()
    with pytest.raises(ValueError):
        Store(db, read_pool_size=0)
    # 写线程在构造失败路径已 join 收口（无残留 sluice-store 线程）
    assert threading.active_count() <= before
    # 连接已释放：同路径可重新建库并正常读写
    store = Store(db)
    store.close_sync()


# ----------------------------------------------------------------------
# 关闭与迁移收尾（review 修复回归）
# ----------------------------------------------------------------------
def test_close_worker_timeout_metric(db):
    """写线程未在 join 窗口内退出时计量 close_worker_timeout；close 不因此阻塞收尾。"""
    async def main():
        metrics = InMemoryMetrics()
        store = Store(db, metrics=metrics)
        worker_task = asyncio.create_task(
            store.run_in_store(lambda conn: time.sleep(0.5))  # 占住写线程，制造 join 超时窗口
        )
        await asyncio.sleep(0.05)  # 等任务片在写线程上开跑
        store._worker.join = lambda timeout=None: time.sleep(0.05)  # 模拟 join 提前超时返回
        await store.close()
        assert metrics.get_count("store.close_worker_timeout") == 1
        await worker_task  # 写线程收尾后结果仍正常回投

    run(main())


def test_migrate_backup_pruned_to_recent(db):
    """迁移成功后仅保留最近 3 份自产 .pre-migrate-*.bak，更早的备份被清理。"""
    import os
    import sqlite3 as sq3
    from pathlib import Path

    async def main():
        now = int(time.time() * 1000)
        stale = {f"{Path(db).name}.pre-migrate-{now - 100_000 + i}.bak" for i in range(4)}
        for name in stale:
            Path(Path(db).parent / name).write_text("stale")
        # 用户同前缀手工文件：非时间戳命名，不得被识别为库自产备份而清理
        decoy = f"{Path(db).name}.pre-migrate-notes.bak"
        Path(Path(db).parent / decoy).write_text("manual")
        # 手工构造 v1 旧库触发迁移
        v1 = sq3.connect(db)
        v1.execute(
            "CREATE TABLE outbox(id INTEGER PRIMARY KEY, topic TEXT NOT NULL, payload,"
            " state INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,"
            " next_at INTEGER, created_at INTEGER NOT NULL)"
        )
        v1.execute("PRAGMA user_version=1")
        v1.commit()
        v1.close()

        store = Store(db)
        parent = str(Path(db).parent)
        prefix = Path(db).name + ".pre-migrate-"
        backups = sorted(
            n
            for n in os.listdir(parent)
            if n.startswith(prefix) and n.endswith(".bak") and n[len(prefix):-4].isdigit()
        )
        assert len(backups) == 3
        assert backups[-1] not in stale  # 最新一份是本次迁移产生的备份
        assert decoy in set(os.listdir(parent))  # 手工文件未被清理
        await store.close()

    run(main())


def test_migrate_backup_unknown_disk_free_proceeds(db, monkeypatch):
    """磁盘 stat 失败（剩余空间未知）时迁移放行并计量 store.disk_free_unknown，不误伤升级。"""
    import sqlite3 as sq3
    import sluice.store as store_mod

    async def main():
        v1 = sq3.connect(db)
        v1.execute(
            "CREATE TABLE outbox(id INTEGER PRIMARY KEY, topic TEXT NOT NULL, payload,"
            " state INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,"
            " next_at INTEGER, created_at INTEGER NOT NULL)"
        )
        v1.execute("PRAGMA user_version=1")
        v1.commit()
        v1.close()

        def boom(path):
            raise OSError("stat failed")

        monkeypatch.setattr(store_mod.shutil, "disk_usage", boom)
        metrics = InMemoryMetrics()
        store = Store(db, metrics=metrics)
        assert metrics.get_count("store.disk_free_unknown") == 1
        names = {r[1] for r in await store.read("PRAGMA table_info(outbox)")}
        assert "last_error" in names  # 迁移正常完成
        await store.close()

    run(main())
