"""Tasks 测试：drop_expired / rollup 链路与续跑 / kv_sweep / dlq_prune。"""

from __future__ import annotations

import asyncio
import time

import pytest

from conftest import run
from sluice import Durability, DurableLog, Kv, MISSING, Retention, Store, Tasks
from sluice.ops import SampleOp


def test_tasks_drop_expired_and_rollup(db):
    async def main():
        store = Store(db, retention=Retention(raw_days=1, keep_1m_days=30, keep_5m_days=180))
        tasks = Tasks(store)
        old_ts = 1_600_000_000_000  # 2020 年
        await store.commit([SampleOp(1, old_ts, 10.0)], Durability.NORMAL)
        today = int(time.time() * 1000)
        await store.commit([SampleOp(1, today, 20.0)], Durability.NORMAL)

        out = await tasks.drop_expired()
        assert out["raw"] >= 1
        # 旧按天表被 DROP
        rows = await store.read("SELECT count(*) FROM sqlite_master WHERE name='sample_20200913'")
        assert rows[0][0] == 0

        # rollup_1m：两个样本对齐到已沉降的完整分钟桶内（裸 today-120s 会在
        # now % 60000 >= 59000 时跨桶，产出两行导致断言 flake）
        minute = int(time.time() * 1000) // 60_000 * 60_000
        base = minute - 2 * 60_000
        await store.commit([SampleOp(2, base + 1_000, 1.0), SampleOp(2, base + 2_000, 3.0)], Durability.NORMAL)
        await tasks.rollup_1m()
        rows = await store.read("SELECT value FROM sample_1m WHERE series_id=2 ORDER BY ts")
        assert rows and rows[0][0] == pytest.approx(2.0)
        await store.close()

    run(main())


def test_tasks_kv_sweep(db):
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "k", 1, ttl_ms=50)
        await asyncio.sleep(0.08)
        tasks = Tasks(store)
        n = await tasks.kv_sweep()
        assert n == 1
        rows = await store.read("SELECT count(*) FROM kv")
        assert rows[0][0] == 0
        await store.close()

    run(main())


def test_tasks_dlq_prune(db):
    async def main():
        store = Store(db)
        log = DurableLog(store)
        await log.append("bad", "k", None)
        await log.consume("bad", "c", lambda ev: 1 / 0, max_attempts=1)
        tasks = Tasks(store)
        # 刚生成的死信不应被清理
        assert await tasks.dlq_prune(older_than_days=30) == 0
        await store.close()

    run(main())


def test_tasks_run_dispatch(db):
    async def main():
        store = Store(db)
        tasks = Tasks(store)
        await tasks.run("kv_sweep")
        with pytest.raises(ValueError):
            await tasks.run("nope")
        await store.close()

    run(main())


def test_rollup_sharding_is_resumable(db):
    """rollup 每次只处理有限桶数，多次调用后结果完整且不重复。"""
    import time as _t

    async def main():
        store = Store(db, retention=Retention(raw_days=10))
        tasks = Tasks(store)
        base = (int(_t.time() * 1000) // 60_000 - 30) * 60_000
        ops = []
        for i in range(10):
            ops.append(SampleOp(7, base + i * 60_000, float(i)))
        await store.commit(ops, Durability.NORMAL)

        total = 0
        for _ in range(20):
            n = await tasks.rollup_1m(max_buckets=3)
            total += n
            if n == 0:
                break
        assert total == 10
        rows = await store.read("SELECT count(*), min(value), max(value) FROM sample_1m WHERE series_id=7")
        assert rows[0][0] == 10 and rows[0][1] == 0.0 and rows[0][2] == 9.0
        # 再次执行不应重复写入
        assert await tasks.rollup_1m() == 0
        await store.close()

    run(main())


def test_rollup_averages_within_bucket(db):
    async def main():
        store = Store(db)
        tasks = Tasks(store)
        import time as _t

        minute = int(_t.time() * 1000) // 60_000 * 60_000
        base = minute - 5 * 60_000
        await store.commit(
            [SampleOp(1, base + 1_000, 1.0), SampleOp(1, base + 2_000, 3.0)], Durability.NORMAL
        )
        await tasks.rollup_1m()
        rows = await store.read("SELECT value FROM sample_1m WHERE series_id=1")
        assert rows == [(pytest.approx(2.0),)]
        await store.close()

    run(main())


def test_tasks_drop_expired_only_drops_old_tables(db):
    async def main():
        from sluice._util import DAY_MS, day_key

        store = Store(db, retention=Retention(raw_days=3))
        tasks = Tasks(store)
        now = int(time.time() * 1000)
        ops = [SampleOp(1, now - 10 * DAY_MS, 1.0), SampleOp(1, now - 1 * DAY_MS, 2.0)]
        await store.commit(ops, Durability.NORMAL)
        old_table = f"sample_{day_key(now - 10 * DAY_MS)}"
        new_table = f"sample_{day_key(now - 1 * DAY_MS)}"
        out = await tasks.drop_expired()
        assert out["raw"] == 1
        names = {r[0] for r in await store.read("SELECT name FROM sqlite_master WHERE type='table'")}
        assert old_table not in names and new_table in names
        await store.close()

    run(main())


def test_kv_sweep_only_deletes_expired(db):
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "keep", 1)
        await kv.set("ns", "gone", 2, ttl_ms=30)
        await asyncio.sleep(0.05)
        n = await Tasks(store).kv_sweep()
        assert n == 1
        rows = await store.read("SELECT key FROM kv")
        assert rows == [("keep",)]
        await store.close()

    run(main())


def test_rollup_5m_1h_chain(db):
    """1m → 5m → 1h 降采样链路贯通。"""
    async def main():
        store = Store(db)
        tasks = Tasks(store)
        hour = int(time.time() * 1000) // 3_600_000 * 3_600_000
        base = hour - 2 * 3_600_000  # 两个完整小时之前（1h rollup 留一个桶沉降期，最近完整小时下轮才聚合）
        await store.commit(
            [SampleOp(1, base + 60_000, 1.0), SampleOp(1, base + 360_000, 3.0)],
            Durability.NORMAL,
        )
        await tasks.rollup_1m()
        await tasks.rollup_5m()
        await tasks.rollup_1h()
        rows5 = await store.read("SELECT value FROM sample_5m WHERE series_id=1 ORDER BY ts")
        assert rows5 == [(pytest.approx(1.0),), (pytest.approx(3.0),)]
        rows1h = await store.read("SELECT value FROM sample_1h WHERE series_id=1")
        assert rows1h == [(pytest.approx(2.0),)]
        await store.close()

    run(main())


def test_dlq_prune_actually_removes(db):
    """dlq_prune 真实清理超过保留期的死信。"""
    from sluice._util import DAY_MS

    async def main():
        store = Store(db)
        log = DurableLog(store)
        await log.append("bad", "k", None)
        await log.consume("bad", "c", lambda ev: 1 / 0, max_attempts=1)
        old = int(time.time() * 1000) - 40 * DAY_MS
        await store.run_in_store(lambda conn: conn.execute("UPDATE dlq SET created_at=?", (old,)))
        assert await Tasks(store).dlq_prune(older_than_days=30) == 1
        assert await log.dlq("c") == []
        await store.close()

    run(main())


def test_kv_sweep_cleans_mirror(db):
    """kv_sweep 同事务通知镜像：过期键的内存条目被移除且订阅者收到删除事件。"""
    from sluice import _util

    async def main():
        store = Store(db)
        kv = Kv(store)
        seen = []
        kv.on_change(lambda c: seen.append(c))
        await kv.set("ns", "k", 1, ttl_ms=2000)
        assert kv.get("ns", "k") == 1
        assert kv.stats()["items"] == 1
        # 虚拟时钟代替 sleep：偏移量必须大于 TTL（保证跨过 expire_at），
        # TTL 本身要远大于真实提交延迟（存活断言不受 CI fsync 抖动影响）
        _util.set_clock_offset_ms(3000)
        try:
            assert kv.get("ns", "k", MISSING) is MISSING  # 惰性过期
            assert await Tasks(store).kv_sweep() == 1
            await asyncio.sleep(0.02)  # 等通知回投事件循环
            assert kv.stats()["items"] == 0  # 镜像条目已被清除（不再无界增长）
            assert any(c.deleted for c in seen)
        finally:
            _util.set_clock_offset_ms(0)
        await store.close()

    run(main())


def test_event_prune_respects_consumer_offsets(db):
    """event_prune 只删「全部消费者都已确认」的事件；无消费者的 stream 不动。"""
    from sluice.ops import AdvanceOffsetOp

    async def main():
        store = Store(db)
        log = DurableLog(store)
        # s1：3 条，c1 全消费（位点 4），c2 停在位点 2 → 删除线 = min(4,2) = 2，删 seq<2 共 1 条
        for i in range(3):
            await log.append("s1", "k", i)
        await log.consume("s1", "c1", lambda ev: None)
        await store.commit([AdvanceOffsetOp("c2", "s1", 2)], Durability.FULL)
        # s2：2 条，无消费者 → 一律不删
        await log.append("s2", "k", 0)
        await log.append("s2", "k", 1)
        # s3：2 条，c3 全消费（位点 3）→ 全删
        await log.append("s3", "k", 0)
        await log.append("s3", "k", 1)
        await log.consume("s3", "c3", lambda ev: None)

        deleted = await Tasks(store).event_prune()
        assert deleted == 3
        rows = await store.read("SELECT stream, count(*) FROM event GROUP BY stream ORDER BY stream")
        assert rows == [("s1", 2), ("s2", 2)]
        await store.close()

    run(main())


def test_event_prune_sharding_resumable(db):
    """event_prune 按 stream 字典序分片：多次调用可续跑，整轮扫完自动清水位。"""
    async def main():
        store = Store(db)
        log = DurableLog(store)
        tasks = Tasks(store)
        for n in range(5):
            stream = f"st{n}"
            await log.append(stream, "k", n)
            await log.consume(stream, "c", lambda ev: None)

        total = 0
        for _ in range(10):
            n = await tasks.event_prune(max_streams_per_call=2)
            total += n
            if n == 0:
                break
        assert total == 5
        rows = await store.read("SELECT count(*) FROM event")
        assert rows[0][0] == 0
        await store.close()

    run(main())


def test_event_prune_stalled_stream_and_watermark(db):
    """位点停滞的 stream（next_seq=1）不删；分片预算恰好用尽时水位推进到本批末尾。"""
    from sluice.ops import AdvanceOffsetOp

    async def main():
        store = Store(db)
        log = DurableLog(store)
        tasks = Tasks(store)
        # sa：2 条，消费者位点停在 1（一条未消费）→ 删除线 1，不删
        await log.append("sa", "k", 0)
        await log.append("sa", "k", 1)
        await store.commit([AdvanceOffsetOp("c", "sa", 1)], Durability.FULL)
        # sb：2 条，全消费 → 全删
        await log.append("sb", "k", 0)
        await log.append("sb", "k", 1)
        await log.consume("sb", "c2", lambda ev: None)

        deleted = await tasks.event_prune(max_streams_per_call=2)
        assert deleted == 2
        rows = await store.read("SELECT stream, count(*) FROM event GROUP BY stream ORDER BY stream")
        assert rows == [("sa", 2)]
        # len(streams) == budget → 水位推进到本批最后一个 stream
        rows = await store.read("SELECT watermark FROM task_state WHERE task='prune_event'")
        assert rows == [("sb",)]
        # 再次调用：水位之后的 stream 为空 → 清水位；从头重扫后停滞的 sa 仍不删
        assert await tasks.event_prune(max_streams_per_call=2) == 0
        rows = await store.read("SELECT count(*) FROM event WHERE stream='sa'")
        assert rows[0][0] == 2
        await store.close()

    run(main())


def test_event_seq_monotonic_across_prune(db):
    """回归（P1）：event_prune 删光后继续 append，seq 单调不复用，老消费者可见新事件。

    缺陷背景：event.seq 曾依赖裸 rowid（lastrowid），删光后新插入从 1 重新分配，
    新事件 seq 小于已推进位点而被 read_events 的 seq > cursor-1 过滤永久漏读。
    """
    async def main():
        store = Store(db)
        log = DurableLog(store)
        tasks = Tasks(store)
        for i in range(2):
            await log.append("s", "k", i)
        await log.consume("s", "c", lambda ev: None)  # 位点推进到 3
        assert await tasks.event_prune() == 2
        # 修复点：新事件 seq 延续计数器（3），而非裸 rowid 复用（1）
        assert await log.append("s", "k", "after") == 3
        assert await log.consume("s", "c", lambda ev: None) == 1  # 老消费者能看到新事件
        assert await log.append("s", "k", "after2") == 4
        await store.close()

    run(main())


def test_outbox_prune_only_deletes_sent(db):
    """outbox_prune 只清「已发送且超龄」的条目；未发送或未超龄的保留。"""
    from sluice._util import DAY_MS
    from sluice.ops import OutboxAddOp, OutboxDoneOp

    async def main():
        store = Store(db)
        sent_old = (await store.commit([OutboxAddOp("up/1", {"v": 1})])).results[0]
        sent_new = (await store.commit([OutboxAddOp("up/2", {"v": 2})])).results[0]
        unsent_old = (await store.commit([OutboxAddOp("up/3", {"v": 3})])).results[0]
        await store.commit([OutboxDoneOp(sent_old), OutboxDoneOp(sent_new)], Durability.FULL)
        old = int(time.time() * 1000) - 40 * DAY_MS
        await store.run_in_store(
            lambda conn: conn.execute("UPDATE outbox SET created_at=? WHERE id IN (?,?)", (old, sent_old, unsent_old))
        )

        # sent_old（已发送+超龄）删除；sent_new（未超龄）与 unsent_old（未发送）保留
        assert await Tasks(store).outbox_prune(older_than_days=7) == 1
        rows = await store.read("SELECT id FROM outbox ORDER BY id")
        assert rows == [(sent_new,), (unsent_old,)]
        await store.close()

    run(main())


def test_outbox_id_monotonic_across_prune(db):
    """回归：outbox_prune 删行后继续入队，id 单调不复用（防残留 done(id) 错标新条目）。

    缺陷背景：outbox.id 曾依赖裸 rowid（lastrowid），删行后新插入复用已删除编号，
    发送方残留的 OutboxDoneOp(id) 引用可能把未发送的新条目错标为已发送。
    """
    from sluice._util import DAY_MS
    from sluice.ops import OutboxAddOp, OutboxDoneOp

    async def main():
        store = Store(db)
        ids = [
            (await store.commit([OutboxAddOp(f"up/{i}")])).results[0]
            for i in range(3)
        ]
        assert ids == [1, 2, 3]
        await store.commit([OutboxDoneOp(i) for i in ids], Durability.FULL)
        old = int(time.time() * 1000) - 40 * DAY_MS
        await store.run_in_store(lambda conn: conn.execute("UPDATE outbox SET created_at=?", (old,)))
        assert await Tasks(store).outbox_prune(older_than_days=7) == 3
        # 修复点：新条目 id 延续计数器（4），而非裸 rowid 复用（1）
        new_id = (await store.commit([OutboxAddOp("up/new")])).results[0]
        assert new_id == 4
        rows = await store.read("SELECT id, topic FROM outbox")
        assert rows == [(4, "up/new")]
        await store.close()

    run(main())


def test_rollup_max_rows_budget_is_respected(db):
    """回归：max_rows 以整桶为原子单位受控，单次写入不得一次塞入 16 桶的全部行。

    缺陷背景：_aggregate_buckets 曾按 16 桶一次 executemany 后才检查 written >= max_rows，
    预算=1 时仍一次写入数十行，破坏「小事务」约束；且水位推到整片末尾，若中途截断会跳桶。
    """
    from sluice._util import day_key

    async def main():
        store = Store(db)
        tasks = Tasks(store)
        now = int(time.time() * 1000)
        base = (now // 60_000 - 5) * 60_000  # 3 个已沉降完整桶
        tbl = "sample_" + day_key(base)

        def seed(conn):
            conn.execute(
                f"CREATE TABLE IF NOT EXISTS {tbl}(series_id INTEGER, ts INTEGER, value REAL, "
                "PRIMARY KEY(series_id,ts)) WITHOUT ROWID"
            )
            # 3 桶 × 10 个 series = 30 行
            rows = [
                (i % 10, base + (i % 3) * 60_000 + (i % 17) * 1_000, float(i))
                for i in range(1, 601)
            ]
            conn.executemany(f"INSERT OR REPLACE INTO {tbl} VALUES(?,?,?)", rows)

        await store.run_in_store(seed)
        # 预算远小于单桶行数（10）：每调用只应写一个桶（10 行），3 次写完
        writes = []
        for _ in range(10):
            n = await tasks.rollup_1m(max_buckets=5000, max_rows=1)
            writes.append(n)
            if n == 0:
                break
        assert writes[:4] == [10, 10, 10, 0]
        rows = await store.read("SELECT count(*) FROM sample_1m")
        assert rows[0][0] == 30  # 完整覆盖、无重复、无跳桶
        await store.close()

    run(main())


# ----------------------------------------------------------------------
# 清理任务行数预算（review 修复回归）
# ----------------------------------------------------------------------
def test_kv_sweep_row_budget(db):
    """kv_sweep 行预算：单次最多删 max_rows 个键，镜像与实际删除严格一致。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        for i in range(10):
            await kv.set("ns", f"k{i}", i, ttl_ms=1)
        await kv.set("ns", "alive", "x", ttl_ms=60_000)
        await asyncio.sleep(0.05)
        tasks = Tasks(store)
        counts = [await tasks.kv_sweep(max_rows=4) for _ in range(3)]
        assert counts == [4, 4, 2]
        assert await tasks.kv_sweep(max_rows=4) == 0  # 已清完
        rows = await store.read("SELECT count(*) FROM kv")
        assert rows[0][0] == 1
        assert kv.stats()["items"] == 1  # 镜像同步清除，仅剩存活键
        assert kv.get("ns", "alive") == "x"
        await store.close()

    run(main())


def test_dlq_prune_row_budget(db):
    """dlq_prune 行预算：分批删除、残留靠再次调用清空。"""
    from sluice._util import DAY_MS
    from sluice.ops import DeadLetterOp

    async def main():
        store = Store(db)
        ops = [DeadLetterOp(f"c{i}", "s", i, "boom", 1) for i in range(10)]
        await store.commit(ops, Durability.NORMAL)
        old = int(time.time() * 1000) - 40 * DAY_MS
        await store.run_in_store(lambda conn: conn.execute("UPDATE dlq SET created_at=?", (old,)))
        tasks = Tasks(store)
        counts = [await tasks.dlq_prune(max_rows=4) for _ in range(3)]
        assert counts == [4, 4, 2]
        assert await tasks.dlq_prune() == 0  # 已清空
        rows = await store.read("SELECT count(*) FROM dlq")
        assert rows[0][0] == 0
        await store.close()

    run(main())


def test_outbox_prune_row_budget(db):
    """outbox_prune 行预算：分批删除已终结条目，待发送永不清理。"""
    from sluice._util import DAY_MS
    from sluice.ops import OutboxAddOp, OutboxDoneOp

    async def main():
        store = Store(db)
        ids = [(await store.commit([OutboxAddOp("up", i)])).results[0] for i in range(10)]
        await store.commit([OutboxDoneOp(i) for i in ids], Durability.FULL)
        pending = (await store.commit([OutboxAddOp("up", "keep")])).results[0]
        old = int(time.time() * 1000) - 40 * DAY_MS
        await store.run_in_store(
            lambda conn: conn.execute("UPDATE outbox SET created_at=? WHERE state=1", (old,))
        )
        tasks = Tasks(store)
        counts = [await tasks.outbox_prune(max_rows=4) for _ in range(3)]
        assert counts == [4, 4, 2]
        assert await tasks.outbox_prune() == 0  # 已清完
        rows = await store.read("SELECT id FROM outbox")
        assert rows == [(pending,)]
        await store.close()

    run(main())
