"""DurableLog 测试：位点消费、重放、DLQ、单消费者守卫、批量快路径。"""

from __future__ import annotations

import asyncio

import pytest

from conftest import run
from sluice import ConsumeConflictError, DurableLog, Store


def test_log_append_read_consume(db):
    async def main():
        store = Store(db)
        log = DurableLog(store)
        for i in range(3):
            await log.append("cmd", "t", {"i": i})
        events = await log.read_since("cmd")
        assert [e.payload["i"] for e in events] == [0, 1, 2]
        seen = []

        def handler(ev):
            seen.append(ev.seq)
            return []

        n = await log.consume("cmd", "c1", handler)
        assert n == 3 and seen == [e.seq for e in events]
        assert await log.offset("cmd", "c1") == events[-1].seq + 1
        assert await log.backlog("cmd", "c1") == 0
        # 再消费不应重复处理
        assert await log.consume("cmd", "c1", handler) == 0
        await store.close()

    run(main())


def test_log_handler_ops_atomic_with_offset(db):
    """handler 返回的写操作与位点推进同一次提交。"""

    async def main():
        store = Store(db)

        class W:
            def apply(self, conn, ctx):
                conn.execute("INSERT INTO kv(ns, key, value, expire_at) VALUES('log','applied',1,NULL)")

        log = DurableLog(store)
        await log.append("s", "k", None)
        n = await log.consume("s", "c", lambda ev: [W()])
        assert n == 1
        rows = await store.read("SELECT value FROM kv WHERE ns='log' AND key='applied'")
        assert rows == [(1,)]
        await store.close()

    run(main())


def test_log_dlq_after_max_attempts(db):
    async def main():
        store = Store(db)
        log = DurableLog(store)
        await log.append("bad", "k", {"broken": True})
        calls = 0

        def handler(ev):
            nonlocal calls
            calls += 1
            raise ValueError("cannot process")

        n = await log.consume("bad", "c", handler, max_attempts=3)
        assert n == 0 and calls == 3
        records = await log.dlq("c")
        assert len(records) == 1 and records[0].attempts == 3 and "cannot process" in records[0].error
        assert await log.offset("bad", "c") == 2
        await store.close()

    run(main())


def test_log_replay(db):
    async def main():
        store = Store(db)
        log = DurableLog(store)
        await log.append("s", "k", 1)
        await log.append("s", "k", 2)

        async def handler(ev):
            return []

        await log.consume("s", "c", handler)
        n = await log.replay("s", "c", handler)
        assert n == 2
        await store.close()

    run(main())


def test_log_consume_retry_then_success(db):
    """毒消息重试：前两次失败不计位点推进，第三次成功才推进。"""
    async def main():
        store = Store(db)
        log = DurableLog(store)
        await log.append("s", "k", 1)
        attempts = 0

        def handler(ev):
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise RuntimeError("transient")
            return []

        n = await log.consume("s", "c", handler, max_attempts=5)
        assert n == 1 and attempts == 3
        assert await log.offset("s", "c") == 2
        assert await log.dlq("c") == []
        await store.close()

    run(main())


def test_consume_conflict_guard(db):
    """同一 (consumer, stream) 并发 consume 必须被拒绝（v1 单消费者，design §4.3）。"""
    async def main():
        store = Store(db)
        log = DurableLog(store)
        await log.append("s", "k", 1)

        gate = asyncio.Event()

        async def slow(ev):
            await gate.wait()
            return []

        t1 = asyncio.create_task(log.consume("s", "c", slow))
        await asyncio.sleep(0.05)
        with pytest.raises(ConsumeConflictError):
            await log.consume("s", "c", lambda ev: [])
        gate.set()
        assert await asyncio.wait_for(t1, 2) == 1
        await store.close()

    run(main())


def test_replay_conflict_guard(db):
    """运行中的 consume 未结束前 replay 必须被拒，且位点不得被重置。"""
    async def main():
        store = Store(db)
        log = DurableLog(store)
        await log.append("s", "k", 1)
        gate = asyncio.Event()

        async def slow(ev):
            await gate.wait()
            return []

        t = asyncio.create_task(log.consume("s", "c", slow))
        await asyncio.sleep(0.05)
        with pytest.raises(ConsumeConflictError):
            await log.replay("s", "c", lambda ev: [])
        assert await log.offset("s", "c") == 0  # 守卫先于位点提交，位点未被破坏
        gate.set()
        assert await asyncio.wait_for(t, 2) == 1
        await store.close()

    run(main())


def test_consume_batch_fast_path_and_fallback(db):
    """consume_batch：快路径每批一次提交；handler 抛错整批降级逐事件（DLQ 语义不变）。"""
    async def main():
        store = Store(db)
        log = DurableLog(store)
        for i in range(10):
            await log.append("s", "k", i)

        # 快路径：handler 收到整批，位点一次推进
        seen = []
        batch_sizes = []

        def good(events):
            seen.extend(e.seq for e in events)
            batch_sizes.append(len(events))
            return []

        n = await log.consume_batch("s", "c1", good, batch_size=4)
        assert n == 10 and seen == list(range(1, 11))
        assert batch_sizes == [4, 4, 2]
        assert await log.offset("s", "c1") == 11
        assert await log.dlq("c1") == []

        # 降级：批内毒消息 → 整批降级逐事件，毒消息进 DLQ，其余照常
        def poison(events):
            if any(e.seq == 3 for e in events):
                raise ValueError("poison")
            return []

        n2 = await log.consume_batch("s", "c2", poison, batch_size=4, max_attempts=2)
        assert n2 == 9  # seq=3 被死信，不计入 processed
        records = await log.dlq("c2")
        assert len(records) == 1 and records[0].seq == 3
        assert await log.offset("s", "c2") == 11
        await store.close()

    run(main())


def test_log_commit_failure_retries_and_dlq(db):
    """handler 返回的 ops 提交失败：计入重试、超限进 DLQ（P0-2，不再直接崩 consume）。"""

    class BadOp:
        def apply(self, conn, ctx):
            raise ValueError("bad op data")

    calls = 0

    def handler(ev):
        nonlocal calls
        calls += 1
        return [BadOp()]

    async def main():
        store = Store(db)
        log = DurableLog(store)
        await log.append("s", "k", 1)
        n = await log.consume("s", "c", handler, max_attempts=2)
        assert n == 0 and calls == 2  # 按重试语义执行两次
        records = await log.dlq("c")
        assert len(records) == 1 and "bad op data" in records[0].error
        assert await log.offset("s", "c") == 2  # DLQ 与位点同事务推进
        await store.close()

    run(main())


def test_consume_batch_commit_failure_degrades(db):
    """批量提交失败 → 整批降级逐事件；逐个 DLQ 后位点推进到末尾（P0-2）。"""

    class BadOp:
        def apply(self, conn, ctx):
            raise ValueError("bad op data")

    def handler(events):
        return [BadOp() for _ in events]

    async def main():
        store = Store(db)
        log = DurableLog(store)
        for i in range(4):
            await log.append("s", "k", i)
        n = await log.consume_batch("s", "c", handler, batch_size=4, max_attempts=1)
        assert n == 0
        records = await log.dlq("c")
        assert len(records) == 4
        assert await log.offset("s", "c") == 5
        await store.close()

    run(main())


def test_consume_survives_metrics_failure(db):
    """坏 Metrics 实现不得打断 consume（P1-3）。"""

    class BadMetrics:
        def count(self, *args, **kwargs):
            raise RuntimeError("metrics down")

        def observe(self, *args, **kwargs):
            raise RuntimeError("metrics down")

    async def main():
        store = Store(db, metrics=BadMetrics())
        log = DurableLog(store)
        await log.append("s", "k", 1)
        n = await log.consume("s", "c", lambda ev: [])
        assert n == 1
        await store.close()

    run(main())


def test_consume_guard_atomic_across_threads(db):
    """回归：_active 守卫 check-then-add 原子化——多线程并发抢占同一 key 恰好一个成功。

    缺陷背景：守卫曾是裸 check + add（无锁），两个事件循环线程共享 DurableLog 时
    可在检查与登记之间交错穿透，双消费破坏位点。
    """
    import threading

    def main_body():
        store = Store(db)
        log = DurableLog(store)
        key = ("c", "s")
        for _ in range(50):
            log._leave(key)
            successes: list[int] = []
            errors: list[BaseException] = []
            barrier = threading.Barrier(2)

            def worker():
                barrier.wait()
                try:
                    log._enter(key)
                    successes.append(1)
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            threads = [threading.Thread(target=worker) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            assert len(successes) == 1
            assert len(errors) == 1
            assert isinstance(errors[0], ConsumeConflictError)

        log._leave(key)
        store.close_sync()

    main_body()
