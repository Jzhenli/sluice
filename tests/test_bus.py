"""Bus 测试：通配符路由、四种背压策略、跨线程订阅与唤醒。"""

from __future__ import annotations

import asyncio
import threading
import time

import pytest

from conftest import run
from sluice import Bus, BusClosed, InMemoryMetrics, Policy


def test_bus_wildcard_and_policy_drop_newest():
    bus = Bus()
    a = bus.subscribe("gw1/#", policy=Policy.DROP_NEWEST, maxsize=2)
    b = bus.subscribe("gw1/+/temp", policy=Policy.DROP_NEWEST, maxsize=10)
    assert bus.publish("gw1/dev1/temp", 1).accepted == 2
    assert bus.publish("gw1/dev1/humi", 2).accepted == 1
    assert bus.publish("gw1/dev1/temp", 3).accepted == 2  # a 满丢弃新条，不计 rejected
    assert a.drain() == [1, 2]
    assert b.drain() == [1, 3]
    assert a.dropped == 1


def test_bus_block_reports_rejected():
    metrics = InMemoryMetrics()
    bus = Bus(metrics=metrics)
    s = bus.subscribe("t/#", policy=Policy.BLOCK, maxsize=1)
    r1 = bus.publish("t/a", 1)
    r2 = bus.publish("t/a", 2)
    assert r1.accepted == 1 and r1.rejected == ()
    assert r2.accepted == 0 and r2.rejected == ((s.id, 1),)
    assert s.drain() == [1]
    assert metrics.get_count("bus.rejected") == 1


def test_bus_drop_oldest_and_latest_only():
    bus = Bus()
    o = bus.subscribe("t/#", policy=Policy.DROP_OLDEST, maxsize=2)
    for i in range(4):
        bus.publish("t/a", i)
    assert o.drain() == [2, 3]
    assert o.dropped == 2

    l = bus.subscribe("x/#", policy=Policy.LATEST_ONLY, maxsize=2)
    for i in range(5):
        bus.publish("x/a", i)
    assert l.drain() == [4]
    # 5 条发布中 1 条留存，其余 4 条均被覆盖丢弃
    assert l.dropped == 4


def test_bus_get_async():
    async def main():
        bus = Bus()
        s = bus.subscribe("t/#", policy=Policy.DROP_NEWEST, maxsize=4)
        bus.publish("t/a", 1)
        assert await s.get(timeout=1) == 1
        bus.publish("t/a", 2)
        s.close()
        assert await s.get(timeout=1) == 2
        with pytest.raises(StopAsyncIteration):
            await s.get(timeout=1)

    run(main())


def test_bus_async_iteration():
    async def main():
        bus = Bus()
        s = bus.subscribe("t/#")
        bus.publish("t/a", 1)
        bus.publish("t/a", 2)
        s.close()
        got = [x async for x in s]
        assert got == [1, 2]

    run(main())


def test_subscribe_cross_thread_wakeup(db):
    """无事件循环线程里 subscribe，之后跨线程 publish 必须能唤醒正在 get 的消费者。"""
    bus = Bus()
    box = {}

    def make_sub():
        box["sub"] = bus.subscribe("t/#", maxsize=4)

    t = threading.Thread(target=make_sub)
    t.start()
    t.join()

    async def main():
        s = box["sub"]

        def publish_later():
            time.sleep(0.05)
            bus.publish("t/a", 42)

        pt = threading.Thread(target=publish_later)
        pt.start()
        assert await asyncio.wait_for(s.get(timeout=2), 2) == 42
        pt.join()

    run(main())


def test_publish_survives_metrics_failure():
    """坏 Metrics 实现不得打断 publish（P1-3）。"""

    class BadMetrics:
        def count(self, *args, **kwargs):
            raise RuntimeError("metrics down")

        def observe(self, *args, **kwargs):
            raise RuntimeError("metrics down")

    bus = Bus(metrics=BadMetrics())
    s = bus.subscribe("t/#", policy=Policy.DROP_NEWEST, maxsize=4)
    r = bus.publish("t/a", 1)
    assert r.accepted == 1
    assert s.drain() == [1]


def test_bus_close_releases_loop_ref():
    """Bus.close 释放订阅者对事件循环的引用（P3-8）。"""
    async def main():
        bus = Bus()
        s = bus.subscribe("t/#")
        bus.close()
        assert s._loop is None

    run(main())


def test_bus_close_wakes_blocked_get():
    """Bus.close 必须唤醒阻塞中的 get()——收到 StopAsyncIteration 而非永久挂起（P3-8 回归）。"""
    async def main():
        bus = Bus()
        s = bus.subscribe("t/#")
        task = asyncio.create_task(s.get())  # 无超时阻塞
        await asyncio.sleep(0.05)
        assert not task.done()
        bus.close()
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(task, 1)

    run(main())


def test_bus_closed_rejects_subscribe_and_publish():
    """Bus.close 后 subscribe/publish 抛 BusClosed（新-1：_closed 契约收口）。"""
    bus = Bus()
    s = bus.subscribe("t/#")
    bus.close()
    with pytest.raises(BusClosed):
        bus.subscribe("t/#")  # 旧实现：新订阅成功且 get() 永久挂起
    with pytest.raises(BusClosed):
        bus.publish("t/a", 1)  # 旧实现：accepted=1
    assert s.drain() == []


def test_get_timeout_not_lost_after_wake():
    """被唤醒后条目被并发消费者取走：按绝对截止时间超时，而非无限等待（新-2）。"""
    async def main():
        bus = Bus()
        s = bus.subscribe("t/#")
        ta = asyncio.create_task(s.get(timeout=0.3))
        tb = asyncio.create_task(s.get(timeout=0.3))
        await asyncio.sleep(0.05)
        bus.publish("t/a", 1)
        assert await ta == 1  # A 拿到条目
        t0 = time.perf_counter()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(tb, 1.0)  # B 按剩余截止时间超时（旧实现此处挂满 1.0s）
        assert time.perf_counter() - t0 < 0.6

    run(main())


def test_subscribe_checks_closed_under_lock():
    """subscribe 的 _closed 检查在锁内：检查通过后 close 执行完，必须被拒且无孤儿订阅（六-2）。"""
    bus = Bus()
    real = bus._lock
    fired = False

    class RaceLock:
        def acquire(self, blocking=True, timeout=-1):
            nonlocal fired
            if not fired:
                fired = True
                bus.close()  # 注入：subscribe 拿锁的瞬间 close 已跑完
            return real.acquire(blocking, timeout)

        def release(self):
            real.release()

        def __enter__(self):
            self.acquire()
            return real

        def __exit__(self, *exc):
            real.release()

    bus._lock = RaceLock()
    with pytest.raises(BusClosed):
        bus.subscribe("t/#")  # 旧实现：外层检查已通过，锁内仅追加 → 孤儿订阅
    assert not bus._subs


def test_publish_checks_closed_under_lock():
    """publish 的 _closed 检查在锁内：检查通过后 close 执行完，必须抛 BusClosed（P4-1）。"""
    bus = Bus()
    real = bus._lock
    fired = False

    class RaceLock:
        def acquire(self, blocking=True, timeout=-1):
            nonlocal fired
            if not fired:
                fired = True
                bus.close()  # 注入：publish 拿锁的瞬间 close 已跑完
            return real.acquire(blocking, timeout)

        def release(self):
            real.release()

        def __enter__(self):
            self.acquire()
            return real

        def __exit__(self, *exc):
            real.release()

    bus._lock = RaceLock()
    with pytest.raises(BusClosed):
        bus.publish("t/a", 1)  # 旧实现：返回 PublishResult(accepted=0) 而非 BusClosed


def test_bus_wildcard_hash_must_be_last_segment():
    """回归：'#' 只能独占末级；中间的 '#' 会静默忽略其后的模式段（如 a/#/b 匹配 a/x/y/b）。"""
    bus = Bus()
    for bad in ("a/#/b", "#/a", "a/#/b/#"):
        with pytest.raises(ValueError):
            bus.subscribe(bad)
    sub = bus.subscribe("a/#")
    assert sub._matches("a/x/y/b")
    bus.close()
