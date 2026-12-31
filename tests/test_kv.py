"""Kv 测试：命名空间、CAS/INCR/TTL、镜像一致性、变更通知与重载。"""

from __future__ import annotations

import asyncio

import pytest

from conftest import run
from sluice import MISSING, Kv, Store


def test_kv_set_get_cas_incr_delete(db):
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("cfg", "a", 1)
        assert kv.get("cfg", "a") == 1
        assert await kv.cas("cfg", "a", 1, 2) is True
        assert await kv.cas("cfg", "a", 1, 3) is False
        assert await kv.incr("cnt", "n", 5) == 5
        assert await kv.incr("cnt", "n", 3) == 8
        assert kv.get("cnt", "n") == 8
        assert await kv.delete("cfg", "a") is True
        assert kv.get("cfg", "a", MISSING) is MISSING
        assert ("cfg", "a") not in kv
        await store.close()

    run(main())


def test_kv_change_notification_and_reload(db):
    async def main():
        store = Store(db)
        kv = Kv(store)
        seen = []
        kv.on_change(lambda c: seen.append(c))
        await kv.set("ns", "k", {"v": 1})
        await asyncio.sleep(0.01)
        assert len(seen) == 1 and seen[0].value == {"v": 1} and not seen[0].deleted
        await store.close()

        store2 = Store(db)
        kv2 = Kv(store2)
        n = await kv2.reload()
        assert n == 1 and kv2.get("ns", "k") == {"v": 1}
        await store2.close()

    run(main())


def test_kv_ttl_expiry_lazy(db):
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "k", 1, ttl_ms=2000)
        assert kv.get("ns", "k") == 1
        # 虚拟时钟跨过 expire_at（偏移 > TTL），代替真实 sleep——
        # TTL 远大于提交延迟，存活断言不受 CI fsync 抖动影响
        from sluice import _util
        _util.set_clock_offset_ms(3000)
        try:
            assert kv.get("ns", "k", MISSING) is MISSING
        finally:
            _util.set_clock_offset_ms(0)
        await store.close()

    run(main())


def test_kv_read_after_write_visible(db):
    """提交成功后镜像同步更新，紧跟的 get 立即可见。"""

    async def main():
        store = Store(db)
        kv = Kv(store)
        for i in range(50):
            await kv.set("ns", "k", i)
            assert kv.get("ns", "k") == i
        await store.close()

    run(main())


def test_kv_concurrent_writes_ordered(db):
    async def main():
        # 本用例验证并发与单调性，不验证 full_timeout SLA（暂定值，
        # 开发机 fsync 抖动可能超限），显式放宽
        store = Store(db, full_timeout_ms=5000)
        kv = Kv(store)

        async def worker(base):
            for i in range(20):
                await kv.incr("c", "n", 1)

        await asyncio.gather(*(worker(i) for i in range(5)))
        assert kv.get("c", "n") == 100
        await store.close()

    run(main())


def test_kv_incr_expired_key_gets_fresh_ttl(db):
    """过期键 incr 视作新键：不得继承已过期的 expire_at（曾导致新值出生即过期）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "k", 1, ttl_ms=30)
        await asyncio.sleep(0.06)
        assert await kv.incr("ns", "k", 5) == 5
        assert kv.get("ns", "k") == 5
        await store.close()

    run(main())


def test_kv_incr_non_numeric_raises_and_keeps_value(db):
    """incr 目标是非数值时整批回滚并报错，不得静默归零覆盖。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "s", "abc")
        with pytest.raises(ValueError):
            await kv.incr("ns", "s", 1)
        assert kv.get("ns", "s") == "abc"
        await store.close()

    run(main())


def test_kv_delete_missing_no_notification(db):
    """删除不存在的键返回 False 且不发通知。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        seen = []
        kv.on_change(lambda c: seen.append(c))
        assert await kv.delete("ns", "nope") is False
        await asyncio.sleep(0.02)
        assert seen == []
        await store.close()

    run(main())


def test_kv_mirror_isolated_from_caller_mutation(db):
    """提交后修改调用方对象不得污染内存镜像（镜像与 DB 保持一致）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        payload = {"a": 1}
        await kv.set("ns", "k", payload)
        payload["a"] = 2
        assert kv.get("ns", "k") == {"a": 1}
        await store.close()

    run(main())


def test_kv_get_returns_container_copy(db):
    """get 返回容器副本：调用方原地修改不得污染镜像（P1-4）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "k", {"a": [1, 2]})
        d = kv.get("ns", "k")
        d["a"].append(999)
        d["x"] = 1
        assert kv.get("ns", "k") == {"a": [1, 2]}
        await store.close()

    run(main())


def test_reload_failure_still_dispatches(db):
    """reload 读库失败：窗口内提交的变更仍回灌镜像并派发给监听者（新-4）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        seen = []
        kv.on_change(lambda c: seen.append(c))
        await kv.set("ns", "k1", 1)
        seen.clear()

        orig = store.kv_rows

        async def slow_boom():
            await asyncio.sleep(0.05)
            raise RuntimeError("db down")

        store.kv_rows = slow_boom
        reload_task = asyncio.create_task(kv.reload())
        await asyncio.sleep(0.02)  # 进入 reload 窗口
        await kv.set("ns", "k2", 2)  # 窗口内提交 → 通知进缓冲
        with pytest.raises(RuntimeError):
            await reload_task
        store.kv_rows = orig
        await asyncio.sleep(0.02)  # 等派发回投
        assert any(c.key == "k2" and c.value == 2 for c in seen)  # 修复前 0 条
        assert kv.get("ns", "k2") == 2  # 镜像已回灌
        await store.close()

    run(main())


def test_kv_tuple_values_are_json_normalized(db):
    """tuple 值按 JSON 数组规范化：写后 get 与 reload 类型一致（新-5）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "t", (1, 2))
        assert kv.get("ns", "t") == [1, 2]  # 规范化为 JSON 数组
        await store.close()

        store2 = Store(db)
        kv2 = Kv(store2)
        await kv2.reload()
        assert kv2.get("ns", "t") == [1, 2]
        await store2.close()

    run(main())


def test_kv_nested_container_mutation_safe(db):
    """嵌套容器原地修改不得污染镜像（规范化 + deepcopy 全量生效）（新-5）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "k", (1, [2, 3]))
        d = kv.get("ns", "k")
        d[1].append(999)
        assert kv.get("ns", "k") == [1, [2, 3]]
        await store.close()

    run(main())


def test_kv_set_unserializable_raises_sync(db):
    """不可 JSON 序列化的值在调用点同步抛 TypeError，而非存储线程异步失败（新-5）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        with pytest.raises(TypeError):
            await kv.set("ns", "s", {"a", "b"})
        assert ("ns", "s") not in kv  # 未入库
        await store.close()

    run(main())


def test_kv_cas_unserializable_raises_sync(db):
    """cas 的新值同样在调用点同步校验，与 set 对称（六-3）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "k", 1)
        with pytest.raises(TypeError):
            await kv.cas("ns", "k", None, {"a", "b"})  # 旧实现：TypeError 在存储线程抛出
        assert kv.get("ns", "k") == 1  # 未被污染
        await store.close()

    run(main())


def test_kv_cas_expect_json_normalized(db):
    """cas 的 expect 与存储值同域比较：tuple 期望等价于其存储形态 list（边界观察）。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "t", (1, 2))  # 存储为 [1, 2]
        assert await kv.cas("ns", "t", (1, 2), "new") is True  # 旧实现：False
        assert kv.get("ns", "t") == "new"
        await store.close()

    run(main())


def test_kv_cas_is_type_faithful(db):
    """回归：CAS 比较须类型保真，True/1、1/1.0 不得互相命中。

    缺陷背景：KvCasOp 曾直接用 Python != 比较，True == 1、1 == 1.0 均为真，
    期望整数 1 会误命中存储的 True/1.0，破坏 CAS 语义。
    """
    async def main():
        store = Store(db)
        kv = Kv(store)
        await kv.set("ns", "k", True)
        assert await kv.cas("ns", "k", 1, "hacked") is False
        assert await kv.cas("ns", "k", 1.0, "hacked") is False
        assert await kv.cas("ns", "k", True, "ok") is True
        assert kv.get("ns", "k") == "ok"

        await kv.set("ns", "k", 1.0)
        assert await kv.cas("ns", "k", 1, "hacked") is False
        assert await kv.cas("ns", "k", 1.0, "ok") is True
        # 结构化值的键序无关（values_equal 应在还原后的对象上按 sort_keys 比较）
        await kv.set("ns", "d", {"a": 1, "nested": {"x": True, "y": 2}})
        assert await kv.cas("ns", "d", {"nested": {"y": 2, "x": True}, "a": 1}, "ok") is True
        assert kv.get("ns", "d") == "ok"
        await store.close()

    run(main())


def test_on_change_unsubscribe(db):
    """on_change 返回退订函数：退订后不再收到通知，重复退订无害。"""
    async def main():
        store = Store(db)
        kv = Kv(store)
        got = []
        off = kv.on_change(lambda ch: got.append(ch))
        await kv.set("ns", "a", 1)
        await asyncio.sleep(0.05)  # 通知经 call_soon_threadsafe 异步送达
        assert len(got) == 1
        off()
        off()  # 重复退订无害
        await kv.set("ns", "a", 2)
        await asyncio.sleep(0.05)
        assert len(got) == 1  # 退订后的变更不再送达
        await store.close()

    run(main())
