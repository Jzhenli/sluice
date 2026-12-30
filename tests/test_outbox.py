"""Outbox 测试：领取 / 完成 / 退避重试 / 失败终态 / 幂等与至少一次语义。"""

from __future__ import annotations

import time

from conftest import run
from sluice import Durability, Store
from sluice.ops import OutboxAddOp, OutboxDoneOp, OutboxFailOp, OutboxRequeueOp, OutboxRetryOp


def test_outbox_claim_send_done(db):
    """领取→发送→标记完成链路；已读未发的崩溃窗口内条目保持可领取（至少一次）。"""
    async def main():
        store = Store(db)
        oid = (await store.commit([OutboxAddOp("up/a", {"v": 1})])).results[0]
        pending = await store.read_outbox_pending()
        assert [(p[0], p[1], p[2]) for p in pending] == [(oid, "up/a", {"v": 1})]
        # 崩溃恢复语义：已读未发送 → 条目仍为 state=0，下次调用再次返回
        assert (await store.read_outbox_pending())[0][0] == oid
        # 标记已发送后不再出现
        assert (await store.commit([OutboxDoneOp(oid)], Durability.FULL)).results[0] == 1
        assert await store.read_outbox_pending() == []
        await store.close()

    run(main())


def test_outbox_retry_backoff_and_fail(db):
    """退避重试：next_at 未到点不返回；到点后 attempts 递增；失败终态不再返回。"""
    async def main():
        store = Store(db)
        oid = (await store.commit([OutboxAddOp("up/b", 2)])).results[0]
        now = int(time.time() * 1000)
        # 退避未到点：不可领取
        assert (await store.commit([OutboxRetryOp(oid, now + 60_000)], Durability.FULL)).results[0] == 1
        assert await store.read_outbox_pending(now=now) == []
        # 到点：可领取且 attempts=1
        pending = await store.read_outbox_pending(now=now + 61_000)
        assert pending[0][0] == oid and pending[0][3] == 1
        # 重试超限 → 失败终态：不再返回，state=2 + last_error 留待运维查询与清理
        assert (await store.commit([OutboxFailOp(oid, last_error="conn refused")], Durability.FULL)).results[0] == 1
        assert await store.read_outbox_pending(now=now + 120_000) == []
        rows = await store.read("SELECT state, attempts, last_error FROM outbox WHERE id=?", (oid,))
        assert rows == [(2, 1, "conn refused")]
        await store.close()

    run(main())


def test_outbox_ops_only_touch_pending(db):
    """三个状态 op 都只作用于 state=0：done 幂等、fail 不复活已发送、retry 不越终态。"""
    async def main():
        store = Store(db)
        sent = (await store.commit([OutboxAddOp("up/c", 3)])).results[0]
        # done 命中 1；重复 done 命中 0（幂等可见）
        assert (await store.commit([OutboxDoneOp(sent)], Durability.FULL)).results[0] == 1
        assert (await store.commit([OutboxDoneOp(sent)], Durability.FULL)).results[0] == 0
        # fail 不能把已发送条目拉回失败终态
        assert (await store.commit([OutboxFailOp(sent)], Durability.FULL)).results[0] == 0
        # retry 不能越过终态复活条目
        now = int(time.time() * 1000)
        assert (await store.commit([OutboxRetryOp(sent, now)], Durability.FULL)).results[0] == 0
        rows = await store.read("SELECT state, attempts FROM outbox WHERE id=?", (sent,))
        assert rows == [(1, 0)]
        await store.close()

    run(main())


def test_outbox_prune_cleans_failed_and_sent(db):
    """outbox_prune 清理已发送（state=1）与失败终态（state=2）超龄条目；待发送永不清理。"""
    from sluice._util import DAY_MS
    from sluice import Tasks

    async def main():
        store = Store(db)
        done = (await store.commit([OutboxAddOp("up/d", 1)])).results[0]
        failed = (await store.commit([OutboxAddOp("up/e", 2)])).results[0]
        keep_pending = (await store.commit([OutboxAddOp("up/f", 3)])).results[0]
        await store.commit([OutboxDoneOp(done), OutboxFailOp(failed)], Durability.FULL)
        old = int(time.time() * 1000) - 40 * DAY_MS
        await store.run_in_store(
            lambda conn: conn.execute("UPDATE outbox SET created_at=? WHERE id IN (?,?)", (old, done, failed))
        )
        # done（已发送+超龄）与 failed（失败终态+超龄）清理；keep_pending（待发送）保留
        assert await Tasks(store).outbox_prune(older_than_days=7) == 2
        rows = await store.read("SELECT id FROM outbox")
        assert rows == [(keep_pending,)]
        await store.close()

    run(main())


def test_migrate_v1_adds_outbox_last_error(db):
    """v1→v2 迁移：旧库（outbox 无 last_error 列）打开即自动补列，功能不受影响。"""
    import glob

    import sqlite3 as sq3

    async def main():
        # 手工构造 v1 旧库：旧 outbox schema + user_version=1
        v1 = sq3.connect(db)
        v1.execute(
            "CREATE TABLE outbox(id INTEGER PRIMARY KEY, topic TEXT NOT NULL, payload,"
            " state INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,"
            " next_at INTEGER, created_at INTEGER NOT NULL)"
        )
        v1.execute("PRAGMA user_version=1")
        v1.commit()
        v1.close()

        store = Store(db)  # 构造即迁移：先备份快照，再 ALTER ADD COLUMN（免表重建）
        backups = glob.glob(db + ".pre-migrate-*.bak")
        assert len(backups) == 1  # 迁移前一致快照已生成
        bak = sq3.connect(backups[0])
        try:
            tables = bak.execute("SELECT count(*) FROM sqlite_master WHERE type='table'").fetchone()[0]
        finally:
            bak.close()
        assert tables >= 1  # 快照可打开且含建表内容
        names = {r[1] for r in await store.read("PRAGMA table_info(outbox)")}
        assert "last_error" in names
        # 迁移后的库功能完整：失败原因可落库可查
        oid = (await store.commit([OutboxAddOp("up/x", 1)])).results[0]
        await store.commit([OutboxFailOp(oid, last_error="timeout")], Durability.FULL)
        rows = await store.read("SELECT state, last_error FROM outbox WHERE id=?", (oid,))
        assert rows == [(2, "timeout")]
        await store.close()

    run(main())


def test_outbox_addop_scheduled_delivery(db):
    """OutboxAddOp 自带 next_at 的定时投递：未到点不可领取，到点后按 id 升序可领取。"""
    async def main():
        store = Store(db)
        now = int(time.time() * 1000)
        later = (await store.commit([OutboxAddOp("up/g", 1, next_at=now + 60_000)])).results[0]
        immediate = (await store.commit([OutboxAddOp("up/h", 2)])).results[0]
        # 未到点的定时条目不可领取；无 next_at 的立即可领取
        pending = await store.read_outbox_pending(now=now)
        assert [p[0] for p in pending] == [immediate]
        # 到点后与普通条目一起按 id 升序领取
        pending = await store.read_outbox_pending(now=now + 61_000)
        assert [p[0] for p in pending] == [later, immediate]
        await store.close()

    run(main())


def test_outbox_requeue(db):
    """OutboxRequeueOp：失败终态重置回待发送（全新投递周期，保留期重算）；只作用 state=2。"""
    from sluice import Tasks
    from sluice import _util as _u
    from sluice._util import DAY_MS

    async def main():
        store = Store(db)
        oid = (await store.commit([OutboxAddOp("up/r", 1)])).results[0]
        await store.commit([OutboxRetryOp(oid, int(time.time() * 1000) - 1)], Durability.FULL)
        await store.commit([OutboxFailOp(oid, last_error="conn refused")], Durability.FULL)
        # 重投：清 last_error、attempts 归零、next_at 置空，重新可领取
        assert (await store.commit([OutboxRequeueOp(oid)], Durability.FULL)).results[0] == 1
        pending = await store.read_outbox_pending()
        assert pending[0][0] == oid and pending[0][3] == 0  # attempts 归零
        rows = await store.read("SELECT state, attempts, last_error, next_at FROM outbox WHERE id=?", (oid,))
        assert rows == [(0, 0, None, None)]
        # 全新投递周期：虚拟时钟前进 8 天后重投，created_at 刷新为重投时刻
        old_created = (await store.read("SELECT created_at FROM outbox WHERE id=?", (oid,)))[0][0]
        _u.set_clock_offset_ms(8 * DAY_MS)
        try:
            await store.commit([OutboxFailOp(oid, last_error="again")], Durability.FULL)  # 重投后再失败
            assert (await store.commit([OutboxRequeueOp(oid)], Durability.FULL)).results[0] == 1
            new_created = (await store.read("SELECT created_at FROM outbox WHERE id=?", (oid,)))[0][0]
            assert new_created >= old_created + 8 * DAY_MS  # created_at 随重投刷新
            # 再失败也不被 prune 立即清理（保留期按新周期起点重新计时，回归：曾按入队时间立即删除）
            await store.commit([OutboxFailOp(oid, last_error="third")], Durability.FULL)
            assert await Tasks(store).outbox_prune(older_than_days=7) == 0
            await store.commit([OutboxRequeueOp(oid)], Durability.FULL)  # 回到待发送，继续后续断言
        finally:
            _u.set_clock_offset_ms(0)
        # 只作用 state=2：重复 requeue / 对待发送条目 requeue 均命中 0
        assert (await store.commit([OutboxRequeueOp(oid)], Durability.FULL)).results[0] == 0
        # 已发送条目不可被 requeue 拉回待发送
        await store.commit([OutboxDoneOp(oid)], Durability.FULL)
        assert (await store.commit([OutboxRequeueOp(oid)], Durability.FULL)).results[0] == 0
        rows = await store.read("SELECT state FROM outbox WHERE id=?", (oid,))
        assert rows == [(1,)]
        await store.close()

    run(main())


def test_outbox_topic_filter(db):
    """topic 等值过滤：多通道领取互不干扰，LIMIT 不被其他 topic 占满。"""
    async def main():
        store = Store(db)
        await store.commit([OutboxAddOp("ch/a", 1), OutboxAddOp("ch/b", 2), OutboxAddOp("ch/a", 3)], Durability.NORMAL)
        pending = await store.read_outbox_pending(topic="ch/a")
        assert [(p[0], p[1], p[2]) for p in pending] == [(1, "ch/a", 1), (3, "ch/a", 3)]
        # 无过滤时全量返回
        assert len(await store.read_outbox_pending()) == 3
        await store.close()

    run(main())


def test_migrate_v1_idempotent_on_partial_schema(db):
    """回归：v1→v2 迁移按 table_info 判定补列，兼容缺 outbox 表或已有 last_error 的库。

    缺陷背景：旧实现无条件 ALTER ADD COLUMN last_error，_BASE_DDL 已建好含该列的新表
    （v1 缺 outbox 表）或上次迁移中断重入时，会报 duplicate column name。
    """
    import sqlite3 as sq3

    for idx, (label, ddl) in enumerate((
        ("缺 outbox 表", "CREATE TABLE legacy(x INTEGER)"),
        ("已有 last_error 列",
         "CREATE TABLE outbox(id INTEGER PRIMARY KEY, topic TEXT, payload, state INTEGER,"
         " attempts INTEGER, next_at INTEGER, created_at INTEGER, last_error TEXT)"),
    )):
        path = db + f".case{idx}"
        v1 = sq3.connect(path)
        v1.execute(ddl)
        v1.execute("PRAGMA user_version=1")
        v1.commit()
        v1.close()
        store = Store(path)
        names = {r[1] for r in store.read_sync("PRAGMA table_info(outbox)")}
        assert "last_error" in names, label
        store.close_sync()
