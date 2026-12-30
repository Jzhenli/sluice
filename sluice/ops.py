"""声明式操作（Op）：全部在存储线程的事务内执行。

不提供跨 await 的事务句柄（design v0.2 Q4）：原子读改写用这些声明式 op 表达，
多步原子写由调用方把多个 op 放进同一次 ``Store.commit()``。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ._codec import decode_value, encode_value, values_equal
from ._util import day_key, now_ms
from .types import OutboxId, Seq, SeriesId, TimestampMs

SAMPLE_VALUE_COLS = "(series_id INTEGER NOT NULL, ts INTEGER NOT NULL, value REAL, PRIMARY KEY(series_id, ts)) WITHOUT ROWID"

# AppendEventOp 的单调 seq 计数器（task_state 私有键，与 store 的 __fsync__ 同风格）
_EVENT_SEQ_KEY = "__event_seq"
# OutboxAddOp 的单调 id 计数器：outbox_prune 删行后 rowid 会复用已删除编号，
# 残留的 OutboxDoneOp(id) 引用可能错标新条目，故显式分配单调 id
_OUTBOX_ID_KEY = "__outbox_id"


@dataclass(frozen=True)
class SampleOp:
    """写入一条原始采样，落进 ``sample_YYYYMMDD`` 按天表。"""

    series_id: SeriesId
    ts: TimestampMs
    value: float

    def apply(self, conn: Any, ctx: Any) -> None:
        tbl = ctx.ensure_day_table(conn, day_key(self.ts))
        conn.execute(f"INSERT OR REPLACE INTO {tbl}(series_id, ts, value) VALUES(?,?,?)", (self.series_id, self.ts, self.value))


@dataclass(frozen=True)
class SeriesEnsureOp:
    """确保点位元数据存在（get-or-create），返回整型 series_id。

    ``series`` 表维护 key → id 映射（design §5.1）；``SampleOp`` 只存整型 id，
    应用侧先用本 op 解析 id，再提交样本。
    """

    key: str
    meta: Any = None

    def apply(self, conn: Any, ctx: Any) -> SeriesId:
        conn.execute("INSERT OR IGNORE INTO series(key, meta) VALUES(?,?)", (self.key, encode_value(self.meta)))
        row = conn.execute("SELECT id FROM series WHERE key=?", (self.key,)).fetchone()
        return SeriesId(int(row[0]))


@dataclass(frozen=True)
class AppendEventOp:
    """追加一条事件流记录，返回单调递增的 seq。

    seq 由 ``task_state`` 私有键 ``__event_seq`` 计数器在存储线程事务内显式分配，
    不依赖裸 rowid：event_prune 删光事件后 rowid 会复用已删除编号（SQLite 无
    AUTOINCREMENT 时空表从 1 重来），新事件 seq 将小于已推进的消费位点而被
    消费者永久漏读。计数器首次建立时取 ``max(表内最大 seq + 1, 全局最小消费位点)``，
    兼容存量库零迁移；此后每次 +1，删除事件不影响单调性。
    """

    stream: str
    kind: str
    payload: Any = None
    ts: TimestampMs | None = None

    def apply(self, conn: Any, ctx: Any) -> Seq:
        ts = self.ts if self.ts is not None else now_ms()
        row = conn.execute("SELECT watermark FROM task_state WHERE task=?", (_EVENT_SEQ_KEY,)).fetchone()
        if row is None:
            seq = int(
                conn.execute(
                    "SELECT MAX(COALESCE((SELECT MAX(seq) FROM event), 0) + 1, "
                    "COALESCE((SELECT MIN(next_seq) FROM consumer_offset), 1))"
                ).fetchone()[0]
            )
        else:
            seq = int(row[0]) + 1
        conn.execute(
            "INSERT INTO task_state(task, watermark) VALUES(?,?) "
            "ON CONFLICT(task) DO UPDATE SET watermark=excluded.watermark",
            (_EVENT_SEQ_KEY, seq),
        )
        conn.execute(
            "INSERT INTO event(seq, stream, kind, ts, payload) VALUES(?,?,?,?,?)",
            (seq, self.stream, self.kind, ts, encode_value(self.payload)),
        )
        return Seq(seq)


@dataclass(frozen=True)
class AdvanceOffsetOp:
    """推进消费位点并把重试计数清零。"""

    consumer: str
    stream: str
    next_seq: int

    def apply(self, conn: Any, ctx: Any) -> None:
        conn.execute(
            "INSERT INTO consumer_offset(consumer, stream, next_seq, attempts, updated_at) VALUES(?,?,?,0,?) "
            "ON CONFLICT(consumer, stream) DO UPDATE SET next_seq=excluded.next_seq, attempts=0, updated_at=excluded.updated_at",
            (self.consumer, self.stream, self.next_seq, now_ms()),
        )


@dataclass(frozen=True)
class BumpAttemptsOp:
    """只累加重试计数，不推进位点（next_seq 保持当前待处理位置）。"""

    consumer: str
    stream: str
    next_seq: int
    attempts: int

    def apply(self, conn: Any, ctx: Any) -> None:
        conn.execute(
            "INSERT INTO consumer_offset(consumer, stream, next_seq, attempts, updated_at) VALUES(?,?,?,?,?) "
            "ON CONFLICT(consumer, stream) DO UPDATE SET attempts=excluded.attempts, updated_at=excluded.updated_at",
            (self.consumer, self.stream, self.next_seq, self.attempts, now_ms()),
        )


@dataclass(frozen=True)
class DeadLetterOp:
    """写入死信表；与位点推进同事务提交（见 DurableLog）。"""

    consumer: str
    stream: str
    seq: int
    error: str
    attempts: int

    def apply(self, conn: Any, ctx: Any) -> int:
        cur = conn.execute(
            "INSERT INTO dlq(consumer, stream, seq, error, attempts, created_at) VALUES(?,?,?,?,?,?)",
            (self.consumer, self.stream, self.seq, self.error, self.attempts, now_ms()),
        )
        # INSERT 成功后 lastrowid 必有值；typeshed 声明 int | None，兜底 0 保证类型完整
        return int(cur.lastrowid or 0)


@dataclass(frozen=True)
class KvSetOp:
    """写入/覆盖一个 KV。"""

    ns: str
    key: str
    value: Any
    expire_at: int | None = None

    def apply(self, conn: Any, ctx: Any) -> None:
        conn.execute(
            "INSERT INTO kv(ns, key, value, expire_at) VALUES(?,?,?,?) "
            "ON CONFLICT(ns, key) DO UPDATE SET value=excluded.value, expire_at=excluded.expire_at",
            (self.ns, self.key, encode_value(self.value), self.expire_at),
        )
        ctx.notify_kv(self.ns, self.key, self.value, self.expire_at, deleted=False)


@dataclass(frozen=True)
class KvIncrOp:
    """原子自增（存储线程事务内读-改-写），返回新值。"""

    ns: str
    key: str
    delta: float = 1
    expire_at: int | None = None

    def apply(self, conn: Any, ctx: Any) -> float:
        row = conn.execute("SELECT value, expire_at FROM kv WHERE ns=? AND key=?", (self.ns, self.key)).fetchone()
        now = now_ms()
        base: int | float = 0
        expired = False
        if row is not None:
            if row[1] is not None and row[1] <= now:
                expired = True  # 已过期视作新键：不继承旧值与旧 TTL（否则新值出生即过期）
            else:
                current = decode_value(row[0])
                if isinstance(current, bool) or not isinstance(current, (int, float)):
                    raise ValueError(f"kv.incr 目标不是数值: ns={self.ns!r} key={self.key!r}（不静默覆盖）")
                base = current
        new_val = base + self.delta
        if self.expire_at is not None:
            expire_at = self.expire_at
        elif row is not None and not expired:
            expire_at = row[1]
        else:
            expire_at = None
        conn.execute(
            "INSERT INTO kv(ns, key, value, expire_at) VALUES(?,?,?,?) "
            "ON CONFLICT(ns, key) DO UPDATE SET value=excluded.value, expire_at=excluded.expire_at",
            (self.ns, self.key, encode_value(new_val), expire_at),
        )
        ctx.notify_kv(self.ns, self.key, new_val, expire_at, deleted=False)
        return new_val


@dataclass(frozen=True)
class KvCasOp:
    """比较并交换：当前值等于 expect 才写入 new。返回是否写入成功。"""

    ns: str
    key: str
    expect: Any
    new: Any
    expire_at: int | None = None

    def apply(self, conn: Any, ctx: Any) -> bool:
        row = conn.execute("SELECT value, expire_at FROM kv WHERE ns=? AND key=?", (self.ns, self.key)).fetchone()
        now = now_ms()
        current = None
        expired = True
        if row is not None:
            current = decode_value(row[0])
            expired = row[1] is not None and row[1] <= now
        if expired:
            current = None
        if not values_equal(current, self.expect):
            return False
        conn.execute(
            "INSERT INTO kv(ns, key, value, expire_at) VALUES(?,?,?,?) "
            "ON CONFLICT(ns, key) DO UPDATE SET value=excluded.value, expire_at=excluded.expire_at",
            (self.ns, self.key, encode_value(self.new), self.expire_at),
        )
        ctx.notify_kv(self.ns, self.key, self.new, self.expire_at, deleted=False)
        return True


@dataclass(frozen=True)
class KvDeleteOp:
    """删除一个 KV。"""

    ns: str
    key: str

    def apply(self, conn: Any, ctx: Any) -> bool:
        cur = conn.execute("DELETE FROM kv WHERE ns=? AND key=?", (self.ns, self.key))
        existed: bool = cur.rowcount > 0
        if existed:  # 键本就不存在时不发通知，避免订阅者收到幽灵删除事件
            ctx.notify_kv(self.ns, self.key, None, None, deleted=True)
        return existed


@dataclass(frozen=True)
class KvSweepOp:
    """清扫过期 KV；被删键随同一事务通知镜像与订阅者（保持内存镜像有界）。

    行预算 ``max_rows``：单事务最多删除该数量的过期键，返回实际删除数；
    未清完的键留给下次调用。大批键同时过期时（如同一 TTL 的会话池），
    无预算的单条 DELETE 会形成超大事务并产生同量级的通知风暴。
    """

    max_rows: int = 5000

    def apply(self, conn: Any, ctx: Any) -> int:
        if self.max_rows <= 0:
            return 0
        now = now_ms()
        rows = conn.execute(
            "SELECT ns, key FROM kv WHERE expire_at IS NOT NULL AND expire_at <= ? LIMIT ?",
            (now, self.max_rows),
        ).fetchall()
        if not rows:
            return 0
        # 同事务内按主键逐键删除：通知与实际删除严格一致。不走 LIMIT 子查询
        # 二次取行——SELECT 与 DELETE 的取行计划不同时子集可能错位，漏通知镜像
        conn.executemany("DELETE FROM kv WHERE ns=? AND key=?", rows)
        for ns, key in rows:
            ctx.notify_kv(ns, key, None, None, deleted=True)
        return len(rows)


@dataclass(frozen=True)
class OutboxAddOp:
    """向 outbox 待发队列追加一条北向消息。

    payload 须在提交完成前保持不可变（库在存储线程事务内才编码，commit 后原地
    修改会污染落库值）。id 由 ``task_state`` 私有键 ``__outbox_id`` 计数器在存储
    线程事务内显式分配，不依赖裸 rowid：outbox_prune 删行后 SQLite 会复用已删除
    编号（无 AUTOINCREMENT 时空表从 1 重来），发送方残留的 ``OutboxDoneOp(id)``
    引用可能错标新条目、把未发送消息标记为已发送。计数器首次建立时取表内最大
    id + 1，兼容存量库零迁移；此后每次 +1，删除条目不影响单调性。
    """

    topic: str
    payload: Any = None
    next_at: int | None = None

    def apply(self, conn: Any, ctx: Any) -> OutboxId:
        now = now_ms()
        row = conn.execute("SELECT watermark FROM task_state WHERE task=?", (_OUTBOX_ID_KEY,)).fetchone()
        if row is None:
            outbox_id = int(conn.execute("SELECT COALESCE(MAX(id),0)+1 FROM outbox").fetchone()[0])
        else:
            outbox_id = int(row[0]) + 1
        conn.execute(
            "INSERT INTO task_state(task, watermark) VALUES(?,?) "
            "ON CONFLICT(task) DO UPDATE SET watermark=excluded.watermark",
            (_OUTBOX_ID_KEY, outbox_id),
        )
        conn.execute(
            "INSERT INTO outbox(id, topic, payload, state, attempts, next_at, created_at) VALUES(?,?,?,0,0,?,?)",
            (outbox_id, self.topic, encode_value(self.payload), self.next_at, now),
        )
        return OutboxId(outbox_id)


@dataclass(frozen=True)
class OutboxDoneOp:
    """把 outbox 条目标记为已发送（state=1）。

    只作用于待发送条目（``state=0``）：重复 done / 对已失败条目 done 均命中 0 行，
    返回命中数供调用方检测重复标记。"""

    outbox_id: OutboxId

    def apply(self, conn: Any, ctx: Any) -> int:
        cur = conn.execute("UPDATE outbox SET state=1 WHERE id=? AND state=0", (self.outbox_id,))
        return max(cur.rowcount, 0)


@dataclass(frozen=True)
class OutboxRetryOp:
    """把发送失败的 outbox 条目推迟重试：``attempts``+1 并更新 ``next_at``（state 保持 0）。

    退避间隔由调用方计算（如指数退避）；条目到点后重新出现在
    ``Store.read_outbox_pending`` 结果中。只作用于待发送条目，返回命中数。
    """

    outbox_id: OutboxId
    next_at: int

    def apply(self, conn: Any, ctx: Any) -> int:
        cur = conn.execute(
            "UPDATE outbox SET attempts=attempts+1, next_at=? WHERE id=? AND state=0",
            (self.next_at, self.outbox_id),
        )
        return max(cur.rowcount, 0)


@dataclass(frozen=True)
class OutboxFailOp:
    """把重试超限的 outbox 条目标记为失败终态（state=2），可附失败原因。

    ``last_error`` 随终态落库供运维排查；不再参与投递，留待按 topic 查询、
    由 ``outbox_prune`` 到期清理。只作用于待发送条目（不复活已发送条目），返回命中数。
    """

    outbox_id: OutboxId
    last_error: str | None = None

    def apply(self, conn: Any, ctx: Any) -> int:
        cur = conn.execute(
            "UPDATE outbox SET state=2, last_error=? WHERE id=? AND state=0",
            (self.last_error, self.outbox_id),
        )
        return max(cur.rowcount, 0)


@dataclass(frozen=True)
class OutboxRequeueOp:
    """把失败终态（state=2）的 outbox 条目重置回待发送（state=0），用于人工重投。

    根因修复后由运维/应用触发：清空 ``last_error``、``attempts`` 归零、
    ``next_at`` 置空、``created_at`` 刷新为重投时刻——全新投递周期，重试上限与
    ``outbox_prune`` 保留期均从头计（否则重投后再失败会被立即清理，运维无排查
    窗口；重投前如需追溯上次失败原因，先经 ``store.read`` 查看该条目）。只作用
    于失败终态条目（不影响待发送与已发送），返回命中数。
    """

    outbox_id: OutboxId

    def apply(self, conn: Any, ctx: Any) -> int:
        cur = conn.execute(
            "UPDATE outbox SET state=0, last_error=NULL, attempts=0, next_at=NULL, created_at=? "
            "WHERE id=? AND state=2",
            (now_ms(), self.outbox_id),
        )
        return max(cur.rowcount, 0)
