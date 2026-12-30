"""库内任务：``Tasks``（design.md §4.6）。

库不起定时器。对外暴露一组具名、增量、可续跑的任务，由应用调度触发：

- ``drop_expired``：按保留期清理——原始按天表整表 DROP；降采样表按 (series_id, ts)
  主键前缀逐点位小批删除，跨调用记水位可续跑；
- ``rollup_1m / rollup_5m / rollup_1h``：从细粒度向粗粒度求平均，只处理已结束的桶，
  水位记在 ``task_state``，每调用最多处理 ``max_buckets`` 个桶、写入不超过 ``max_rows`` 行；
- ``kv_sweep``：按 ``expire_at`` 索引清扫过期 KV；
- ``dlq_prune``：按 ``created_at`` 清理过期死信；
- ``event_prune``：按消费位点清理事件——只删「该 stream 全部消费者都已确认」的事件，
  无消费者的 stream 不删（未来从头消费不可丢数据）；清理后的历史不可再 replay，
  删除行数受单次预算约束（可续跑）；
- ``outbox_prune``：清理已终结（已发送 state=1 / 失败 state=2）且超过保留期的
  outbox 条目；待发送（state=0）永不清理。

Tasks 属**存储层组件**（与 store.py / ops.py 同层，SQL 在此是合法的）：
换后端时随实现层一并替换；门面层只有 Bus / Store / DurableLog / Kv。
所有任务都通过 ``Store`` 在存储线程的一个事务里执行，一次调用 = 一个小事务，做完让出。
"""

from __future__ import annotations

import sqlite3
from datetime import date
from typing import Any, Literal

from ._util import DAY_MS, date_to_ms, day_key, day_key_to_date, now_ms, parse_day_table
from .metrics import safe_count
from .ops import KvSweepOp
from .store import Store
from .types import Durability

# 任务名 -> (源类型, 目标表, 桶宽 ms)；源类型 "raw" 表示按天分表，其余是单表名
_ROLLUP: dict[str, tuple[str, str, int]] = {
    "rollup_1m": ("raw", "sample_1m", 60_000),
    "rollup_5m": ("sample_1m", "sample_5m", 300_000),
    "rollup_1h": ("sample_5m", "sample_1h", 3_600_000),
}

_TASK_NAMES = {"drop_expired", "rollup_1m", "rollup_5m", "rollup_1h", "kv_sweep", "dlq_prune", "event_prune", "outbox_prune"}

# 任务名的类型白名单：拼写错误在类型检查期即报错，并附带 IDE 自动补全；
# 运行时白名单校验保留，兜住动态调用（getattr / 字符串拼接）场景
TaskName = Literal[
    "drop_expired", "rollup_1m", "rollup_5m", "rollup_1h",
    "kv_sweep", "dlq_prune", "event_prune", "outbox_prune",
]

# rollup 单条聚合查询最多覆盖的桶数：2000 点时单片 ≈ 3.2 万行，防止单条查询撑爆事务
_AGG_CHUNK = 16


class Tasks:
    """由应用调度的增量任务集合。"""

    def __init__(self, store: Store) -> None:
        self._store = store
        self._metrics = store.metrics

    # ------------------------------------------------------------------
    # 保留期清理
    # ------------------------------------------------------------------
    async def drop_expired(self, *, max_series_per_call: int = 32) -> dict[str, int]:
        """清理超过保留期的数据。

        返回各层处理量：``raw`` 为 DROP 的表数，``1m/5m/1h`` 为删除的行数。
        单次调用只处理至多 ``max_series_per_call`` 个点位，未完成的部分记在
        ``task_state`` 水位里，下次调用接着跑（再次调用即可）。
        """
        return await self._store.run_in_store(lambda conn: self._drop_expired_conn(conn, max_series_per_call))

    def _drop_expired_conn(self, conn: sqlite3.Connection, max_series_per_call: int) -> dict[str, int]:
        r = self._store.retention
        today_ms = now_ms() // DAY_MS * DAY_MS  # 单次取时：双调在跨 UTC 午夜时会混用两个时刻
        out: dict[str, int] = {"raw": 0, "1m": 0, "5m": 0, "1h": 0}

        # 1) 原始数据：按天表整表 DROP（不做行级 DELETE）
        if r.raw_days is not None:
            cutoff_day: date = _day_of(today_ms - max(r.raw_days - 1, 0) * DAY_MS)
            tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
            for name in tables:
                d = parse_day_table(name)
                if d is not None and d < cutoff_day:
                    conn.execute(f"DROP TABLE IF EXISTS {name}")
                    out["raw"] += 1
            if out["raw"]:
                self._store.invalidate_day_table_cache()

        # 2) 降采样表：按 (series_id, ts) 主键前缀逐点位小批删除，可续跑
        for key, table, keep_days in (
            ("1m", "sample_1m", r.keep_1m_days),
            ("5m", "sample_5m", r.keep_5m_days),
            ("1h", "sample_1h", r.keep_1h_days),
        ):
            if keep_days is None:
                continue  # None = 永久保留
            cutoff_ts = today_ms - max(keep_days - 1, 0) * DAY_MS
            out[key] = self._prune_table(conn, key, table, cutoff_ts, max_series_per_call)

        return out

    def _prune_table(
        self, conn: sqlite3.Connection, key: str, table: str, cutoff_ts: int, budget: int
    ) -> int:
        task = f"prune_{key}"
        row = conn.execute("SELECT watermark FROM task_state WHERE task=?", (task,)).fetchone()
        last_series = int(row[0]) if row is not None and row[0] is not None else -1

        if budget <= 0:
            return 0
        ids = [
            r[0]
            for r in conn.execute(
                f"SELECT DISTINCT series_id FROM {table} WHERE series_id > ? ORDER BY series_id LIMIT ?",
                (last_series, budget),
            ).fetchall()
        ]
        deleted = 0
        for sid in ids:
            cur = conn.execute(f"DELETE FROM {table} WHERE series_id=? AND ts < ?", (sid, cutoff_ts))
            deleted += max(cur.rowcount, 0)

        if len(ids) < budget:
            # 本表已扫完：清掉水位，下次从头开始
            conn.execute("DELETE FROM task_state WHERE task=?", (task,))
        else:
            self._set_watermark(conn, task, int(ids[-1]))
        return deleted

    # ------------------------------------------------------------------
    # 降采样
    # ------------------------------------------------------------------
    async def rollup_1m(self, *, max_buckets: int = 5000, max_rows: int = 50_000) -> int:
        return await self._rollup("rollup_1m", max_buckets, max_rows)

    async def rollup_5m(self, *, max_buckets: int = 5000, max_rows: int = 50_000) -> int:
        return await self._rollup("rollup_5m", max_buckets, max_rows)

    async def rollup_1h(self, *, max_buckets: int = 5000, max_rows: int = 50_000) -> int:
        return await self._rollup("rollup_1h", max_buckets, max_rows)

    async def _rollup(self, task: str, max_buckets: int, max_rows: int) -> int:
        return await self._store.run_in_store(lambda conn: self._rollup_conn(conn, task, max_buckets, max_rows))

    def _rollup_conn(self, conn: sqlite3.Connection, task: str, max_buckets: int, max_rows: int) -> int:
        src_kind, dst, bucket_ms = _ROLLUP[task]
        now = now_ms()
        # 只处理已结束、且留出一个桶沉降期的完整桶
        cutoff = now - (now % bucket_ms) - bucket_ms
        row = conn.execute("SELECT watermark FROM task_state WHERE task=?", (task,)).fetchone()
        watermark = int(row[0]) if row is not None and row[0] is not None else 0
        if cutoff <= watermark or max_buckets <= 0 or max_rows <= 0:
            return 0

        written = 0
        budget = max_buckets
        pos = watermark
        truncated = False  # 行预算截断：还有桶未处理，水位必须停在已完整写入的桶边界

        if src_kind == "raw":
            days = sorted(
                (d, name) for name in _list_tables(conn) if (d := parse_day_table(name)) is not None
            )
            for d, name in days:
                if budget <= 0 or written >= max_rows or pos >= cutoff or truncated:
                    break
                day_start = date_to_ms(d)
                lo = max(pos, day_start)
                hi = min(cutoff, day_start + DAY_MS)
                if hi <= lo:
                    continue
                buckets = self._buckets(conn, name, bucket_ms, lo, hi, budget)
                if not buckets:
                    pos = hi
                    continue
                w, pos, used, truncated = self._aggregate_buckets(
                    conn, name, dst, bucket_ms, lo, buckets, max_rows - written
                )
                written += w
                budget -= used
        else:
            while budget > 0 and written < max_rows and not truncated:
                buckets = self._buckets(conn, src_kind, bucket_ms, pos, cutoff, budget)
                if not buckets:
                    break
                w, pos, used, truncated = self._aggregate_buckets(
                    conn, src_kind, dst, bucket_ms, pos, buckets, max_rows - written
                )
                written += w
                budget -= used

        # 预算耗尽或行预算截断说明本次没跑完：水位停在 pos（最后完整桶边界），下次接着跑（§4.5）
        exhausted = budget <= 0 or written >= max_rows or truncated
        new_wm = pos if exhausted else cutoff
        if new_wm > watermark:
            self._set_watermark(conn, task, new_wm)
        return written

    @staticmethod
    def _buckets(
        conn: sqlite3.Connection, table: str, bucket_ms: int, lo: int, hi: int, limit: int
    ) -> list[int]:
        return [
            int(r[0])
            for r in conn.execute(
                f"SELECT DISTINCT (ts / ?) * ? FROM {table} WHERE ts >= ? AND ts < ? ORDER BY 1 LIMIT ?",
                (bucket_ms, bucket_ms, lo, hi, limit),
            ).fetchall()
        ]

    @staticmethod
    def _aggregate_buckets(
        conn: sqlite3.Connection,
        src: str,
        dst: str,
        bucket_ms: int,
        lo: int,
        bucket_starts: list[int],
        max_rows: int,
    ) -> tuple[int, int, int, bool]:
        """按桶分片聚合（每片 ≤ _AGG_CHUNK 个桶），返回 (写入行数, 新水位, 已消费桶数, 是否因行预算截断)。

        以「整桶」为行预算的原子单位：水位只推进到已完整写入的桶边界，绝不因截断行而
        漏掉桶内部分 series。仅当加入某桶会超出 ``max_rows`` 且本次已写入过桶时停止；
        首桶即使自身超出预算也照写（最小可续跑单位 = 1 桶，避免预算小于单桶行数时
        水位永不推进）。未消费的桶留给下次调用（§4.5 小事务约束）。
        """
        written = 0
        pos = lo
        used = 0
        for i in range(0, len(bucket_starts), _AGG_CHUNK):
            chunk = bucket_starts[i : i + _AGG_CHUNK]
            c_lo = max(lo, chunk[0])
            c_hi = chunk[-1] + bucket_ms
            rows = conn.execute(
                f"SELECT (ts / ?) * ? AS b, series_id, AVG(value) FROM {src} "
                "WHERE ts >= ? AND ts < ? GROUP BY b, series_id ORDER BY b",
                (bucket_ms, bucket_ms, c_lo, c_hi),
            ).fetchall()
            # 结果按桶 b 排序，按桶归组后逐桶判断行预算
            groups: dict[int, list[tuple[int, int, float]]] = {}
            for b, sid, avg in rows:
                groups.setdefault(int(b), []).append((sid, b, avg))
            for bs in chunk:
                grp = groups.get(bs, [])
                if written > 0 and written + len(grp) > max_rows:
                    return written, pos, used, True  # 水位停在本桶之前（pos 为上一桶边界）
                if grp:
                    conn.executemany(f"INSERT OR REPLACE INTO {dst}(series_id, ts, value) VALUES(?,?,?)", grp)
                    written += len(grp)
                used += 1
                pos = bs + bucket_ms
        return written, pos, used, False

    @staticmethod
    def _set_watermark(conn: sqlite3.Connection, task: str, value: int) -> None:
        conn.execute(
            "INSERT INTO task_state(task, watermark) VALUES(?,?) "
            "ON CONFLICT(task) DO UPDATE SET watermark=excluded.watermark",
            (task, value),
        )

    # ------------------------------------------------------------------
    # KV 清扫 / DLQ 清理
    # ------------------------------------------------------------------
    async def kv_sweep(self, *, max_rows: int = 5000) -> int:
        """清扫过期 KV；被删键随同一事务通知内存镜像与订阅者（镜像保持有界）。

        单事务最多删除 ``max_rows`` 个键：返回值等于 ``max_rows`` 时可能仍有
        残留，再次调用即可清完。
        """
        result = await self._store.commit([KvSweepOp(max_rows)], Durability.NORMAL)
        n = int(result.results[0])
        if n:
            safe_count(self._metrics, "kv.expired", n)
        return n

    async def dlq_prune(self, *, older_than_days: int = 30, max_rows: int = 50_000) -> int:
        """清理超过保留期的死信，单事务最多 ``max_rows`` 行。

        返回本次删除行数；等于 ``max_rows`` 时可能仍有残留，再次调用即可。
        """
        return await self._store.run_in_store(
            lambda conn: self._dlq_prune_conn(conn, older_than_days, max_rows)
        )

    def _dlq_prune_conn(self, conn: sqlite3.Connection, older_than_days: int, max_rows: int) -> int:
        if max_rows <= 0:
            return 0
        cutoff = now_ms() - older_than_days * DAY_MS
        cur = conn.execute(
            "DELETE FROM dlq WHERE id IN (SELECT id FROM dlq WHERE created_at < ? LIMIT ?)",
            (cutoff, max_rows),
        )
        return max(cur.rowcount, 0)

    # ------------------------------------------------------------------
    # 事件流 / outbox 清理
    # ------------------------------------------------------------------
    async def event_prune(
        self, *, max_streams_per_call: int = 16, max_rows_per_call: int = 50_000
    ) -> int:
        """清理已被消费的事件：seq < 该 stream 全部消费者最小位点（``MIN(next_seq)``）。

        安全规则：
        - 没有任何 consumer 位点的 stream 一律不删（未来消费者需从头消费）；
        - 多消费者取最小位点，位点被 replay 重置后删除线随之回退；
        - 被清理的事件不可再 replay（与按天表 DROP 后样本不可回放同理）；
        - ``consumer_offset`` 位点行不自动清理（删位点 = 该流恢复从头消费）：
          消费者名单动态变化的应用请自行清理确认废弃的位点。

        单次调用最多处理 ``max_streams_per_call`` 个 stream（字典序分片），
        删除行数受 ``max_rows_per_call`` 预算约束（防超大事务/WAL，与 rollup 的
        ``max_rows`` 同型约定）：预算耗尽时水位停在未删完的 stream 之前，
        下次调用继续清理该 stream。未扫完的部分同样记在 ``task_state`` 水位
        （watermark 存 stream 名 TEXT，SQLite 动态类型）；整轮扫完自动清水位
        从头开始。返回本次删除的事件数。
        """
        return await self._store.run_in_store(
            lambda conn: self._event_prune_conn(conn, max_streams_per_call, max_rows_per_call)
        )

    def _event_prune_conn(self, conn: sqlite3.Connection, budget: int, max_rows: int) -> int:
        if budget <= 0 or max_rows <= 0:
            return 0
        task = "prune_event"
        row = conn.execute("SELECT watermark FROM task_state WHERE task=?", (task,)).fetchone()
        last_stream = row[0] if row is not None and row[0] is not None else None
        if last_stream is None:
            streams = [
                r[0]
                for r in conn.execute(
                    "SELECT DISTINCT stream FROM event ORDER BY stream LIMIT ?", (budget,)
                ).fetchall()
            ]
        else:
            streams = [
                r[0]
                for r in conn.execute(
                    "SELECT DISTINCT stream FROM event WHERE stream > ? ORDER BY stream LIMIT ?",
                    (last_stream, budget),
                ).fetchall()
            ]
        if not streams:
            conn.execute("DELETE FROM task_state WHERE task=?", (task,))
            return 0
        # 各 stream 的最小消费位点按本批流过滤聚合：consumer_offset 行数 =
        # 消费者×流（无界增长），结果集限定在本批 ≤ budget 个流，内存有界；
        # 流数超参数预算时分片查询（旧版 SQLite 变量上限 999）
        mins: dict[str, int] = {}
        step = 900
        for i in range(0, len(streams), step):
            chunk = streams[i : i + step]
            placeholders = ",".join("?" * len(chunk))
            mins.update(
                conn.execute(
                    f"SELECT stream, MIN(next_seq) FROM consumer_offset "
                    f"WHERE stream IN ({placeholders}) GROUP BY stream",
                    chunk,
                ).fetchall()
            )
        deleted = 0
        remaining = max_rows
        capped = -1  # 行数预算耗尽时所在的 stream 下标（-1 = 未耗尽）
        for i, stream in enumerate(streams):
            safe = mins.get(stream)
            if safe is None or safe <= 1:
                continue
            cur = conn.execute(
                "DELETE FROM event WHERE seq IN "
                "(SELECT seq FROM event WHERE stream=? AND seq<? LIMIT ?)",
                (stream, safe, remaining),
            )
            n = max(cur.rowcount, 0)
            deleted += n
            remaining -= n
            if remaining <= 0:
                capped = i
                break
        if capped == 0:
            # 本批第一个 stream 就耗尽预算：清水位从头重扫，下次继续清理该 stream
            # （已删过的 stream 重扫幂等：残留为 0 行的 DELETE 代价可忽略）
            conn.execute("DELETE FROM task_state WHERE task=?", (task,))
        elif capped > 0:
            self._set_watermark(conn, task, streams[capped - 1])
        elif len(streams) < budget:
            conn.execute("DELETE FROM task_state WHERE task=?", (task,))
        else:
            self._set_watermark(conn, task, streams[-1])
        return deleted

    async def outbox_prune(self, *, older_than_days: int = 7, max_rows: int = 50_000) -> int:
        """清理已终结（已发送 state=1 / 失败 state=2）且超过保留期的 outbox 条目；
        待发送（state=0）永不清理。保留期按**当前投递周期起点**（created_at：入队
        或最近一次重投时刻）计——requeue 重投会重新计时；长退避策略的应用请相应
        调大 ``older_than_days``。失败终态条目是运维信号，保留期内按 topic 可查
        （含 ``last_error``）。

        单事务最多删除 ``max_rows`` 行：返回值等于 ``max_rows`` 时可能仍有残留，
        再次调用即可清完（宕机恢复后集中超限的积压靠多次调用分摊，不形成超大事务）。"""
        return await self._store.run_in_store(
            lambda conn: self._outbox_prune_conn(conn, older_than_days, max_rows)
        )

    def _outbox_prune_conn(self, conn: sqlite3.Connection, older_than_days: int, max_rows: int) -> int:
        if max_rows <= 0:
            return 0
        cutoff = now_ms() - older_than_days * DAY_MS
        cur = conn.execute(
            "DELETE FROM outbox WHERE id IN "
            "(SELECT id FROM outbox WHERE state IN (1,2) AND created_at < ? LIMIT ?)",
            (cutoff, max_rows),
        )
        return max(cur.rowcount, 0)

    # ------------------------------------------------------------------
    # 统一调度入口
    # ------------------------------------------------------------------
    async def run(self, name: TaskName, **kwargs: Any) -> Any:
        """按名字执行任务：drop_expired / rollup_1m / rollup_5m / rollup_1h / kv_sweep / dlq_prune / event_prune / outbox_prune。"""
        if name not in _TASK_NAMES:
            raise ValueError(f"未知任务: {name}")
        return await getattr(self, name)(**kwargs)


def _list_tables(conn: sqlite3.Connection) -> list[str]:
    return [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]


def _day_of(ts_ms: int) -> date:
    return day_key_to_date(day_key(ts_ms))
