"""Store：唯一写入口。单写者线程 + 攒批 + FULL 插队 + checkpoint 归属。

对应 design.md §4.2 / §6：

- 所有写操作在存储线程的唯一读写连接上执行；
- 攒批：100ms 或 500 条先到者触发；
- FULL 插队：不等待批次窗口，立刻把队列中已有 ops 与本批合并为一个事务，
  以 ``synchronous=FULL`` 提交（同批 NORMAL 随之升档，只增强不削弱）；
- 只有存储线程发起 checkpoint；读连接 ``wal_autocheckpoint=0`` 且只做短读事务；
- 有界事务队列：满时 ``offer()`` 返回 False、``commit()`` 抛 ``StoreBusy``。
"""

from __future__ import annotations

import asyncio
import os
import shutil
import sqlite3
import threading
import time
from collections import deque
from typing import Any, Callable, Sequence, TypeVar, cast

from . import compat
from ._codec import decode_value
from ._util import day_key, now_ms
from .errors import SluiceTimeout, SqliteVersionError, StoreBusy, StoreClosed, StoreWriteError
from .metrics import Metrics, NullMetrics, safe_count, safe_observe
from .ops import SampleOp
from .readpool import ReadPool
from .types import CommitResult, Durability

SCHEMA_VERSION = 2
_DAY_MS = 86_400_000
# read_samples 每条 UNION ALL 最多合并的按天表数：SQLite 复合 SELECT 默认上限 500 项、
# 变量数上限 999（旧版），200 张表 × 2 参数留足余量
_SAMPLE_QUERY_CHUNK = 200
# 单条查询参数总上限（2×表数 + series_ids 数）：旧版 SQLite（<3.32）默认变量上限 999，
# 留余量防超限；series_ids 超出预算自动分片查询后合并
_QUERY_PARAM_LIMIT = 900

T = TypeVar("T")

_BASE_DDL = (
    """CREATE TABLE IF NOT EXISTS series(
        id INTEGER PRIMARY KEY,
        key TEXT NOT NULL UNIQUE,
        meta TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS event(
        seq INTEGER PRIMARY KEY,
        stream TEXT NOT NULL,
        kind TEXT NOT NULL,
        ts INTEGER NOT NULL,
        payload
    )""",
    "CREATE INDEX IF NOT EXISTS idx_event_stream ON event(stream, seq)",
    """CREATE TABLE IF NOT EXISTS kv(
        ns TEXT NOT NULL,
        key TEXT NOT NULL,
        value,
        expire_at INTEGER,
        PRIMARY KEY(ns, key)
    ) WITHOUT ROWID""",
    "CREATE INDEX IF NOT EXISTS idx_kv_expire ON kv(expire_at) WHERE expire_at IS NOT NULL",
    """CREATE TABLE IF NOT EXISTS consumer_offset(
        consumer TEXT NOT NULL,
        stream TEXT NOT NULL,
        next_seq INTEGER NOT NULL DEFAULT 1,
        attempts INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY(consumer, stream)
    ) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS dlq(
        id INTEGER PRIMARY KEY,
        consumer TEXT NOT NULL,
        stream TEXT NOT NULL,
        seq INTEGER NOT NULL,
        error TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        created_at INTEGER NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS outbox(
        id INTEGER PRIMARY KEY,
        topic TEXT NOT NULL,
        payload,
        state INTEGER NOT NULL DEFAULT 0,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_at INTEGER,
        created_at INTEGER NOT NULL,
        last_error TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS sample_1m(
        series_id INTEGER NOT NULL, ts INTEGER NOT NULL, value REAL,
        PRIMARY KEY(series_id, ts)
    ) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS sample_5m(
        series_id INTEGER NOT NULL, ts INTEGER NOT NULL, value REAL,
        PRIMARY KEY(series_id, ts)
    ) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS sample_1h(
        series_id INTEGER NOT NULL, ts INTEGER NOT NULL, value REAL,
        PRIMARY KEY(series_id, ts)
    ) WITHOUT ROWID""",
    # task_state.watermark 虽声明 INTEGER，但为动态类型列：各任务水位一般为整数，
    # prune_event 的分片水位存 stream 名 TEXT（非 STRICT 表允许，见 Tasks.event_prune）
    """CREATE TABLE IF NOT EXISTS task_state(
        task TEXT PRIMARY KEY,
        watermark INTEGER
    ) WITHOUT ROWID""",
)


class Retention:
    """保留策略默认值（design.md §5.3）。

    任一 ``*_days`` 传 ``None`` 表示该层永久保留（原始层 ``raw_days`` 同样支持）。
    保留期仅控制清理行为；汇总数据内容由应用调度 rollup 任务生成，库不内置。
    """

    def __init__(
        self,
        raw_days: int | None = 7,
        keep_1m_days: int | None = 30,
        keep_5m_days: int | None = 180,
        keep_1h_days: int | None = None,
    ) -> None:
        self.raw_days = raw_days
        self.keep_1m_days = keep_1m_days
        self.keep_5m_days = keep_5m_days
        self.keep_1h_days = keep_1h_days  # None 表示永久


class _Pending:
    __slots__ = ("ops", "durability", "future", "loop", "enqueued_at", "op_count")

    def __init__(self, ops: tuple[Any, ...], durability: Durability, future: Any, loop: Any) -> None:
        self.ops = ops
        self.durability = durability
        self.future = future
        self.loop = loop
        self.enqueued_at = time.perf_counter()
        self.op_count = len(ops)


class _StoreContext:
    """传给 Op.apply 的上下文：事务内可用的服务。"""

    __slots__ = ("store", "kv_notifications")

    def __init__(self, store: "Store") -> None:
        self.store = store
        self.kv_notifications: list[tuple[str, str, Any, int | None, bool]] = []

    def ensure_day_table(self, conn: sqlite3.Connection, key: str) -> str:
        return self.store._ensure_day_table_conn(conn, key)

    def notify_kv(self, ns: str, key: str, value: Any, expire_at: int | None, deleted: bool) -> None:
        self.kv_notifications.append((ns, key, value, expire_at, deleted))


class _CallableOp:
    """把任意函数包装成 op 在存储线程（事务内）执行。"""

    __slots__ = ("fn",)

    def __init__(self, fn: Callable[[sqlite3.Connection], Any]) -> None:
        self.fn = fn

    def apply(self, conn: sqlite3.Connection, ctx: Any) -> Any:
        return self.fn(conn)


class Store:
    """存储门面。构造后即完成版本自检与 schema 初始化。"""

    def __init__(
        self,
        path: str,
        *,
        batch_interval_ms: int = 100,
        batch_max_ops: int = 500,
        max_queued_ops: int = 10_000,
        max_queued_tasks: int = 32,
        full_timeout_ms: float | None = None,
        full_timeout_max_s: float = 5.0,
        checkpoint_interval_s: float = 30.0,
        checkpoint_wal_bytes: int = 2 * 1024 * 1024,
        wal_fsync_bytes: int = 65_536,  # 0 = 关闭水位 fsync（None 不是合法值，运行时会 TypeError）
        min_free_bytes: int = 0,
        read_pool_size: int = 2,
        metrics: Metrics | None = None,
        allow_old_sqlite: bool = False,
        retention: Retention | None = None,
    ) -> None:
        self.path = path
        self.batch_interval_s = batch_interval_ms / 1000.0
        self.batch_max_ops = batch_max_ops
        self.max_queued_ops = max_queued_ops
        self.max_queued_tasks = max_queued_tasks
        # FULL 超时（design Q7 标定自动化）：None=自适应——存储线程实测 FULL 端到端
        # p99 × 4，50ms 起步下限、full_timeout_max_s 上限；显式数值=钉死（禁用自适应）
        self._full_timeout_pinned_s: float | None = None
        self._full_timeout_effective_s = 0.05  # 起步值 = 设计暂定的 50ms
        self.full_timeout_max_s = full_timeout_max_s
        self._full_lat: deque[float] = deque(maxlen=128)
        if full_timeout_ms is not None:
            self._full_timeout_pinned_s = full_timeout_ms / 1000.0
            self._full_timeout_effective_s = self._full_timeout_pinned_s
        # 自上次成功 checkpoint 以来的估计 WAL 字节（checkpoint 触发依据）。
        # 不能用 WAL 文件大小：PASSIVE checkpoint 后文件是高水位不回落，
        # 按文件大小触发会在首次越阈后退化成「每批一次 checkpoint」
        self._bytes_since_checkpoint = 0
        self.checkpoint_interval_s = checkpoint_interval_s
        self.checkpoint_wal_bytes = checkpoint_wal_bytes
        self.wal_fsync_bytes = wal_fsync_bytes
        self.min_free_bytes = min_free_bytes
        self.metrics: Metrics = metrics or NullMetrics()
        self.retention = retention or Retention()

        version = sqlite3.sqlite_version
        version_safe = compat.is_wal_reset_safe(version)
        if not version_safe and not allow_old_sqlite:
            raise SqliteVersionError(
                f"SQLite {version} 含 WAL-reset 缺陷（修复于 3.51.3，回移 3.44.6 / 3.50.7；"
                "已撤回的 3.52.0 亦不安全）；"
                "如确需运行请显式传 allow_old_sqlite=True（本库结构上只在存储线程 checkpoint）"
            )
        # 降级模式（design §11-Q6）：旧版本时仅存储线程持有连接，读也经存储线程排队
        self._single_conn_mode = not version_safe

        self._conn: sqlite3.Connection | None = None
        self._pool: ReadPool | None = None
        self._cv = threading.Condition()
        self._queue: deque[_Pending] = deque()
        # 库内任务片独立队列（run_in_store）：遥测优先，任务让位，防大事务挤压攒批窗口
        self._task_queue: deque[_Pending] = deque()
        self._queued_ops = 0
        self._queued_task_ops = 0
        self._batches_since_task = 0
        self._full_pendings = 0
        self._bytes_unflushed = 0
        self._closed = False
        self._closing = False
        self._ready = threading.Event()
        self._init_error: BaseException | None = None
        self._last_checkpoint = time.monotonic()
        self._day_tables: set[str] = set()
        self._kv_sinks: list[Callable[[list[Any]], None]] = []
        self._kv_listener_lock = threading.Lock()
        self._worker = threading.Thread(target=self._run, name="sluice-store", daemon=True)
        self._worker.start()
        self._ready.wait()
        if self._init_error is not None:
            raise self._init_error
        if self._single_conn_mode:
            self._pool = None  # 降级模式：不创建读线程池
        else:
            try:
                self._pool = ReadPool(path, read_pool_size)
            except BaseException:
                # 构造失败（如 read_pool_size 非法）：写线程已启动并持有连接，
                # 调用方拿不到 Store 实例，必须在此收口，避免线程与连接泄漏。
                self._closing = True
                with self._cv:
                    self._cv.notify_all()
                self._worker.join(timeout=10)
                raise

    # ------------------------------------------------------------------
    # 存储线程主循环
    # ------------------------------------------------------------------
    def _run(self) -> None:
        try:
            self._open_conn()
            self._migrate()
        except BaseException as exc:  # noqa: BLE001 - 初始化失败要让构造方看到
            self._init_error = exc
            self._close_conn()  # 先释放写连接再放行构造线程（新-6）：否则 ready 放行与关闭存在竞态，文件仍被占用
            self._ready.set()
            return
        self._ready.set()

        while True:
            try:
                batch = self._collect()
                if batch is None:
                    break
                if batch:
                    self._flush(batch)
                self._maybe_wal_fsync()
                self._maybe_checkpoint()
            except BaseException as exc:  # noqa: BLE001 - 写线程不允许死掉
                # 兜底：唤醒仍在排队的等待者并清空队列，避免 commit() 永久悬挂
                self._count("store.worker_error")
                self._fail_waiting(exc)
        self._close_conn()

    def _open_conn(self) -> None:
        conn = sqlite3.connect(self.path, timeout=10.0, isolation_level=None, check_same_thread=True)
        conn.execute("PRAGMA journal_mode=WAL")
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        if str(mode).lower() != "wal":
            raise RuntimeError(f"无法进入 WAL 模式（当前 {mode}）")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA wal_autocheckpoint=0")  # checkpoint 只由存储线程发起
        conn.execute("PRAGMA journal_size_limit=8388608")  # WAL 截断上限（§7：只管上限，不管增长）
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        self._conn = conn

    def _migrate(self) -> None:
        conn = self._conn
        assert conn is not None
        current = conn.execute("PRAGMA user_version").fetchone()[0]
        has_tables = conn.execute("SELECT count(*) FROM sqlite_master WHERE type='table'").fetchone()[0] > 0
        if current == SCHEMA_VERSION:
            pass
        elif current == 0 and not has_tables:
            conn.execute("BEGIN IMMEDIATE")
            for ddl in _BASE_DDL:
                conn.execute(ddl)
            conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            conn.execute("COMMIT")
        elif current < SCHEMA_VERSION:
            # 已有库要升级：先做一致快照（WAL 下不能直接拷文件）
            self._backup_before_migrate()
            conn.execute("BEGIN IMMEDIATE")
            for ddl in _BASE_DDL:
                conn.execute(ddl)
            if current < 2:
                # v1→v2：outbox 失败原因列（ALTER ADD COLUMN 免表重建）。
                # 按 table_info 判定而非无条件 ALTER：_BASE_DDL 已建好含该列的新表时
                # （如 v1 库缺 outbox 表、或上次迁移中断后重入），重复加列会报 duplicate column。
                cols = {r[1] for r in conn.execute("PRAGMA table_info(outbox)")}
                if "last_error" not in cols:
                    conn.execute("ALTER TABLE outbox ADD COLUMN last_error TEXT")
            conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            conn.execute("COMMIT")
            self._prune_migrate_backups()
        elif current > SCHEMA_VERSION:
            raise RuntimeError(f"数据库 user_version={current} 高于本库支持的 {SCHEMA_VERSION}")

        today = now_ms() // _DAY_MS
        conn.execute("BEGIN IMMEDIATE")
        for offset in (0, 1, 2):
            self._ensure_day_table_conn(conn, day_key((today + offset) * _DAY_MS))
        conn.execute("COMMIT")

    def _backup_before_migrate(self) -> None:
        conn = self._conn
        assert conn is not None
        need = 0
        for suffix in ("", "-wal", "-shm"):
            try:
                need += os.path.getsize(self.path + suffix)
            except OSError:
                pass
        free = self._disk_free_bytes()
        if free < 0:
            # 剩余空间无法确认（如网络盘 stat 失败）：放行但计量。备份失败会在
            # 迁移事务提交前抛错，user_version 未动，下次启动安全重试
            self._count("store.disk_free_unknown")
        elif free < need + 16 * 1024 * 1024:
            raise RuntimeError(
                f"磁盘剩余空间不足（迁移备份需 ≥{need + 16 * 1024 * 1024}B，仅剩 {free}B），拒绝迁移（design §10）"
            )
        backup_path = f"{self.path}.pre-migrate-{now_ms()}.bak"
        target = sqlite3.connect(backup_path)
        try:
            conn.backup(target)
        finally:
            target.close()

    def _prune_migrate_backups(self, keep: int = 3) -> None:
        """迁移成功后仅保留最近 ``keep`` 份迁移备份（本库自产的 .pre-migrate-*.bak）。

        备份是升级失败时的安全网，但无清理策略会随反复迁移累积占盘；时间戳在
        文件名内（等长毫秒数字），字典序即时间序。仅清理时间戳段为纯数字的
        自产备份——用户同前缀的手工文件不识别、不清理。删除失败静默忽略，
        不影响迁移结果。
        """
        directory = os.path.dirname(os.path.abspath(self.path))
        prefix = os.path.basename(self.path) + ".pre-migrate-"
        try:
            names = os.listdir(directory)
        except OSError:
            return
        own = [
            n
            for n in names
            if n.startswith(prefix) and n.endswith(".bak") and n[len(prefix):-4].isdigit()
        ]
        for old in sorted(own)[:-keep]:
            try:
                os.remove(os.path.join(directory, old))
            except OSError:
                pass

    def _ensure_day_table_conn(self, conn: sqlite3.Connection, key: str) -> str:
        name = f"sample_{key}"
        if name not in self._day_tables:
            conn.execute(
                f"CREATE TABLE IF NOT EXISTS {name}("
                "series_id INTEGER NOT NULL, ts INTEGER NOT NULL, value REAL, "
                "PRIMARY KEY(series_id, ts)) WITHOUT ROWID"
            )
            self._day_tables.add(name)
            if len(self._day_tables) > 64:
                self._day_tables.clear()
                self._day_tables.add(name)
        return name

    def invalidate_day_table_cache(self) -> None:
        """按天表存在性缓存整体失效（DROP 表之后由 Tasks 调用）。"""
        self._day_tables.clear()

    # ------------------------------------------------------------------
    # 批处理
    # ------------------------------------------------------------------
    def _collect(self) -> list[_Pending] | None:
        """在锁内收集一个批次；空列表表示空闲超时（用于定时 checkpoint）；None 表示关闭。

        调度规则：遥测队列优先；任务片只在遥测队列为空、或连续 4 个遥测批之后
        才执行一个（公平让位，防任务饥饿）。
        """
        with self._cv:
            while not self._queue and not self._task_queue and not self._closing:
                idle = self.checkpoint_interval_s - (time.monotonic() - self._last_checkpoint)
                idle = max(0.01, min(idle, 1.0))
                if not self._cv.wait(idle):
                    # 空闲醒来：返回空批，让主循环去检查是否需要 checkpoint（不重置计时）
                    return []
            if not self._queue and not self._task_queue and self._closing:
                return None
            if self._task_queue and self._full_pendings == 0 and (
                not self._queue or self._batches_since_task >= 4
            ):
                # 任务片单独成批：一个 run_in_store = 一个独立小事务（§4.5）。
                # 队列中已有 FULL 时任务必须让位——FULL 插队延迟不得被任务片拉长
                p = self._task_queue.popleft()
                self._queued_task_ops -= p.op_count
                self._batches_since_task = 0
                return [p]
            self._batches_since_task += 1  # 本轮继续让位给遥测
            first = self._queue[0]
            if first.durability is not Durability.FULL:
                deadline = first.enqueued_at + self.batch_interval_s
                while True:
                    if self._full_pendings > 0 or self._queued_ops >= self.batch_max_ops or self._closing:
                        break
                    remaining = deadline - time.perf_counter()
                    if remaining <= 0:
                        break
                    self._cv.wait(remaining)
            return self._take_locked()

    def _take_locked(self) -> list[_Pending]:
        """取出一批：遇到 FULL 即止（该批整批以 FULL 提交）。"""
        taken: list[_Pending] = []
        count = 0
        while self._queue:
            nxt = self._queue[0]
            if nxt.durability is Durability.FULL:
                taken.append(self._queue.popleft())
                self._queued_ops -= nxt.op_count
                self._full_pendings -= 1
                break
            if taken and count + nxt.op_count > self.batch_max_ops:
                break
            taken.append(self._queue.popleft())
            self._queued_ops -= nxt.op_count
            count += nxt.op_count
            if count >= self.batch_max_ops:
                break
        return taken

    def _flush(self, batch: list[_Pending]) -> None:
        conn = self._conn
        assert conn is not None
        is_full = any(p.durability is Durability.FULL for p in batch)
        all_ops: list[Any] = [op for p in batch for op in p.ops]
        # 纯样本批次按 (series_id, ts) 排序写入，提升按天表页局部性；其余批次严格保序
        order: list[int] | None = None
        if all_ops and all(isinstance(op, SampleOp) for op in all_ops):
            order = sorted(range(len(all_ops)), key=lambda i: (all_ops[i].series_id, all_ops[i].ts))
        t0 = time.perf_counter()
        ctx = _StoreContext(self)
        results: list[Any] = [None] * len(all_ops)
        error: BaseException | None = None
        try:
            if self.min_free_bytes > 0:
                free = self._disk_free_bytes()
                if 0 <= free < self.min_free_bytes:
                    raise RuntimeError(f"磁盘剩余空间不足：{free}B < 阈值 {self.min_free_bytes}B（design §7）")
            conn.execute(f"PRAGMA synchronous={'FULL' if is_full else 'NORMAL'}")
            conn.execute("BEGIN IMMEDIATE")
            if order is None:
                for i, op in enumerate(all_ops):
                    results[i] = op.apply(conn, ctx)
            else:
                # 纯样本批：按天表分组 executemany（一条 C 级语句写整组），
                # 免去逐行重建 SQL/天键的 Python 开销；组内保持 (series_id, ts) 排序
                day_cache: dict[int, str] = {}
                groups: dict[str, list[tuple[int, int, float]]] = {}
                for op in (all_ops[i] for i in order):
                    day = op.ts // _DAY_MS
                    tbl = day_cache.get(day)
                    if tbl is None:
                        tbl = ctx.ensure_day_table(conn, day_key(day * _DAY_MS))
                        day_cache[day] = tbl
                    groups.setdefault(tbl, []).append((op.series_id, op.ts, op.value))
                for tbl, rows in groups.items():
                    conn.executemany(
                        f"INSERT OR REPLACE INTO {tbl}(series_id, ts, value) VALUES(?,?,?)", rows
                    )
            conn.execute("COMMIT")
        except BaseException as exc:  # noqa: BLE001 - 整批失败要如实回传
            # 后端错误统一包装为 SluiceError 族（§2 后端可换：调用方不感知存储实现）；
            # 应用 op 抛出的异常原样透传
            if isinstance(exc, sqlite3.Error):
                wrapped = StoreWriteError(f"存储事务失败: {type(exc).__name__}: {exc}")
                wrapped.__cause__ = exc
                exc = wrapped
            error = exc
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            # 回滚可能把同批里新建的按天表也撤销了，清空存在性缓存避免下次跳过建表
            self._day_tables.clear()
            self._count("store.commit_fail")
        exec_us = (time.perf_counter() - t0) * 1e6

        if error is None:
            # 按 durability 分列：§4.2 的 20ms 目标只约束 NORMAL 批（FULL 批含 fsync 尾）
            self._observe("store.commit_exec_us", exec_us, durability="full" if is_full else "normal")
            if is_full:
                # 自适应标定样本：端到端口径（含队列/在途等待），与调用方体验一致；
                # 与调用方是否放弃等待无关（P2-6：exec 口径会在高负载下低估延迟）
                self._full_lat.append(
                    max(
                        (time.perf_counter() - p.enqueued_at) * 1e6
                        for p in batch
                        if p.durability is Durability.FULL
                    )
                )
                self._recalibrate_full_timeout()
            self._notify_kv(ctx.kv_notifications)
        else:
            ctx.kv_notifications.clear()

        offset = 0
        for p in batch:
            chunk = tuple(results[offset : offset + p.op_count])
            offset += p.op_count
            if error is None:
                # 写入量对 offer() 同样计数（遥测热路径正是 NORMAL 丢失窗口的计量对象）
                self._count("store.bytes_written", 48 * p.op_count)
                self._bytes_unflushed += 48 * p.op_count
                self._bytes_since_checkpoint += 48 * p.op_count
                if p.future is None or p.loop is None:
                    continue
                e2e_us = (time.perf_counter() - p.enqueued_at) * 1e6
                self._observe("store.commit_e2e_us", e2e_us, durability=p.durability.value)
                if p.durability is Durability.FULL:
                    self._observe("store.commit_full_us", e2e_us)
                self._deliver(p, CommitResult(results=chunk), None)
            else:
                if p.future is None or p.loop is None:
                    # offer() 无等待者：失败经 store.commit_fail / worker_error 指标暴露，
                    # 不回传调用方（P0-1：缺此守卫会打断整批回投，后续等待者永久悬挂）
                    continue
                self._deliver(p, None, error)

    def _deliver(self, p: _Pending, result: CommitResult | None, error: BaseException | None) -> None:
        if p.future is None or p.loop is None:
            return  # 非阻塞提交没有等待者（防御：绝不对 offer pending 回投）

        def _resolve() -> None:
            if p.future.done():
                return
            if error is not None:
                p.future.set_exception(error)
            else:
                p.future.set_result(result)

        try:
            p.loop.call_soon_threadsafe(_resolve)
        except RuntimeError:
            self._count("store.deliver_dropped")  # 事件循环已关闭，结果无处回投

    # ------------------------------------------------------------------
    # 指标安全封装：用户 Metrics 实现抛错不能拖垮存储线程
    # ------------------------------------------------------------------
    def _count(self, name: str, value: int = 1, **tags: Any) -> None:
        safe_count(self.metrics, name, value, **tags)

    def _observe(self, name: str, value: float, **tags: Any) -> None:
        safe_observe(self.metrics, name, value, **tags)

    def _fail_waiting(self, exc: BaseException) -> None:
        """兜底：清空两条事务队列并把所有等待中的 commit 调用者以同一错误唤醒。"""
        with self._cv:
            pending = list(self._queue) + list(self._task_queue)
            self._queue.clear()
            self._task_queue.clear()
            self._queued_ops = 0
            self._queued_task_ops = 0
            self._batches_since_task = 0
            self._full_pendings = 0
            self._bytes_unflushed = 0
            self._bytes_since_checkpoint = 0
        for p in pending:
            if p.future is not None and p.loop is not None:
                self._deliver(p, None, exc)

    def _recalibrate_full_timeout(self) -> None:
        """FULL 超时自适应（design Q7 标定自动化）。

        存储线程实测每次 FULL 提交的端到端时长（含在途事务等待与继承的 WAL
        刷盘量），阈值 = clamp(4×p99, 50ms 起步, full_timeout_max_s 上限)。
        阈值随设备与负载自动贴合，慢而健康的设备不再误报；真卡死仍受硬上限
        约束。样本与调用方是否放弃等待无关，超时后的真实时长同样进入样本，
        阈值随之自然抬升。
        """
        if self._full_timeout_pinned_s is not None or len(self._full_lat) < 8:
            return
        s = sorted(self._full_lat)
        p99 = s[int(round(0.99 * (len(s) - 1)))]
        effective = min(self.full_timeout_max_s, max(0.05, 4.0 * p99 / 1e6))
        if abs(effective - self._full_timeout_effective_s) > 1e-9:
            self._full_timeout_effective_s = effective
            self._observe("store.full_timeout_effective_us", effective * 1e6)

    # ------------------------------------------------------------------
    # KV 变更通知：提交成功后，在存储线程同步回调 sink（Kv 用它更新内存镜像）
    # ------------------------------------------------------------------
    def register_kv_sink(self, sink: Callable[[list[Any]], None]) -> None:
        with self._kv_listener_lock:
            self._kv_sinks.append(sink)

    def _notify_kv(self, notifications: list[tuple[str, str, Any, int | None, bool]]) -> None:
        if not notifications:
            return
        with self._kv_listener_lock:
            sinks = list(self._kv_sinks)
        for sink in sinks:
            try:
                sink(list(notifications))
            except Exception:  # noqa: BLE001 - 通知失败不能影响提交
                self._count("kv.notify_error")

    # ------------------------------------------------------------------
    # checkpoint（只由存储线程发起）
    # ------------------------------------------------------------------
    def _wal_size(self) -> int:
        try:
            return os.path.getsize(self.path + "-wal")
        except OSError:
            return 0

    def _disk_free_bytes(self) -> int:
        try:
            return shutil.disk_usage(os.path.dirname(os.path.abspath(self.path))).free
        except OSError:
            return -1

    def _maybe_wal_fsync(self) -> None:
        """攒批 WAL 水位 fsync：在批间间隙收口（design §4.2）。

        NORMAL 攒批不 fsync，FULL 提交会继承其积累的 WAL 刷盘量——水位 fsync
        把继承上界收敛到 ``wal_fsync_bytes``，FULL 尾延迟可控；同时把 NORMAL
        丢失窗口收紧为 min(checkpoint, 水位)——只增强不削弱。fsync 发生在
        批间间隙，不占用任何调用方事务。
        """
        if self.wal_fsync_bytes <= 0 or self._bytes_unflushed < self.wal_fsync_bytes:
            return
        conn = self._conn
        if conn is None:
            return
        t0 = time.perf_counter()
        try:
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("BEGIN IMMEDIATE")
            # 触碰一行产生提交帧，保证 COMMIT 真正 fsync 整个 WAL（含积累部分）
            conn.execute(
                "INSERT OR REPLACE INTO task_state(task, watermark) VALUES('__fsync__', ?)",
                (now_ms(),),
            )
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            return
        self._bytes_unflushed = 0
        self._observe("store.wal_fsync_us", (time.perf_counter() - t0) * 1e6)

    def _maybe_checkpoint(self) -> None:
        # 触发依据 = 自上次成功 checkpoint 以来的估计写入量（内容量）或时间间隔；
        # WAL 文件大小是高水位不回落，不能作触发依据（会退化成每批一次 checkpoint）
        now = time.monotonic()
        if (
            now - self._last_checkpoint < self.checkpoint_interval_s
            and self._bytes_since_checkpoint < self.checkpoint_wal_bytes
        ):
            return
        if self._full_pendings and (
            now - self._last_checkpoint < max(self.checkpoint_interval_s * 3, 1.0)
            and self._bytes_since_checkpoint < self.checkpoint_wal_bytes * 4
        ):
            # FULL 让位：checkpoint 摊销（约 10~15ms/次）不得计入等待中 FULL 的端到端
            # （60s 负载窗内 2 次 checkpoint 恰构成 p99 尾部）；上限防持续 FULL 流饿死，
            # 时间上限取 max(3×间隔, 1s)——interval=0 的激进配置也保留最少 1s 让位窗
            self._count("wal.checkpoint_deferred")
            return
        conn = self._conn
        if conn is None:
            return
        t0 = time.perf_counter()
        try:
            row = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        except sqlite3.Error:
            return
        self._last_checkpoint = now
        self._observe("wal.checkpoint_us", (time.perf_counter() - t0) * 1e6)
        # 记录 checkpoint 之后的实际 WAL 大小（被读者挡住时不会缩小）
        self._observe("wal.size_bytes", float(self._wal_size()))
        free = self._disk_free_bytes()
        if free >= 0:
            self._observe("store.disk_free_bytes", float(free))
        # PASSIVE 的 busy 恒为 0；有活跃读事务时 checkpointed < log（WAL 仅部分回填）。
        # 只有 checkpointed >= log 才代表完整回填成功，两个计数器才能清零。
        if row is None or row[0] or row[2] < row[1]:
            self._count("wal.checkpoint_blocked")
        else:
            # 完整回填成功：WAL 内容已落 DB 并 fsync，两个计数器清零
            self._bytes_unflushed = 0
            self._bytes_since_checkpoint = 0

    # ------------------------------------------------------------------
    # 写路径
    # ------------------------------------------------------------------
    def _enqueue(self, ops: Sequence[Any], durability: Durability, future: Any, loop: Any) -> None:
        ops = tuple(ops)
        n = len(ops)
        busy = False
        depth = -1
        with self._cv:
            if self._closing or self._closed:
                raise StoreClosed("Store 已关闭")
            if self._queued_ops + n > self.max_queued_ops:
                busy = True
            else:
                d = Durability(durability)
                self._queue.append(_Pending(ops, d, future, loop))
                if d is Durability.FULL:
                    self._full_pendings += 1
                self._queued_ops += n
                depth = len(self._queue)
                self._cv.notify_all()
        # 指标在锁外调用（depth 为锁内快照）：safe_* 只防异常不防慢，用户 Metrics
        # 实现走慢后端时不得持锁拖住存储线程 _collect 与其他生产者的入队热路径
        if busy:
            self._count("store.offer_rejected")
            raise StoreBusy("有界事务队列已满")
        if depth >= 0:
            self._observe("store.queue_depth", float(depth))

    async def commit(self, ops: Sequence[Any], durability: Durability = Durability.NORMAL) -> CommitResult:
        """提交一组 ops。一次 commit 是一个工作单元：全成或全不成。

        单次提交的 ops 数量受 ``max_queued_ops`` 约束（超限抛 ``StoreBusy``）——
        该参数同时是单事务规模的上限；确需一次原子写入海量 op 时显式调大它，
        并自行权衡事务/WAL 大小与 FULL 超时标定。
        """
        if self._closed:
            # 关闭契约先于空操作短路：已关闭的 store，任何提交（含空）都抛 StoreClosed
            raise StoreClosed("Store 已关闭")
        ops = tuple(ops)
        if not ops:
            return CommitResult()
        d = Durability(durability)
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[CommitResult] = loop.create_future()
        self._enqueue(ops, d, fut, loop)
        if d is Durability.FULL:
            try:
                return await asyncio.wait_for(fut, timeout=self._full_timeout_effective_s)
            except asyncio.TimeoutError:
                self._count("store.full_timeout")
                raise SluiceTimeout(
                    f"FULL 提交在 {self._full_timeout_effective_s * 1000:.0f}ms 内未确认落盘；结果未知，请按幂等重试"
                ) from None
        return await fut

    def offer(self, ops: Sequence[Any], durability: Durability = Durability.NORMAL) -> bool:
        """非阻塞提交（采集线程/热路径）：队列满返回 False；已关闭抛 StoreClosed（新-7：两种语义可区分）。"""
        if self._closed:
            raise StoreClosed("Store 已关闭")  # 先于空操作短路：与 commit 的关闭契约一致
        ops = tuple(ops)
        if not ops:
            return True
        try:
            self._enqueue(ops, Durability(durability), None, None)
            return True
        except StoreBusy:
            return False
        # StoreClosed 不捕获：与 commit 的关闭语义一致，停机时采集线程应停止而非退避

    def _enqueue_task(self, op: Any, future: Any, loop: Any) -> None:
        """任务片入队：独立有界队列，不占遥测的 max_queued_ops 预算。"""
        busy = False
        depth = -1
        with self._cv:
            if self._closing or self._closed:
                raise StoreClosed("Store 已关闭")
            if self._queued_task_ops + 1 > self.max_queued_tasks:
                busy = True
            else:
                self._task_queue.append(_Pending((op,), Durability.NORMAL, future, loop))
                self._queued_task_ops += 1
                depth = len(self._task_queue)
                self._cv.notify_all()
        # 与 _enqueue 同口径：指标在锁外调用（depth 为锁内快照）
        if busy:
            self._count("store.task_rejected")
            raise StoreBusy("库内任务队列已满")
        if depth >= 0:
            self._observe("store.task_queue_depth", float(depth))

    async def run_in_store(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """把一个只碰存储 conn 的函数交给存储线程执行。

        独立任务片（一个调用 = 一个事务），遥测优先：任务片在遥测队列为空
        或公平让位窗口到达时才执行。
        """
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[CommitResult] = loop.create_future()
        self._enqueue_task(_CallableOp(fn), fut, loop)
        result = await fut
        return cast("T", result.results[0] if result.results else None)

    def run_in_store_sync(self, fn: Callable[[sqlite3.Connection], T], timeout: float = 10.0) -> T:
        """启动期同步调用（不在事件循环线程中使用）。

        超时抛 ``TimeoutError``：操作仍可能稍后执行，结果未知（不静默吞结果）。
        """
        box: dict[str, Any] = {}
        done = threading.Event()

        def wrapper(conn: sqlite3.Connection) -> None:
            try:
                box["value"] = fn(conn)
            except BaseException as exc:  # noqa: BLE001
                box["error"] = exc
            finally:
                done.set()

        self._enqueue_task(_CallableOp(wrapper), None, None)
        if not done.wait(timeout=timeout):
            raise TimeoutError(f"run_in_store_sync 在 {timeout}s 内未完成；操作可能仍会执行，结果未知")
        if "error" in box:
            raise box["error"]
        # box 经 Any 中转（跨线程传值），类型信息在此显式接回
        return cast("T", box.get("value"))

    # ------------------------------------------------------------------
    # 读路径（读线程池；事件循环不持有 SQLite 连接）
    # ------------------------------------------------------------------
    async def read(self, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        """只读查询（事件循环线程不持有 SQLite 连接）。

        旧 SQLite 单连接降级模式下读请求经任务队列排队（上限 ``max_queued_tasks``）：
        读并发高时会收到 ``StoreBusy``，调用方按可重试错误处理。
        """
        if self._single_conn_mode:
            # 降级模式（design §11-Q6）：唯一连接在存储线程，读也排队执行
            rows: list[tuple[Any, ...]] = await self.run_in_store(
                lambda conn: _fetch_all(conn, sql, params)
            )
            return rows
        pool = self._pool
        if pool is None:
            raise StoreClosed("Store 已关闭")
        fut = pool.submit(lambda conn: _fetch_all(conn, sql, params))
        out: list[tuple[Any, ...]] = await asyncio.wrap_future(fut)
        return out

    async def read_samples(
        self,
        series_ids: Sequence[int] | None,
        start_ms: int,
        end_ms: int,
    ) -> list[tuple[Any, ...]]:
        """跨天查询原始样本，按天路由到 ``sample_YYYYMMDD`` 的 UNION ALL（design §5.2）。

        契约：必须提供 ``[start_ms, end_ms)`` 日期范围（左闭右开，UTC 毫秒），
        不带日期范围的跨天查询被 API 拒绝；``series_ids`` 为 None 查全部点位。
        series_ids 与表数共享单条查询的参数预算（旧版 SQLite 变量上限 999），
        超大点位数自动分片查询后合并。返回按 ts 升序的 (series_id, ts, value)。
        """
        if end_ms < start_ms:
            raise ValueError("read_samples 必须带日期范围且 end_ms >= start_ms（按天分表查询契约，design §5.2）")
        if series_ids is not None and not series_ids:
            return []
        first = (start_ms // _DAY_MS) * _DAY_MS
        last = (end_ms // _DAY_MS) * _DAY_MS
        day_tables: list[str] = []
        day = first
        while day <= last:
            day_tables.append(f"sample_{day_key(day)}")
            day += _DAY_MS

        def _query(conn: sqlite3.Connection) -> list[tuple[Any, ...]]:
            existing = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            tables = [t for t in day_tables if t in existing]
            if not tables:
                return []
            ids: tuple[int, ...] = ()
            if series_ids is not None:
                ids = tuple(dict.fromkeys(int(s) for s in series_ids))
            ids_per_query = max(1, _QUERY_PARAM_LIMIT - 2 * _SAMPLE_QUERY_CHUNK)
            id_chunks = [ids[j : j + ids_per_query] for j in range(0, len(ids), ids_per_query)] or [()]
            out: list[tuple[Any, ...]] = []
            for i in range(0, len(tables), _SAMPLE_QUERY_CHUNK):
                chunk = tables[i : i + _SAMPLE_QUERY_CHUNK]
                parts = [f"SELECT series_id, ts, value FROM {t} WHERE ts >= ? AND ts < ?" for t in chunk]
                for id_chunk in id_chunks:
                    sql = "SELECT series_id, ts, value FROM (" + " UNION ALL ".join(parts) + ")"
                    params: list[Any] = []
                    for _ in chunk:
                        params.extend((start_ms, end_ms))
                    if id_chunk:
                        sql += f" WHERE series_id IN ({','.join('?' * len(id_chunk))})"
                        params.extend(id_chunk)
                    out.extend(_fetch_all(conn, sql, tuple(params)))
            out.sort(key=lambda r: r[1])
            return out

        if self._single_conn_mode:
            rows: list[tuple[Any, ...]] = await self.run_in_store(_query)
            return rows
        pool = self._pool
        if pool is None:
            raise StoreClosed("Store 已关闭")
        fut = pool.submit(_query)
        out: list[tuple[Any, ...]] = await asyncio.wrap_future(fut)
        return out

    # ------------------------------------------------------------------
    # 语义读：门面层的 SQL 收拢在这里（存储层），换后端只动 store.py / ops.py / tasks.py
    # ------------------------------------------------------------------
    async def read_events(self, stream: str, after_seq: int, limit: int) -> list[tuple[Any, ...]]:
        """事件流读取：seq > after_seq，按 seq 升序，最多 limit 条。"""
        return await self.read(
            "SELECT seq, stream, kind, ts, payload FROM event WHERE stream=? AND seq>? ORDER BY seq LIMIT ?",
            (stream, after_seq, limit),
        )

    async def event_backlog(self, stream: str, after_seq: int) -> int:
        """stream 中 seq >= after_seq 的事件数。"""
        rows = await self.read("SELECT count(*) FROM event WHERE stream=? AND seq>=?", (stream, after_seq))
        return int(rows[0][0])

    async def read_offset(self, consumer: str, stream: str) -> tuple[int, int] | None:
        """消费位点 (next_seq, attempts)；不存在返回 None。"""
        rows = await self.read(
            "SELECT next_seq, attempts FROM consumer_offset WHERE consumer=? AND stream=?",
            (consumer, stream),
        )
        return (int(rows[0][0]), int(rows[0][1])) if rows else None

    async def read_dlq(self, consumer: str | None, limit: int) -> list[tuple[Any, ...]]:
        """死信记录（按 id 倒序）。"""
        if consumer is None:
            return await self.read(
                "SELECT id, consumer, stream, seq, error, attempts, created_at FROM dlq ORDER BY id DESC LIMIT ?",
                (limit,),
            )
        return await self.read(
            "SELECT id, consumer, stream, seq, error, attempts, created_at FROM dlq WHERE consumer=? ORDER BY id DESC LIMIT ?",
            (consumer, limit),
        )

    async def dlq_size(self) -> int:
        """当前死信条数（gauge）。"""
        rows = await self.read("SELECT count(*) FROM dlq", ())
        return int(rows[0][0])

    async def read_outbox_pending(
        self, *, limit: int = 100, now: int | None = None, topic: str | None = None
    ) -> list[tuple[Any, ...]]:
        """读待发送的北向消息（outbox 消费原语）。

        返回 ``state=0`` 且 ``next_at`` 已到点（或无调度约束）的条目，按 id 升序，
        payload 已解码：``(id, topic, payload, attempts, next_at, created_at)``——
        ``created_at`` 为当前投递周期起点（入队或最近一次重投时刻）。
        ``topic`` 等值过滤用于多通道投递（不同 topic 不同发送器/限速策略），
        避免单一高频 topic 占满 ``limit`` 饿死其他通道。

        投递语义为**至少一次**：已读未发的条目保持 ``state=0``，下次调用再次返回
        （崩溃恢复即重发），靠稳定 ``outbox_id`` 由下游幂等去重。**应用必须设置
        重试上限**（超限后调 ``OutboxFailOp``）——上限策略库不强制（原语与策略
        分工），漏判会导致失败条目无限重试、attempts 无界增长。失败终态附带的
        ``last_error`` 由 ``OutboxFailOp`` 落库，运维可经 ``store.read`` 查询
        ``state=2`` 条目。发送成功用 ``OutboxDoneOp``、失败退避用
        ``OutboxRetryOp``（均为存储线程事务内提交）；发送驱动由应用调度器周期
        调用，库不起定时器。
        """
        cutoff = now if now is not None else now_ms()
        sql = (
            "SELECT id, topic, payload, attempts, next_at, created_at FROM outbox "
            "WHERE state=0 AND (next_at IS NULL OR next_at <= ?)"
        )
        params: list[Any] = [cutoff]
        if topic is not None:
            sql += " AND topic = ?"
            params.append(topic)
        sql += " ORDER BY id LIMIT ?"
        params.append(limit)
        rows = await self.read(sql, tuple(params))
        return [(r[0], r[1], decode_value(r[2]), r[3], r[4], r[5]) for r in rows]

    async def kv_rows(self) -> list[tuple[Any, ...]]:
        """全量 KV 行（内存镜像重建用）。"""
        return await self.read("SELECT ns, key, value, expire_at FROM kv", ())

    def read_sync(self, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        """同步查询（仅限非事件循环线程调用）。

        查询提交到读线程池执行：连接数收敛为池大小，不为调用线程单独建连——
        瞬时线程反复调用不会积累连接（回归：曾按调用线程登记 thread-local 连接）。
        """
        if _in_loop():
            raise RuntimeError("事件循环线程不得持有 SQLite 连接；请使用 await store.read(...)")
        if self._single_conn_mode:
            raise StoreClosed("旧 SQLite 降级模式（仅存储线程持有连接）；请使用 await store.read(...)")
        pool = self._pool
        if pool is None:
            raise StoreClosed("Store 已关闭")
        # _fetch_all 已把 sqlite3.Error 包装为 StoreWriteError；StoreClosed 由 submit 直接抛出
        rows: list[tuple[Any, ...]] = pool.submit(lambda conn: _fetch_all(conn, sql, params)).result()
        return rows

    def read_pool(self) -> ReadPool:
        if self._single_conn_mode:
            raise StoreClosed("旧 SQLite 降级模式：未创建读线程池")
        pool = self._pool
        if pool is None:
            raise StoreClosed("Store 已关闭")
        return pool

    # ------------------------------------------------------------------
    # 关闭
    # ------------------------------------------------------------------
    async def close(self) -> None:
        """关闭存储：先排空队列（写线程退出前会清完），再释放读池。

        等待写线程最多 10s；超时则计量 ``store.close_worker_timeout`` 并返回——
        写线程在收尾当前事务后自行退出并关闭连接，close 返回 ≠ 写连接已关闭。
        """
        if self._closing:
            # 后到者：等待首调完成再返回（新-3）；等待条件含 _pool is None——
            # _closed 先于 _pool.close 置位（P4-2 防卡死），仅看 _closed 会漏掉收尾窗口
            while not self._closed or self._pool is not None:
                await asyncio.sleep(0.005)
            return
        if self._closed:
            return
        self._closing = True
        try:
            with self._cv:
                self._cv.notify_all()
            await asyncio.get_running_loop().run_in_executor(None, self._worker.join, 10)
            if self._worker.is_alive():
                self._count("store.close_worker_timeout")
        finally:
            # 先置 _closed（P4-2）：后续任何异常都不再阻塞 close/close_sync 的等待者
            self._closed = True
            if self._pool is not None:
                try:
                    self._pool.close()
                finally:
                    self._pool = None

    def close_sync(self) -> None:
        """close 的同步版（非事件循环线程使用），语义与 ``close`` 一致。"""
        if self._closing:
            while not self._closed or self._pool is not None:
                time.sleep(0.005)
            return
        if self._closed:
            return
        self._closing = True
        try:
            with self._cv:
                self._cv.notify_all()
            self._worker.join(timeout=10)
            if self._worker.is_alive():
                self._count("store.close_worker_timeout")
        finally:
            self._closed = True
            if self._pool is not None:
                try:
                    self._pool.close()
                finally:
                    self._pool = None

    def _close_conn(self) -> None:
        conn = self._conn
        if conn is None:
            return
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except sqlite3.Error:
            pass
        try:
            conn.close()
        except sqlite3.Error:
            pass
        self._conn = None

    @property
    def single_conn_mode(self) -> bool:
        """旧 SQLite 降级模式：仅存储线程持有连接（design §11-Q6）。"""
        return self._single_conn_mode

    @property
    def bytes_unflushed(self) -> int:
        """上次成功 checkpoint 之后估计写入的字节数（NORMAL 档掉电丢失窗口量级，design §2）。"""
        return self._bytes_unflushed

    @property
    def full_timeout_effective_s(self) -> float:
        """当前生效的 FULL 提交超时（自适应模式下随设备实测演变）。"""
        return self._full_timeout_effective_s

    @property
    def sqlite_version(self) -> str:
        return sqlite3.sqlite_version


def _fetch_all(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...]) -> list[tuple[Any, ...]]:
    try:
        cur = conn.execute(sql, params)
        try:
            return cur.fetchall()
        finally:
            cur.close()
    except sqlite3.Error as exc:
        raise StoreWriteError(f"读查询失败: {type(exc).__name__}: {exc}") from exc


def _in_loop() -> bool:
    try:
        asyncio.get_running_loop()
        return True
    except RuntimeError:
        return False
