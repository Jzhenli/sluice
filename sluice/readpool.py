"""读线程池：每个读线程持有自己的只读连接。

约束（design.md §6）：
- 只读连接 ``PRAGMA query_only=1``、``PRAGMA wal_autocheckpoint=0``；
- 强制短事务：autocommit 模式，每条语句即一个短读事务，绝不跨语句持有读事务，
  避免阻塞写线程发起的 checkpoint（checkpoint 饥饿）；
- 事件循环线程不持有任何 SQLite 连接：读请求由线程池执行，结果经 future 回投；
- 连接按「建连线程自用」纪律使用，以 ``check_same_thread=False`` 建连，并由
  **每连接一把锁**把「使用」与「关闭」串行化——``check_same_thread=False``
  解除的只是 Python 包装层的同线程检查，SQLite C 层对并发 execute/close
  没有防护，不加锁会出现 use-after-free（进程级段错误，Python 无法捕获）。
"""

from __future__ import annotations

import sqlite3
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Callable, TypeVar

from .errors import StoreClosed

T = TypeVar("T")

_READ_CONN_SETTINGS = (
    "PRAGMA query_only=1",
    "PRAGMA wal_autocheckpoint=0",
    "PRAGMA busy_timeout=5000",
)


class _ConnEntry:
    """连接 + 配套锁：query/_run 持锁执行，close 持锁关闭。"""

    __slots__ = ("conn", "lock")

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn
        self.lock = threading.Lock()


class ReadPool:
    def __init__(self, path: str, size: int = 2) -> None:
        if size <= 0:
            raise ValueError("读线程池大小必须为正数")
        self._path = path
        self._size = size
        self._local = threading.local()
        self._conns: list[_ConnEntry] = []
        self._conns_lock = threading.Lock()
        self._pool = ThreadPoolExecutor(max_workers=size, thread_name_prefix="sluice-read")
        self._closed = False

    def _entry(self) -> _ConnEntry:
        if self._closed:
            # 先于 connect 检查：close 后直连查询不得在磁盘上重建空库文件（P3-2）
            raise StoreClosed("ReadPool 已关闭")
        entry = getattr(self._local, "entry", None)
        if entry is None:
            # check_same_thread=False：连接纪律由「建连线程自用 + 每连接锁」保证，
            # 解禁的只是 Python 包装层检查（关闭统一由 close() 收口）
            conn = sqlite3.connect(self._path, timeout=5.0, isolation_level=None, check_same_thread=False)
            for pragma in _READ_CONN_SETTINGS:
                conn.execute(pragma)
            with self._conns_lock:
                if self._closed:
                    # 关闭竞态：登记前 close 已完成——立即关掉新连接并拒绝（防泄漏 + 防误用）
                    try:
                        conn.close()
                    except sqlite3.Error:
                        pass
                    raise StoreClosed("ReadPool 已关闭")
                entry = _ConnEntry(conn)
                self._conns.append(entry)
            self._local.entry = entry
        return entry

    def _run(self, fn: Callable[[sqlite3.Connection], Any]) -> Any:
        entry = self._entry()
        with entry.lock:
            if self._closed:
                raise StoreClosed("ReadPool 已关闭")
            return fn(entry.conn)

    def submit(self, fn: Callable[[sqlite3.Connection], T]) -> "Future[T]":
        """把一次读操作交给线程池，返回 concurrent.futures.Future。"""
        if self._closed:
            raise StoreClosed("ReadPool 已关闭")
        return self._pool.submit(self._run, fn)

    def query(self, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        """在调用线程的专属只读连接上执行查询（每线程一条，登记进连接表）。

        瞬时线程频繁调用会造成连接登记无上界，此类场景请改用 ``submit``（池线程执行）。
        """
        entry = self._entry()
        with entry.lock:
            if self._closed:
                raise StoreClosed("ReadPool 已关闭")
            cur = entry.conn.execute(sql, params)
            try:
                return cur.fetchall()
            finally:
                cur.close()

    def close(self) -> None:
        with self._conns_lock:
            if self._closed:
                return
            self._closed = True
            entries = list(self._conns)
        self._pool.shutdown(wait=True)
        # 逐条持锁关闭：正在执行的查询被挡到归还后才关，杜绝 use-after-free；
        # 登记竞态被 _entry 的 _closed 二次检查挡住，不会出现关闭后新登记
        for entry in entries:
            with entry.lock:
                try:
                    entry.conn.close()
                except sqlite3.Error:
                    pass
        with self._conns_lock:
            self._conns.clear()
