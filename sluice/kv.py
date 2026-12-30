"""Kv：命名空间 KV、TTL、写时变更通知。

- 写路径全部走 Store 的声明式 op（KvSet/KvIncr/KvCas/KvDelete），在存储线程事务内执行；
- 最新值读走**内存镜像**（提交成功后由存储线程同步更新），事件循环线程不碰 SQLite；
- 变更通知在提交成功后经 ``call_soon_threadsafe`` 回投事件循环。
"""

from __future__ import annotations

import asyncio
import copy
import threading
from dataclasses import dataclass
from typing import Any, Callable, TypeVar, overload

from ._codec import decode_value, encode_value
from ._util import now_ms
from .metrics import Metrics, NullMetrics
from .ops import KvCasOp, KvDeleteOp, KvIncrOp, KvSetOp
from .store import Store
from .types import Durability

_MISSING = object()

T = TypeVar("T")


class _Missing:
    def __repr__(self) -> str:
        return "MISSING"

    def __bool__(self) -> bool:
        return False


MISSING: Any = _Missing()


@dataclass(frozen=True)
class KvChange:
    ns: str
    key: str
    value: Any
    expire_at: int | None
    deleted: bool


class Kv:
    def __init__(self, store: Store, *, metrics: Metrics | None = None) -> None:
        self._store = store
        self._metrics: Metrics = metrics or store.metrics or NullMetrics()
        self._lock = threading.Lock()
        self._mirror: dict[tuple[str, str], tuple[Any, int | None]] = {}
        # reload 进行中不为 None：提交通知暂存于此，换镜像时合并回放（防「读库→清镜像」窗口丢更新）
        self._pending_notifications: list[tuple[str, str, Any, int | None, bool]] | None = None
        self._listeners: list[tuple[asyncio.AbstractEventLoop, Callable[[KvChange], Any]]] = []
        # 提交成功后，存储线程同步更新镜像（线程安全），再回投事件循环通知
        store.register_kv_sink(self._on_committed)

    # ------------------------------------------------------------------
    # 存储线程回调（直接调用，必须线程安全）
    # ------------------------------------------------------------------
    def _on_committed(self, notifications: list[tuple[str, str, Any, int | None, bool]]) -> None:
        changes: list[KvChange] = []
        with self._lock:
            if self._pending_notifications is not None:
                # reload 进行中：暂存通知，reload 结束时统一合并（防止读-清窗口丢更新）
                self._pending_notifications.extend(notifications)
                return
            for n in notifications:
                changes.append(self._apply_notification(self._mirror, n))
        self._dispatch(changes)

    @staticmethod
    def _apply_notification(
        mirror: dict[tuple[str, str], tuple[Any, int | None]],
        notification: tuple[str, str, Any, int | None, bool],
    ) -> KvChange:
        ns, key, value, expire_at, deleted = notification
        if deleted:
            mirror.pop((ns, key), None)
        else:
            # 规范化为 JSON 往返值：tuple→list 等类型与 reload 后一致，且得到独立副本
            value = decode_value(encode_value(value))
            mirror[(ns, key)] = (value, expire_at)
        return KvChange(ns, key, value, expire_at, deleted)

    def _dispatch(self, changes: list[KvChange]) -> None:
        if not changes:
            return
        for loop, callback in list(self._listeners):
            for change in changes:
                try:
                    loop.call_soon_threadsafe(callback, change)
                except RuntimeError:
                    pass

    # ------------------------------------------------------------------
    # 读
    # ------------------------------------------------------------------
    @overload
    def get(self, ns: str, key: str) -> Any: ...
    @overload
    def get(self, ns: str, key: str, default: T) -> Any | T: ...
    def get(self, ns: str, key: str, default: Any = MISSING) -> Any:
        """从内存镜像读最新值；已过期视为不存在。

        容器值（dict/list/set）返回副本：调用方原地修改不得污染镜像。

        注意：不传 ``default`` 时键缺失/过期返回 ``MISSING`` 哨兵（其布尔值为
        False）；该约束目前是 IDE 签名级的提示——镜像值域为 JSON（Any），
        强检查需对值域建模，超出本次范围。
        """
        with self._lock:
            entry = self._mirror.get((ns, key))
        if entry is None:
            return default
        value, expire_at = entry
        if expire_at is not None and expire_at <= now_ms():
            return default
        if isinstance(value, (dict, list, set)):
            return copy.deepcopy(value)  # 快照隔离与写侧一致
        return value

    def __contains__(self, item: tuple[str, str]) -> bool:
        ns, key = item
        return self.get(ns, key, MISSING) is not MISSING

    def on_change(self, callback: Callable[[KvChange], Any]) -> Callable[[], None]:
        """注册变更通知（在事件循环线程回调）。

        返回退订函数：调用后不再接收该 callback 的通知。监听器与事件循环引用
        随注册累积，动态订阅场景（如会话级订阅）务必在结束时退订。
        """
        loop = asyncio.get_running_loop()
        entry = (loop, callback)
        self._listeners.append(entry)

        def unsubscribe() -> None:
            try:
                self._listeners.remove(entry)
            except ValueError:
                pass  # 已退订（重复调用无害）

        return unsubscribe

    # ------------------------------------------------------------------
    # 写（声明式 op；默认 FULL 持久化）
    # ------------------------------------------------------------------
    async def set(
        self,
        ns: str,
        key: str,
        value: Any,
        *,
        ttl_ms: int | None = None,
        durability: Durability = Durability.FULL,
    ) -> None:
        """写入/覆盖一个 KV。

        值需可 JSON 序列化（tuple 按 JSON 数组存储，与 reload 后类型一致）；
        不可序列化的值在调用点同步抛 TypeError，而非存储线程异步失败（新-5）。
        """
        encode_value(value)  # 调用点同步校验可序列化
        expire_at = None if ttl_ms is None else now_ms() + ttl_ms
        await self._store.commit([KvSetOp(ns, key, value, expire_at)], durability)

    async def incr(
        self,
        ns: str,
        key: str,
        delta: float = 1,
        *,
        ttl_ms: int | None = None,
        durability: Durability = Durability.FULL,
    ) -> float:
        expire_at = None if ttl_ms is None else now_ms() + ttl_ms
        result = await self._store.commit([KvIncrOp(ns, key, delta, expire_at)], durability)
        # 存储的数值域为 int|float（JSON 往返保真），按数值塔归入 float 标注
        value: float = result.results[0]
        return value

    async def cas(
        self,
        ns: str,
        key: str,
        expect: Any,
        new: Any,
        *,
        ttl_ms: int | None = None,
        durability: Durability = Durability.FULL,
    ) -> bool:
        """CAS 更新：当前值与 ``expect`` 相等时才写入 ``new``，返回是否成功。

        ``expect`` 与存储值同域比较（JSON 规范化）：tuple 期望等价于其存储形态 list。
        ``new`` 需可 JSON 序列化，不可序列化在调用点同步抛 TypeError。
        """
        encode_value(new)  # 调用点同步校验（六-3：与 set 对称，毒数据不进存储线程）
        expect = decode_value(encode_value(expect))  # 与镜像/存储的 JSON 规范化值同域比较
        expire_at = None if ttl_ms is None else now_ms() + ttl_ms
        result = await self._store.commit([KvCasOp(ns, key, expect, new, expire_at)], durability)
        return bool(result.results[0])

    async def delete(self, ns: str, key: str, *, durability: Durability = Durability.FULL) -> bool:
        result = await self._store.commit([KvDeleteOp(ns, key)], durability)
        return bool(result.results[0])

    async def reload(self) -> int:
        """从数据库重建内存镜像（启动时调用）。返回条目数。

        重建期间到达的提交通知先暂存，新镜像换入前合并回放，
        保证「读库 → 换镜像」窗口内的变更不丢。
        """
        with self._lock:
            if self._pending_notifications is not None:
                raise RuntimeError("reload 已在进行中")
            self._pending_notifications = []
        try:
            rows = await self._store.kv_rows()
            now = now_ms()
            mirror: dict[tuple[str, str], tuple[Any, int | None]] = {}
            for ns, key, value, expire_at in rows:
                if expire_at is None or expire_at > now:
                    mirror[(ns, key)] = (decode_value(value), expire_at)
            with self._lock:
                buffered = self._pending_notifications
                self._pending_notifications = None
                changes = [self._apply_notification(mirror, n) for n in buffered]
                self._mirror = mirror
        except BaseException:
            with self._lock:
                # ``or []``：极端场景（comprehension 中途抛错）下 _pending_notifications
                # 已被置 None，不得让 TypeError 掩盖原始异常
                buffered = self._pending_notifications or []
                self._pending_notifications = None
                changes = [self._apply_notification(self._mirror, n) for n in buffered]
            self._dispatch(changes)  # 失败路径同样派发：窗口内提交的变更不丢通知（新-4）
            raise
        self._dispatch(changes)
        return len(mirror)

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"items": len(self._mirror)}
