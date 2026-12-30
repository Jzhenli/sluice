"""DurableLog：位点驱动消费、重放、DLQ。

语义（design.md §4.3）：
- handler 返回的 ops 与 ``consumer_offset.next_seq`` 推进合并为**同一次 FULL 提交**
  → 写库类 handler 恰好一次；
- 副作用类 handler（发 MQTT/HTTP/写文件）库不承诺恰好一次：至少一次，消息带稳定
  ``seq`` 供业务幂等去重；
- 毒消息：重试到 ``max_attempts`` 后，**写 DLQ 与推进位点在同一次提交**；
- 位点读取与消息读取走读线程池，事件循环不持有 SQLite 连接。
"""

from __future__ import annotations

import inspect
import threading
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Sequence

from ._codec import decode_value
from ._util import now_ms
from .errors import ConsumeConflictError
from .metrics import Metrics, safe_count, safe_observe
from .ops import AdvanceOffsetOp, AppendEventOp, BumpAttemptsOp, DeadLetterOp
from .store import Store
from .types import Durability, Seq

Handler = Callable[["Event"], "Sequence[Any] | None | Awaitable[Sequence[Any] | None]"]
BatchHandler = Callable[[list["Event"]], "Sequence[Any] | None | Awaitable[Sequence[Any] | None]"]


@dataclass(frozen=True)
class Event:
    seq: Seq
    stream: str
    kind: str
    ts: int
    payload: Any


@dataclass(frozen=True)
class DlqRecord:
    id: int
    consumer: str
    stream: str
    seq: int
    error: str
    attempts: int
    created_at: int


@dataclass
class _Offset:
    next_seq: int = 0
    attempts: int = 0


class DurableLog:
    def __init__(self, store: Store, *, metrics: Metrics | None = None) -> None:
        self._store = store
        self._metrics: Metrics = metrics or store.metrics
        # v1 单消费者守卫（design §4.3）：同一 (consumer, stream) 同时只允许一个 consume。
        # check-then-add 在锁内原子完成：多事件循环线程共享本对象时守卫依然可靠
        self._active: set[tuple[str, str]] = set()
        self._active_lock = threading.Lock()

    # ------------------------------------------------------------------
    # 单消费者守卫（原子 check-then-add）
    # ------------------------------------------------------------------
    def _enter(self, key: tuple[str, str], *, message: str | None = None) -> None:
        with self._active_lock:
            if key in self._active:
                msg = message or f"({key[0]!r}, {key[1]!r}) 已有 consume 在运行；v1 每 stream 单消费者"
                raise ConsumeConflictError(msg)
            self._active.add(key)

    def _leave(self, key: tuple[str, str]) -> None:
        with self._active_lock:
            self._active.discard(key)

    # ------------------------------------------------------------------
    # 追加 / 读取
    # ------------------------------------------------------------------
    async def append(
        self,
        stream: str,
        kind: str,
        payload: Any = None,
        *,
        durability: Durability = Durability.FULL,
    ) -> Seq:
        """追加一条事件，返回单调 seq。默认 FULL（事件流参与重放）。

        payload 须在提交完成前保持不可变（库在存储线程事务内才编码）。
        """
        result = await self._store.commit([AppendEventOp(stream, kind, payload)], durability)
        return Seq(int(result.results[0]))

    async def read_since(self, stream: str, after_seq: int = 0, limit: int = 100) -> list[Event]:
        rows = await self._store.read_events(stream, after_seq, limit)
        return [Event(r[0], r[1], r[2], r[3], decode_value(r[4])) for r in rows]

    async def backlog(self, stream: str, consumer: str) -> int:
        """该 stream 中尚未被该 consumer 消费的事件数。"""
        off = await self._offset(consumer, stream)
        return await self._store.event_backlog(stream, max(off.next_seq, 1))

    # ------------------------------------------------------------------
    # 消费
    # ------------------------------------------------------------------
    async def _offset(self, consumer: str, stream: str) -> _Offset:
        off = await self._store.read_offset(consumer, stream)
        if off is None:
            return _Offset(next_seq=0, attempts=0)
        return _Offset(next_seq=off[0], attempts=off[1])

    async def consume(
        self,
        stream: str,
        consumer: str,
        handler: Handler,
        *,
        max_attempts: int = 5,
        batch_size: int = 100,
        durability: Durability = Durability.FULL,
    ) -> int:
        """从位点开始消费，直到当前没有更多事件。返回本次成功处理的事件数。

        写库类 handler 必须把它的写操作**作为返回值**交给这里提交（与位点同事务），
        不要自己再调 store.commit。
        同一 ``(consumer, stream)`` 同一时刻只允许一个 consume 在跑（v1 单消费者，
        design §4.3），并发调用抛 ``ConsumeConflictError``。
        ``durability`` 默认 FULL；显式传 NORMAL 时位点非持久，崩溃后该批可能重放
        （至少一次语义，须由消息 seq 幂等去重）。
        """
        key = (consumer, stream)
        self._enter(key)
        try:
            return await self._consume(
                stream, consumer, handler,
                max_attempts=max_attempts, batch_size=batch_size, durability=durability,
            )
        finally:
            self._leave(key)

    async def _consume(
        self,
        stream: str,
        consumer: str,
        handler: Handler,
        *,
        max_attempts: int,
        batch_size: int,
        durability: Durability,
    ) -> int:
        off = await self._offset(consumer, stream)
        cursor = max(off.next_seq, 1)
        attempts = off.attempts
        processed = 0

        while True:
            events = await self.read_since(stream, cursor - 1, batch_size)
            if not events:
                break
            done, cursor, attempts = await self._process_events(
                stream, consumer, handler, events, cursor, attempts,
                max_attempts=max_attempts, durability=durability,
            )
            processed += done
            if len(events) < batch_size:
                break
        return processed

    async def _process_events(
        self,
        stream: str,
        consumer: str,
        handler: Handler,
        events: list[Event],
        cursor: int,
        attempts: int,
        *,
        max_attempts: int,
        durability: Durability,
    ) -> tuple[int, int, int]:
        """逐事件处理一批：重试 / DLQ / 位点推进语义在此。返回 (processed, new_cursor, new_attempts)。

        handler 异常与其 ops 的**提交失败**走同一套重试 / DLQ 语义（P0-2）：
        提交失败时位点未推进，重试从同一条开始，恰好一次账目不被破坏。
        DLQ / BumpAttempts 自身的提交失败属存储层故障，计数（store.commit_fail）后上抛。
        """
        processed = 0
        for ev in events:
            safe_observe(self._metrics, "log.lag", float(now_ms() - ev.ts))
            while True:
                failure: Exception | None = None
                try:
                    ops = handler(ev)
                    if inspect.isawaitable(ops):
                        ops = await ops
                except Exception as exc:  # noqa: BLE001 - 毒消息进入 DLQ
                    failure = exc
                else:
                    commit_ops = list(ops) if ops else []
                    commit_ops.append(AdvanceOffsetOp(consumer, stream, ev.seq + 1))
                    try:
                        await self._store.commit(commit_ops, durability)
                    except Exception as exc:  # noqa: BLE001
                        failure = exc
                    else:
                        cursor = ev.seq + 1
                        attempts = 0
                        processed += 1
                        break
                # 失败路径（handler 或其 ops 提交失败）：重试 → 超限进 DLQ
                attempts += 1
                if attempts >= max_attempts:
                    await self._store.commit(
                        [
                            DeadLetterOp(consumer, stream, ev.seq, f"{type(failure).__name__}: {failure}", attempts),
                            AdvanceOffsetOp(consumer, stream, ev.seq + 1),
                        ],
                        Durability.FULL,
                    )
                    safe_count(self._metrics, "log.dead_letter")
                    try:
                        safe_observe(self._metrics, "log.dlq_size", float(await self._store.dlq_size()))
                    except Exception:  # noqa: BLE001 - 指标读取失败不影响消费流程
                        pass
                    cursor = ev.seq + 1
                    attempts = 0
                    break
                await self._store.commit(
                    [BumpAttemptsOp(consumer, stream, ev.seq, attempts)],
                    Durability.FULL,
                )
                continue  # 重试同一条
        return processed, cursor, attempts

    async def consume_batch(
        self,
        stream: str,
        consumer: str,
        handler: BatchHandler,
        *,
        max_attempts: int = 5,
        batch_size: int = 100,
        durability: Durability = Durability.FULL,
    ) -> int:
        """批量消费：handler 一次收到一批事件，返回的 ops 与位点推进合并为一次提交。

        快路径 = 每批一次 FULL 提交，fsync 摊到批内全部事件（逐事件 consume 的
        10~50 倍吞吐）；handler 抛错时整批降级为逐事件处理，重试 / DLQ 语义与
        ``consume`` 完全一致。恰好一次（写库类）/ 至少一次（副作用类）语义不变。
        """
        key = (consumer, stream)
        self._enter(key)
        try:
            return await self._consume_batch(
                stream, consumer, handler,
                max_attempts=max_attempts, batch_size=batch_size, durability=durability,
            )
        finally:
            self._leave(key)

    async def _consume_batch(
        self,
        stream: str,
        consumer: str,
        handler: BatchHandler,
        *,
        max_attempts: int,
        batch_size: int,
        durability: Durability,
    ) -> int:
        off = await self._offset(consumer, stream)
        cursor = max(off.next_seq, 1)
        attempts = off.attempts
        processed = 0
        while True:
            events = await self.read_since(stream, cursor - 1, batch_size)
            if not events:
                break
            try:
                ops = handler(events)
                if inspect.isawaitable(ops):
                    ops = await ops
            except Exception:
                # 批处理失败：整批降级为逐事件（毒消息被隔离，语义与 consume 一致）
                done, cursor, attempts = await self._process_events(
                    stream, consumer, lambda ev: handler([ev]), events, cursor, attempts,
                    max_attempts=max_attempts, durability=durability,
                )
                processed += done
            else:
                commit_ops = list(ops) if ops else []
                commit_ops.append(AdvanceOffsetOp(consumer, stream, events[-1].seq + 1))
                try:
                    await self._store.commit(commit_ops, durability)
                except Exception:
                    # 批量提交失败：整批降级逐事件（毒消息隔离，语义与 consume 一致）
                    done, cursor, attempts = await self._process_events(
                        stream, consumer, lambda ev: handler([ev]), events, cursor, attempts,
                        max_attempts=max_attempts, durability=durability,
                    )
                    processed += done
                else:
                    cursor = events[-1].seq + 1
                    attempts = 0
                    processed += len(events)
            if len(events) < batch_size:
                break
        return processed

    async def replay(
        self,
        stream: str,
        consumer: str,
        handler: Handler,
        *,
        from_seq: int = 0,
        max_attempts: int = 5,
        batch_size: int = 100,
    ) -> int:
        """重置位点到 ``from_seq``（0 表示从头）后重新消费。

        运行中的 consume 未结束前禁止 replay：位点重置必须先于任何重放，
        否则两个写入者会交错破坏位点。
        """
        key = (consumer, stream)
        self._enter(key, message=f"({consumer!r}, {stream!r}) 已有 consume 在运行；先等待其结束再 replay")
        try:
            await self._store.commit([AdvanceOffsetOp(consumer, stream, from_seq + 1)], Durability.FULL)
            return await self._consume(
                stream, consumer, handler,
                max_attempts=max_attempts, batch_size=batch_size, durability=Durability.FULL,
            )
        finally:
            self._leave(key)

    async def offset(self, stream: str, consumer: str) -> int:
        off = await self._offset(consumer, stream)
        return off.next_seq

    async def dlq(self, consumer: str | None = None, limit: int = 100) -> list[DlqRecord]:
        rows = await self._store.read_dlq(consumer, limit)
        return [DlqRecord(*r) for r in rows]
