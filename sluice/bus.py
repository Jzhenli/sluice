"""Bus：内存扇出、通配符路由（`#` 多级 / `+` 单级）、每订阅者独立有界队列、四种背压策略。

设计要点（v0.2 §4.1）：
- ``publish()`` 永不阻塞；队列满时 BLOCK 订阅者在返回结果里体现为「被拒」，
  其余策略由库内部丢弃并计数，返回结果仍计为已受理。
- 扇出只做入队，不执行订阅者 handler；``bus.publish_us`` 不含 handler 时间。
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable

from .errors import BusClosed
from .metrics import Metrics, NullMetrics, safe_count, safe_observe


class Policy(str, Enum):
    """背压策略（按订阅者独立生效）。"""

    BLOCK = "block"  # 队列满：拒绝本条，不驱逐队列中已有条目；发布侧可见
    DROP_OLDEST = "drop_oldest"  # 队列满：丢弃该订阅者最旧一条，入队新条
    DROP_NEWEST = "drop_newest"  # 队列满：丢弃本条
    LATEST_ONLY = "latest_only"  # 队列满：清空为该订阅者仅保留最新一条


@dataclass(frozen=True)
class PublishResult:
    """一次 publish 的结果。

    accepted 口径（design §4.1）：受理该条的**订阅者数**——每个匹配订阅者最多计 1，
    BLOCK 被拒的订阅者不计入。
    """

    accepted: int  # 受理该条的订阅者数（每个匹配订阅者最多计 1）
    rejected: tuple[tuple[str, int], ...] = ()  # (subscriber_id, 被拒条数)，仅 BLOCK 订阅者可能非空


def _match_segments(pat: tuple[str, ...], topic: tuple[str, ...], i: int, j: int) -> bool:
    while i < len(pat):
        seg = pat[i]
        if seg == "#":
            # '#' 匹配余下零个或多个层级
            return True
        if j >= len(topic):
            return False
        if seg != "+" and seg != topic[j]:
            return False
        i += 1
        j += 1
    return j == len(topic)


def _compile_matcher(pattern: str) -> Callable[[str], bool]:
    pat_segs = tuple(pattern.split("/"))
    if "#" in pat_segs[:-1]:
        # '#' 匹配余下零个或多个层级，必须独占末级；否则其后的模式段会被静默忽略
        raise ValueError(f"通配符 '#' 只能位于模式末级（如 'gw1/#'）: {pattern!r}")
    topic_cache: dict[str, tuple[str, ...]] = {}

    def matches(topic: str) -> bool:
        segs = topic_cache.get(topic)
        if segs is None:
            segs = tuple(topic.split("/"))
            if len(topic_cache) < 4096:
                topic_cache[topic] = segs
        return _match_segments(pat_segs, segs, 0, 0)

    return matches


class Subscription:
    """一个订阅者的独立有界队列。"""

    __slots__ = (
        "id",
        "pattern",
        "policy",
        "maxsize",
        "_matcher",
        "_queue",
        "_lock",
        "_bus",
        "_evt",
        "_loop",
        "_closed",
        "dropped",
        "rejected",
    )

    def __init__(self, sid: str, pattern: str, policy: Policy, maxsize: int, bus: "Bus", loop: Any) -> None:
        if maxsize <= 0:
            raise ValueError("maxsize 必须为正数")
        self.id = sid
        self.pattern = pattern
        self.policy = Policy(policy)
        self.maxsize = maxsize
        self._matcher = _compile_matcher(pattern)
        self._queue: deque[Any] = deque()
        self._lock = threading.Lock()
        self._bus = bus
        self._evt = asyncio.Event()
        self._loop = loop
        self._closed = False
        self.dropped = 0
        self.rejected = 0

    # -- 内部 -------------------------------------------------------------
    def _matches(self, topic: str) -> bool:
        return self._matcher(topic)

    def _wake(self) -> None:
        if self._evt.is_set():
            return  # 已有待消费的唤醒信号：省掉一次跨线程调度（良性竞态，最坏多唤醒一次）
        loop = self._loop
        if loop is None:
            return
        try:
            loop.call_soon_threadsafe(self._evt.set)
        except RuntimeError:  # loop 已关闭
            pass

    def _offer(self, item: Any) -> str:
        with self._lock:
            if self._closed:
                return "skip"
            if len(self._queue) < self.maxsize:
                self._queue.append(item)
                self._wake()
                return "ok"
            pol = self.policy
            if pol is Policy.BLOCK:
                self.rejected += 1
                return "reject"
            if pol is Policy.DROP_NEWEST:
                self.dropped += 1
                return "dropped"
            if pol is Policy.DROP_OLDEST:
                self._queue.popleft()
                self._queue.append(item)
                self.dropped += 1
                self._wake()
                return "dropped"
            # LATEST_ONLY：覆盖为该订阅者仅保留最新一条，被覆盖的旧条目计入丢弃
            evicted = len(self._queue)
            self._queue.clear()
            self._queue.append(item)
            self.dropped += evicted
            self._wake()
            return "dropped"

    # -- 公共 API ---------------------------------------------------------
    def qsize(self) -> int:
        with self._lock:
            return len(self._queue)

    def drain(self) -> list[Any]:
        """非阻塞取出当前队列中的全部条目。"""
        with self._lock:
            items = list(self._queue)
            self._queue.clear()
            return items

    async def get(self, timeout: float | None = None) -> Any:
        """等待一条消息；超时抛 ``TimeoutError``；已关闭且无消息抛 ``StopAsyncIteration``。

        超时按绝对截止时间计：被唤醒后条目被并发消费者取走时，剩余等待时间不重置
        （新-2：粗粒度唤醒 + 相对超时会在该场景退化成无限等待）。
        """
        if self._loop is None:
            # subscribe 发生在无事件循环的线程时，首次消费绑定实际循环，
            # 保证此后跨线程 publish 能唤醒正在等待的消费者
            self._loop = asyncio.get_running_loop()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout if timeout is not None else None
        while True:
            with self._lock:
                self._evt.clear()
                if self._queue:
                    return self._queue.popleft()
                if self._closed:
                    raise StopAsyncIteration
            if deadline is None:
                await self._evt.wait()
            else:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise TimeoutError(f"get 超时（{timeout}s）")
                await asyncio.wait_for(self._evt.wait(), remaining)

    def close(self) -> None:
        with self._lock:
            self._closed = True
        self._wake()
        self._bus._remove(self)

    def __aiter__(self) -> "Subscription":
        return self

    async def __anext__(self) -> Any:
        return await self.get()


class Bus:
    """门面：发布/订阅与背压策略。"""

    def __init__(self, *, metrics: Metrics | None = None) -> None:
        self._metrics: Metrics = metrics or NullMetrics()
        self._lock = threading.Lock()
        self._subs: list[Subscription] = []
        self._seq = 0
        self._closed = False

    def subscribe(
        self,
        pattern: str,
        *,
        policy: Policy = Policy.DROP_NEWEST,
        maxsize: int = 1024,
        subscriber_id: str | None = None,
    ) -> Subscription:
        loop: Any = None
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        with self._lock:
            if self._closed:
                # 检查必须在锁内（六-2）：否则检查通过后 close 执行完，仍会产生无人唤醒的孤儿订阅
                raise BusClosed("Bus 已关闭")
            self._seq += 1
            sid = subscriber_id or f"sub-{self._seq}"
            sub = Subscription(sid, pattern, policy, maxsize, self, loop)
            self._subs.append(sub)
            return sub

    def _remove(self, sub: Subscription) -> None:
        with self._lock:
            try:
                self._subs.remove(sub)
            except ValueError:
                pass

    def publish(self, topic: str, item: Any) -> PublishResult:
        """发布一条消息，永不阻塞；Bus 已关闭抛 BusClosed（新-1）。"""
        t0 = time.perf_counter()
        accepted = 0
        rejected: list[tuple[str, int]] = []
        with self._lock:
            if self._closed:
                # 检查在锁内（P4-1，与 subscribe 对齐）：否则检查通过后 close 执行完，
                # 该窗口返回 accepted=0 而非文档承诺的 BusClosed
                raise BusClosed("Bus 已关闭")
            subs = list(self._subs)
        for sub in subs:
            if not sub._matches(topic):
                continue
            outcome = sub._offer(item)
            if outcome == "ok":
                accepted += 1
            elif outcome == "dropped":
                accepted += 1
                safe_count(self._metrics, "bus.dropped", 1, policy=sub.policy.value)
            elif outcome == "reject":
                rejected.append((sub.id, 1))
                safe_count(self._metrics, "bus.rejected", 1)
        elapsed_us = (time.perf_counter() - t0) * 1e6
        safe_observe(self._metrics, "bus.publish_us", elapsed_us)
        return PublishResult(accepted=accepted, rejected=tuple(rejected))

    def subscribers(self) -> list[Subscription]:
        with self._lock:
            return list(self._subs)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            subs = list(self._subs)
            self._subs.clear()
        for sub in subs:
            with sub._lock:
                sub._closed = True
            sub._wake()  # 先唤醒阻塞中的 get()（看到 _closed → StopAsyncIteration）
            with sub._lock:
                sub._loop = None  # 唤醒已调度完成后，再释放事件循环引用
