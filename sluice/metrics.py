"""可观测性：Metrics Protocol、ZeroOverhead 的 NullMetrics 与测试用 InMemoryMetrics。"""

from __future__ import annotations

import threading
from collections import defaultdict
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class Metrics(Protocol):
    """库只依赖这两个方法；标签一律用关键字参数传入。"""

    def count(self, name: str, value: int = 1, **tags: Any) -> None: ...

    def observe(self, name: str, value: float, **tags: Any) -> None: ...


class NullMetrics:
    """默认实现：零开销。"""

    __slots__ = ()

    def count(self, name: str, value: int = 1, **tags: Any) -> None:
        return None

    def observe(self, name: str, value: float, **tags: Any) -> None:
        return None


def _key(name: str, tags: dict[str, Any]) -> str:
    if not tags:
        return name
    parts = ",".join(f"{k}={tags[k]}" for k in sorted(tags))
    return f"{name}{{{parts}}}"


def safe_count(metrics: Metrics, name: str, value: int = 1, **tags: Any) -> None:
    """指标调用安全封装：用户 Metrics 实现抛错不得影响业务路径（bus/log/store 统一使用）。"""
    try:
        metrics.count(name, value, **tags)
    except Exception:  # noqa: BLE001 - 指标后端故障不参与主流程
        pass


def safe_observe(metrics: Metrics, name: str, value: float, **tags: Any) -> None:
    try:
        metrics.observe(name, value, **tags)
    except Exception:  # noqa: BLE001 - 指标后端故障不参与主流程
        pass


class InMemoryMetrics:
    """线程安全的进程内指标收集器，用于测试与本地调试。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.counters: dict[str, int] = defaultdict(int)
        self.histograms: dict[str, list[float]] = defaultdict(list)

    def count(self, name: str, value: int = 1, **tags: Any) -> None:
        with self._lock:
            self.counters[_key(name, tags)] += value

    def observe(self, name: str, value: float, **tags: Any) -> None:
        with self._lock:
            self.histograms[_key(name, tags)].append(value)

    # -- 读取辅助（测试用） ------------------------------------------------
    def get_count(self, name: str, **tags: Any) -> int:
        with self._lock:
            return self.counters.get(_key(name, tags), 0)

    def values(self, name: str, **tags: Any) -> list[float]:
        with self._lock:
            return list(self.histograms.get(_key(name, tags), ()))

    def reset(self) -> None:
        with self._lock:
            self.counters.clear()
            self.histograms.clear()
