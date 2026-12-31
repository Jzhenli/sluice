"""sluice —— 嵌入式网关的「总线 + 存储」基础库（纯标准库依赖）。

四个门面：Bus / Store / DurableLog / Kv。``Tasks`` 是存储层任务组件
（非门面），由应用调度触发。
实现对应 ``docs/design.md``。
"""

from __future__ import annotations

from .bus import Bus, Policy, PublishResult, Subscription
from .errors import (
    BusClosed,
    ConsumeConflictError,
    SluiceError,
    SluiceTimeout,
    SqliteVersionError,
    StoreBusy,
    StoreClosed,
    StoreWriteError,
)
from .kv import MISSING, Kv, KvChange
from .log import DlqRecord, DurableLog, Event
from .metrics import InMemoryMetrics, Metrics, NullMetrics
from .source import Source
from .store import Retention, Store
from .tasks import TaskName, Tasks
from .types import CommitResult, Durability, OutboxId, Seq, SeriesId, TimestampMs

__version__ = "0.4.4"

__all__ = [
    "Bus",
    "BusClosed",
    "Policy",
    "PublishResult",
    "Subscription",
    "Store",
    "Durability",
    "CommitResult",
    "SeriesId",
    "OutboxId",
    "Seq",
    "TimestampMs",
    "TaskName",
    "DurableLog",
    "Event",
    "DlqRecord",
    "Kv",
    "KvChange",
    "MISSING",
    "Metrics",
    "NullMetrics",
    "InMemoryMetrics",
    "Retention",
    "Tasks",
    "Source",
    "SluiceError",
    "StoreBusy",
    "StoreClosed",
    "SluiceTimeout",
    "SqliteVersionError",
    "ConsumeConflictError",
    "StoreWriteError",
    "__version__",
]
