"""公共类型：Durability、CommitResult、Op 协议与领域标识符。"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, NewType, Protocol, runtime_checkable


class Durability(str, Enum):
    """提交持久性档位。"""

    NORMAL = "normal"  # 遥测：WAL 提交，不 fsync；掉电可能丢上一次 checkpoint 之后的整批
    FULL = "full"  # 命令/配置/位点：插队立即提交并 fsync


@dataclass(frozen=True)
class CommitResult:
    """一次 commit 的结果：每个 op 的返回值按顺序排列。"""

    results: tuple[Any, ...] = ()


# 领域标识符：把「碰巧都是 int」变成语义类型——ts 当 series_id 传、事件 seq 冒充
# outbox_id 等错位在类型检查期即报错。NewType 是恒等函数，运行时零开销；算术运算后
# 退化为 int，需显式再包装（刻意的纪律点：强迫确认「这是新的 id」）。位点类参数
# （next_seq / after_seq / expire_at 等派生值）运算密集，保留裸 int。
SeriesId = NewType("SeriesId", int)
OutboxId = NewType("OutboxId", int)
Seq = NewType("Seq", int)
TimestampMs = NewType("TimestampMs", int)


@runtime_checkable
class Op(Protocol):
    """可提交操作。apply 在存储线程的事务内被调用，返回值进入 CommitResult.results。"""

    def apply(self, conn: Any, ctx: Any) -> Any:  # pragma: no cover - 协议声明
        ...
