"""sluice 公共异常。"""

from __future__ import annotations


class SluiceError(RuntimeError):
    """sluice 抛出异常的基类。"""


class StoreBusy(SluiceError):
    """有界事务队列已满，提交被显式拒绝（不静默丢弃）。"""


class StoreClosed(SluiceError):
    """Store 已关闭。"""


class BusClosed(SluiceError):
    """Bus 已关闭。"""


class SqliteVersionError(SluiceError):
    """SQLite 版本低于 WAL-reset 缺陷修复版本，且未允许降级。"""


class SluiceTimeout(SluiceError):
    """FULL 提交在 full_timeout 内未落盘。调用方不知道结果，须按幂等重试。"""


class ConsumeConflictError(SluiceError):
    """同一 (consumer, stream) 已有 consume 在运行（v1 单消费者约束，design §4.3）。"""


class StoreWriteError(SluiceError):
    """存储后端执行出错（包装原始 sqlite3.Error；``__cause__`` 保留根因）。

    应用侧 op 抛出的异常不属于后端错误，Store 原样透传、不包装。
    """
