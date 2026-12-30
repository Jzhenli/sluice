"""时间与日期工具（时间戳一律为 Unix 毫秒整数，日期按 UTC 切分）。"""

from __future__ import annotations

import time
from datetime import date, datetime, timezone

from .types import TimestampMs

DAY_MS = 86_400_000

_clock_offset_ms = 0  # 测试专用虚拟时钟偏移（生产恒为 0）


def set_clock_offset_ms(offset_ms: int) -> None:
    """测试专用：整体平移库内时钟（毫秒，可为负），让 TTL/保留期/跨天边界可确定性测试。生产代码不得调用。"""
    global _clock_offset_ms
    _clock_offset_ms = int(offset_ms)


def now_ms() -> TimestampMs:
    return TimestampMs(int(time.time() * 1000) + _clock_offset_ms)


def day_key(ts_ms: int) -> str:
    """毫秒时间戳 → UTC 日期键 YYYYMMDD。"""
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%Y%m%d")


def day_key_to_date(key: str) -> date:
    return datetime.strptime(key, "%Y%m%d").date()


def date_to_ms(d: date) -> int:
    """UTC 某日零点对应的毫秒时间戳。"""
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp() * 1000)


def parse_day_table(name: str) -> date | None:
    """从 sample_YYYYMMDD 解析日期；不是按天表返回 None。"""
    if not name.startswith("sample_"):
        return None
    suffix = name[7:]
    if len(suffix) != 8 or not suffix.isdigit():
        return None
    try:
        return day_key_to_date(suffix)
    except ValueError:
        return None
