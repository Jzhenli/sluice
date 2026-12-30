"""值编码：SQLite 只能直接绑定 None/int/float/str/bytes。

结构化值（dict/list/bool 等）统一用带前缀标记的 JSON 文本存储，
读回时按前缀还原。普通字符串原样存取；恰好以标记前缀开头的
普通字符串按 JSON 字符串转义存储，防止用户数据被误当作编码载荷解析。
"""

from __future__ import annotations

import json
from typing import Any

_MARK = "\x00sluice-json:"


def encode_value(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, str, bytes)):
        if isinstance(value, bool):
            return _MARK + json.dumps(value)
        if isinstance(value, str) and value.startswith(_MARK):
            # 带标记前缀的普通字符串按 JSON 字符串转义存储：
            # 解码侧 json.loads 原样还原，杜绝类型/值被伪造破坏
            return _MARK + json.dumps(value, ensure_ascii=False)
        return value
    return _MARK + json.dumps(value, ensure_ascii=False)


def decode_value(value: Any) -> Any:
    if isinstance(value, str) and value.startswith(_MARK):
        try:
            return json.loads(value[len(_MARK):])
        except (ValueError, TypeError):
            return value
    return value


def values_equal(a: Any, b: Any) -> bool:
    """按落库规范形态严格比较两值（类型保真、键序无关）。

    Python 的 ``==`` 会把 ``True == 1``、``1 == 1.0`` 视为相等，而 KV 存储经
    JSON 往返保真（bool 与 int/float 类型不同）。CAS 必须区分这些类型，否则
    期望 ``1`` 会误命中存储的 ``True``。以 ``encode_value`` 的落库形态比较同时
    保持「tuple 期望等价于 list 存储形态」的约定。
    """
    ea, eb = encode_value(a), encode_value(b)
    if isinstance(ea, bytes) or isinstance(eb, bytes):
        return type(ea) is type(eb) and ea == eb
    # 先还原为 JSON 往返后的 Python 对象再按 sort_keys 比较：encode_value 对 dict
    # 不排序键，直接对编码后的字符串 dumps 时 sort_keys 无效，会导致同内容不同键序误判。
    da, db = decode_value(ea), decode_value(eb)
    return json.dumps(da, sort_keys=True, ensure_ascii=False) == json.dumps(
        db, sort_keys=True, ensure_ascii=False
    )
