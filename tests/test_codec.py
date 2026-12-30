"""_codec 测试：标记前缀防伪造与基本往返。"""

from __future__ import annotations

from sluice._codec import decode_value, encode_value


def test_marker_prefixed_string_roundtrip():
    """用户字符串恰好以标记前缀开头时，不得被误当作编码载荷解析（P1-5）。"""
    s = "\x00sluice-json:123"
    encoded = encode_value(s)
    assert encoded != s  # 必须转义存储，而非原样透传
    assert decode_value(encoded) == s  # 解码原样还原


def test_basic_roundtrips():
    assert decode_value(encode_value(None)) is None
    assert decode_value(encode_value(123)) == 123
    assert decode_value(encode_value("plain")) == "plain"
    assert decode_value(encode_value(True)) is True
    assert decode_value(encode_value({"a": [1, 2]})) == {"a": [1, 2]}
    assert decode_value(encode_value([1, "x"])) == [1, "x"]
    assert decode_value(encode_value(b"raw")) == b"raw"
