"""共享 fixture 与辅助：db 路径 fixture、asyncio.run 包装（不依赖 pytest-asyncio）。

测试稳定性约定：普通用例的 Store 默认把 full_timeout 钉到 5s——FULL 持久化语义
照常验证，但机器负载抖动不再触发 SluiceTimeout 误报（自适应 50ms 起步阈值在
慢机器上会把首批 FULL 提交误判为超时）。需要真实自适应行为的标定用例显式传
``full_timeout_ms=None``；计时语义用例显式传小值钉死，两者均不受本 fixture 影响。
"""

from __future__ import annotations

import asyncio
import functools
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sluice import Store


def run(coro):
    """异步用例统一用 asyncio.run 包裹。"""
    return asyncio.run(coro)


@pytest.fixture()
def db(tmp_path):
    return str(tmp_path / "sluice.db")


@pytest.fixture(autouse=True)
def _stable_full_timeout(monkeypatch):
    """普通用例的 Store 默认 full_timeout=5s；显式传参的用例（标定/计时语义）不受影响。"""
    orig = Store.__init__

    @functools.wraps(orig)
    def patched(self, path, *args, **kwargs):
        kwargs.setdefault("full_timeout_ms", 5000.0)
        return orig(self, path, *args, **kwargs)

    monkeypatch.setattr(Store, "__init__", patched)
