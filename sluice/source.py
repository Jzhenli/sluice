"""Source 协议：采集源的接口与健康状态（design.md §4）。

库只定义协议，不提供实现——轮询源与订阅源由应用侧插件实现，
采集层只向 Bus 投递，不直接写 Store。
"""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class Source(Protocol):
    """采集源协议。"""

    name: str

    async def start(self, bus: Any) -> None:
        """启动采集，向 bus 发布消息。"""
        ...

    async def stop(self) -> None:
        """停止采集并释放资源。"""
        ...

    def health(self) -> dict[str, Any]:
        """返回健康状态（最后一次成功采集时间、错误计数等）。"""
        ...
