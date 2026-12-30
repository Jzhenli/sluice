"""SQLite 版本兼容性检查。

WAL-reset bug（官方 2026-03-03 发现并修复）：存在于 3.7.0 → 3.51.2 的全部
版本，修复于 3.51.3（2026-03-13）。官方 bug 页（wal.html §11）称对
3.44.6 / 3.50.7 做了回移；注：版本年表中这两个微版本未见发布记录，
实际的跨分支补丁是 2026-11-13 的 3.44.7 / 3.50.8（与 3.53.6 同日发布）。
阈值取官方页口径即可同时覆盖两者（3.44.7 ≥ 3.44.6）。触发条件是「两个及
以上连接在独立线程/进程里同时写或同时 checkpoint」。本库的结构（单写者
线程 + 仅存储线程 checkpoint）已规避该触发模式；这里仍做版本自检，低于
安全版本时要求显式降级。

特例：3.52.0（2026-03-06）发布于修复版 3.51.3 之前一周，随后被官方撤回，
其功能全部移入 3.53.0；3.53.0 的发布说明首条即「Fix the WAL-reset
database corruption bug」，证明 3.52.0 不含修复。其版本号虽大于 3.51.3，
仍须判为不安全。
"""

from __future__ import annotations

MIN_SQLITE_VERSION = (3, 51, 3)
# 键用 tuple[int, ...]：parse_version 的返回长度可变（"3.51" → (3, 51)），切片后同型
_BACKPORTS: dict[tuple[int, ...], tuple[int, int, int]] = {(3, 44): (3, 44, 6), (3, 50): (3, 50, 7)}
# 3.52 整支判为不安全：仅存在被撤回的 3.52.0，不含修复（见模块 docstring）
_UNSAFE_BRANCHES: set[tuple[int, ...]] = {(3, 52)}


def parse_version(version: str) -> tuple[int, ...]:
    parts = []
    for piece in version.split("."):
        digits = "".join(ch for ch in piece if ch.isdigit())
        if not digits:
            break
        parts.append(int(digits))
    return tuple(parts)


def is_wal_reset_safe(version: str | tuple[int, ...]) -> bool:
    """判断 SQLite 版本是否已包含 WAL-reset 缺陷修复。"""
    v = parse_version(version) if isinstance(version, str) else tuple(version)
    if v[:2] in _UNSAFE_BRANCHES:
        return False
    if v >= MIN_SQLITE_VERSION:
        return True
    branch = _BACKPORTS.get(v[:2])
    return branch is not None and v >= branch
