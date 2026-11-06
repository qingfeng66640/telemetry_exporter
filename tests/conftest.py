"""自带测试按框架顶层插件包语义导入，并向上定位 Neo-MoFox 根。"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest


def find_project_root(start: Path) -> Path:
    """从插件自带测试目录定位宿主，避免依赖固定 parents 层数。"""
    for candidate in (start, *start.parents):
        if (candidate / "src/app/plugin_system").is_dir() and (
            candidate / "pyproject.toml"
        ).is_file():
            return candidate
    raise RuntimeError("无法定位 Neo-MoFox 项目根")


ROOT = find_project_root(Path(__file__).resolve().parent)
for path in (ROOT, ROOT / "plugins"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))


def pytest_configure(config: pytest.Config) -> None:
    """在 Windows 上使用测试套件既有的 Selector 事件循环策略。"""
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


@pytest.fixture(scope="session")
def event_loop_policy() -> asyncio.AbstractEventLoopPolicy:
    """保持与主仓集成测试相同的事件循环策略。"""
    if sys.platform == "win32":
        return asyncio.WindowsSelectorEventLoopPolicy()
    return asyncio.get_event_loop_policy()
