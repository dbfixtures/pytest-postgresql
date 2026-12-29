"""Shared helpers for optional pytest-asyncio integration."""

from __future__ import annotations

from types import ModuleType
from typing import TypeGuard

from packaging.version import parse

_MIN_PYTEST_ASYNCIO_VERSION = parse("1.4.0")


def supports_loop_factories(pytest_asyncio: ModuleType | None) -> TypeGuard[ModuleType]:
    """Return True when pytest-asyncio is installed at a version that supports loop factories."""
    if pytest_asyncio is None:
        return False
    return parse(pytest_asyncio.__version__) >= _MIN_PYTEST_ASYNCIO_VERSION
