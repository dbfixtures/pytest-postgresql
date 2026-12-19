"""Deferred psycopg import.

Importing psycopg loads libpq. When libpq is missing, that import raises
ImportError even though the psycopg package is installed. Doing it while pytest
loads the pytest11 entry point aborts every test run on that interpreter.
Import psycopg only when a fixture needs it, and raise a clear ImportError if
that import fails.
"""

from __future__ import annotations

import importlib
import logging
from collections.abc import Mapping
from types import ModuleType
from typing import Any

logger = logging.getLogger(__name__)


class LazyModule:
    """Stand-in for a module that is imported on first use."""

    def __init__(self, module_name: str) -> None:
        """Store the module path to import later."""
        self._module_name = module_name

    def resolve(self) -> ModuleType:
        """Import and return the real module."""
        logger.debug("Resolving lazy module %s", self._module_name)
        return importlib.import_module(self._module_name)

    def __getattr__(self, name: str) -> Any:
        """Forward attribute access to the imported module."""
        return getattr(self.resolve(), name)


class LazyAttr:
    """Stand-in for a module attribute that is imported on first use."""

    def __init__(self, module_name: str, attr_name: str) -> None:
        """Store the module path and attribute to import later."""
        self._module_name = module_name
        self._attr_name = attr_name

    def resolve(self) -> Any:
        """Import the module and return the named attribute."""
        logger.debug("Resolving lazy attribute %s.%s", self._module_name, self._attr_name)
        return getattr(importlib.import_module(self._module_name), self._attr_name)

    def __getattr__(self, name: str) -> Any:
        """Forward attribute access to the imported object."""
        return getattr(self.resolve(), name)


class ResolvingModule(ModuleType):
    """Module type that replaces lazy driver bindings with the real objects."""

    def __getattribute__(self, name: str) -> Any:
        """Resolve lazy bindings on attribute access and cache the real object."""
        value = ModuleType.__getattribute__(self, name)
        if isinstance(value, (LazyModule, LazyAttr)):
            resolved = value.resolve()
            ModuleType.__setattr__(self, name, resolved)
            return resolved
        return value


def bind_lazy_driver_attrs(module: ModuleType, attrs: Mapping[str, LazyModule | LazyAttr]) -> None:
    """Expose lazy driver names in ``module`` without importing psycopg yet."""
    module.__class__ = ResolvingModule
    for name, value in attrs.items():
        setattr(module, name, value)


def bind_janitor_driver_attrs(module: ModuleType) -> None:
    """Bind lazy psycopg names used by janitor annotations and patches."""
    bind_lazy_driver_attrs(
        module,
        {
            "psycopg": LazyModule("psycopg"),
            "sql": LazyModule("psycopg.sql"),
            "AsyncConnection": LazyAttr("psycopg", "AsyncConnection"),
            "AsyncCursor": LazyAttr("psycopg", "AsyncCursor"),
            "Connection": LazyAttr("psycopg", "Connection"),
            "Cursor": LazyAttr("psycopg", "Cursor"),
        },
    )


def bind_client_driver_attrs(module: ModuleType) -> None:
    """Bind lazy psycopg names used by client factory annotations and patches."""
    bind_lazy_driver_attrs(
        module,
        {
            "psycopg": LazyModule("psycopg"),
            "AsyncConnection": LazyAttr("psycopg", "AsyncConnection"),
            "Connection": LazyAttr("psycopg", "Connection"),
        },
    )


def require_psycopg() -> None:
    """Import psycopg, or raise ImportError with install guidance."""
    try:
        module = importlib.import_module("psycopg")
    except ImportError as exc:
        detail = " ".join(str(exc).split()) or exc.__class__.__name__
        message = (
            "pytest-postgresql could not import psycopg "
            f"({detail}). Tests that do not use a PostgreSQL fixture still run. "
            "To use the fixtures, install libpq or the self-contained extra: "
            "pip install 'psycopg[binary]'."
        )
        logger.error("%s", message)
        raise ImportError(message) from exc

    logger.debug("psycopg %s is available", getattr(module, "__version__", "unknown"))
