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

logger = logging.getLogger(__name__)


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
