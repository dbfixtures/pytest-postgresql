"""Deferred psycopg import.

Importing psycopg loads libpq. When libpq is missing, that import raises
ImportError even though the psycopg package is installed. Doing it while pytest
loads the pytest11 entry point aborts every test run on that interpreter.
Import psycopg only when a fixture needs it, and skip that fixture with a
warning if the import fails.
"""

from __future__ import annotations

import importlib
import logging
import warnings

import pytest

logger = logging.getLogger(__name__)

_missing_psycopg_warned = False
_psycopg_ready = False


def _missing_psycopg_reason(exc: ImportError) -> str:
    """Build the skip and warning message for a failed psycopg import."""
    detail = " ".join(str(exc).split()) or exc.__class__.__name__
    return (
        "pytest-postgresql skipped because psycopg could not be imported "
        f"({detail}). Tests that do not use a PostgreSQL fixture still run. "
        "To use the fixtures, install libpq or the self-contained extra: "
        "pip install 'psycopg[binary]'."
    )


def require_psycopg() -> None:
    """Import psycopg, or skip the calling test when that import fails."""
    global _missing_psycopg_warned, _psycopg_ready
    try:
        module = importlib.import_module("psycopg")
    except ImportError as exc:
        reason = _missing_psycopg_reason(exc)
        if not _missing_psycopg_warned:
            # Mark the warning as issued before emitting it. An error filter
            # raises PytestWarning from warnings.warn and must not block the skip.
            _missing_psycopg_warned = True
            logger.warning("%s", reason)
            try:
                warnings.warn(reason, pytest.PytestWarning, stacklevel=2)
            except pytest.PytestWarning:
                logger.debug("missing psycopg PytestWarning was treated as an error; skipping the test")
        pytest.skip(reason)

    if not _psycopg_ready:
        logger.debug("psycopg %s is available", getattr(module, "__version__", "unknown"))
        _psycopg_ready = True
