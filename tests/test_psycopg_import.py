"""Plugin startup must not import psycopg or abort pytest when libpq is missing."""

from __future__ import annotations

import importlib
import os
import subprocess
import sys
from pathlib import Path

import pytest

import pytest_postgresql._psycopg as psycopg_support
from pytest_postgresql._psycopg import require_psycopg
from pytest_postgresql.factories import client as client_module
from pytest_postgresql.janitor import DatabaseJanitor

_LIBPQ_ERROR = "no pq wrapper available: libpq library not found"
_REPO_ROOT = Path(__file__).resolve().parents[1]


def _block_psycopg_import(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``require_psycopg`` observe the missing-libpq ImportError."""

    class _BrokenImporter:
        @staticmethod
        def import_module(name: str, package: str | None = None) -> object:
            """Raise the missing-libpq ImportError for every import."""
            raise ImportError(_LIBPQ_ERROR)

    monkeypatch.setattr(psycopg_support, "importlib", _BrokenImporter())


def _write_fake_psycopg(directory: Path, marker: Path) -> None:
    """Install a psycopg package that records the import, then raises."""
    package = directory / "psycopg"
    package.mkdir()
    (package / "__init__.py").write_text(
        "from pathlib import Path\n"
        f"Path({str(marker)!r}).write_text('imported', encoding='utf-8')\n"
        f"raise ImportError({_LIBPQ_ERROR!r})\n",
        encoding="utf-8",
    )


def _pythonpath(extra: Path) -> str:
    parts = [str(extra), str(_REPO_ROOT)]
    current = os.environ.get("PYTHONPATH")
    if current:
        parts.append(current)
    return os.pathsep.join(parts)


def _output(result: pytest.RunResult) -> str:
    return f"{result.stdout}\n{result.stderr}"


def _psycopg_imports() -> bool:
    try:
        importlib.import_module("psycopg")
    except ImportError:
        return False
    return True


def _skip_unless_psycopg_imports() -> None:
    if _psycopg_imports():
        return
    pytest.skip("psycopg cannot be imported in this environment")


def test_require_psycopg_returns_when_psycopg_imports() -> None:
    """A working psycopg install does not raise."""
    _skip_unless_psycopg_imports()
    require_psycopg()


def test_require_psycopg_raises_with_install_guidance(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed psycopg import raises ImportError that names libpq and psycopg[binary]."""
    _block_psycopg_import(monkeypatch)
    with pytest.raises(ImportError, match="libpq library not found") as exc_info:
        require_psycopg()
    message = str(exc_info.value)
    assert "pytest-postgresql could not import psycopg" in message
    assert "psycopg[binary]" in message
    assert "PostgreSQL fixture still run" in message


def test_lazy_psycopg_attributes_match_the_real_module() -> None:
    """Patch targets such as ``janitor.psycopg`` resolve to the real module on use."""
    _skip_unless_psycopg_imports()
    import psycopg

    assert getattr(client_module, "psycopg") is psycopg
    assert getattr(client_module, "Connection") is psycopg.Connection
    assert DatabaseJanitor.__module__ == "pytest_postgresql.janitor"
    janitor_module = sys.modules["pytest_postgresql.janitor"]
    assert getattr(janitor_module, "psycopg") is psycopg
    assert getattr(janitor_module, "sql") is psycopg.sql


def test_psycopg_imports_is_false_when_import_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """The import probe reports failure when psycopg cannot be imported."""

    def _raise_import_error(name: str, package: str | None = None) -> object:
        raise ImportError(_LIBPQ_ERROR)

    monkeypatch.setattr(importlib, "import_module", _raise_import_error)
    assert _psycopg_imports() is False


def test_skip_unless_psycopg_imports_skips_when_import_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """Success-path tests skip when this environment cannot import psycopg."""

    def _raise_import_error(name: str, package: str | None = None) -> object:
        raise ImportError(_LIBPQ_ERROR)

    monkeypatch.setattr(importlib, "import_module", _raise_import_error)
    with pytest.raises(pytest.skip.Exception, match="psycopg cannot be imported"):
        _skip_unless_psycopg_imports()


def test_pythonpath_appends_existing_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """An existing PYTHONPATH is preserved after the fake package and repo root."""
    monkeypatch.setenv("PYTHONPATH", "existing-path")
    pythonpath = _pythonpath(tmp_path)
    assert pythonpath.rsplit(os.pathsep, maxsplit=1)[-1] == "existing-path"


def test_unknown_lazy_attribute_raises_attribute_error() -> None:
    """Only the psycopg names are resolved lazily."""
    with pytest.raises(AttributeError, match="no attribute 'missing'"):
        getattr(client_module, "missing")
    janitor_module = sys.modules["pytest_postgresql.janitor"]
    with pytest.raises(AttributeError, match="no attribute 'missing'"):
        getattr(janitor_module, "missing")


def test_plugin_import_does_not_import_psycopg(tmp_path: Path) -> None:
    """Importing the pytest11 entry point must not execute psycopg's import."""
    marker = tmp_path / "psycopg-imported.txt"
    _write_fake_psycopg(tmp_path, marker)
    script = tmp_path / "check_plugin_import.py"
    script.write_text(
        "import pytest_postgresql.plugin\n"
        "import pytest_postgresql.factories\n"
        "import pytest_postgresql.janitor\n"
        "import pytest_postgresql.loader\n"
        "import pytest_postgresql.executors\n",
        encoding="utf-8",
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = _pythonpath(tmp_path)
    completed = subprocess.run(
        [sys.executable, str(script)],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        cwd=tmp_path,
        timeout=60,
    )
    assert completed.returncode == 0, completed.stderr
    assert not marker.exists()


def test_pytest_collects_unrelated_tests_when_psycopg_cannot_be_imported(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``pytest --collect-only`` exits 0 when libpq is missing and no fixture is used."""
    marker = pytester.path / "psycopg-imported.txt"
    _write_fake_psycopg(pytester.path, marker)
    monkeypatch.setenv("PYTHONPATH", _pythonpath(pytester.path))
    pytester.makepyfile(
        """
        def test_unrelated():
            assert True
        """
    )
    result = pytester.runpytest_subprocess("--collect-only", "-q", timeout=60)
    output = _output(result)
    assert result.ret == 0, output
    assert "Error while loading plugin" not in output
    assert "test_unrelated" in output
    assert not marker.exists()


def test_postgresql_fixtures_error_when_psycopg_cannot_be_imported(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Using a PostgreSQL fixture errors that test instead of aborting pytest."""
    marker = pytester.path / "psycopg-imported.txt"
    _write_fake_psycopg(pytester.path, marker)
    monkeypatch.setenv("PYTHONPATH", _pythonpath(pytester.path))
    pytester.makepyfile(
        """
        def test_plugin_is_loaded(request):
            assert request.config.pluginmanager.has_plugin("pytest_postgresql")

        def test_unrelated():
            assert True

        def test_proc(postgresql_proc):
            raise AssertionError("postgresql_proc should have failed during setup")

        def test_client(postgresql):
            raise AssertionError("postgresql should have failed during setup")

        def test_noproc(postgresql_noproc):
            raise AssertionError("postgresql_noproc should have failed during setup")
        """
    )
    result = pytester.runpytest_subprocess("-q", timeout=60)
    output = _output(result)
    assert result.ret != 0, output
    assert "Error while loading plugin" not in output
    result.assert_outcomes(passed=2, errors=3)
    assert "libpq library not found" in output
    assert "pytest-postgresql could not import psycopg" in output
    assert "psycopg[binary]" in output
    assert marker.exists()
