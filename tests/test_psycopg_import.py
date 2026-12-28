"""Plugin startup must not import psycopg or abort pytest when libpq is missing."""

from __future__ import annotations

import importlib
import os
import subprocess
import sys
import typing
from pathlib import Path

import pytest

import pytest_postgresql._psycopg as psycopg_support
from pytest_postgresql._psycopg import LazyAttr, LazyModule, require_psycopg
from pytest_postgresql.factories import client as client_module
from pytest_postgresql.factories.client import postgresql, postgresql_async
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


def _setup_error_section(output: str, test_name: str) -> str:
    """Return the pytest setup-error report for one test."""
    marker = f"ERROR at setup of {test_name}"
    start = output.find(marker)
    assert start != -1, output
    search_from = start + len(marker)
    next_markers = [
        index
        for index in (
            output.find("ERROR at setup of ", search_from),
            output.find("FAILURES", search_from),
            output.find("short test summary", search_from),
        )
        if index != -1
    ]
    end = min(next_markers) if next_markers else len(output)
    return output[start:end]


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
    driver = importlib.import_module("psycopg")

    factory_hints = typing.get_type_hints(postgresql)
    assert factory_hints["return"].__args__[1].__args__[0] is driver.Connection
    inner = postgresql("postgresql_proc")
    assert typing.get_type_hints(inner)["return"].__args__[0] is driver.Connection
    assert typing.get_type_hints(DatabaseJanitor.cursor)["return"].__args__[0] is driver.Cursor
    assert getattr(client_module, "psycopg") is driver
    assert getattr(client_module, "Connection") is driver.Connection
    assert DatabaseJanitor.__module__ == "pytest_postgresql.janitor"
    janitor_module = sys.modules["pytest_postgresql.janitor"]
    assert getattr(janitor_module, "psycopg") is driver
    assert getattr(janitor_module, "sql") is driver.sql
    assert typing.get_type_hints(DatabaseJanitor.__init__)["isolation_level"] == driver.IsolationLevel | None
    assert factory_hints["isolation_level"] == driver.IsolationLevel | None
    assert LazyModule("psycopg").connect is driver.connect
    assert LazyAttr("psycopg", "Connection").resolve() is driver.Connection
    assert LazyAttr("psycopg", "Connection").__name__ == "Connection"


def test_async_stub_annotations_resolve_driver_types(monkeypatch: pytest.MonkeyPatch) -> None:
    """The missing-asyncio stub keeps a resolvable async connection return type."""
    _skip_unless_psycopg_imports()
    driver = importlib.import_module("psycopg")
    monkeypatch.setattr(client_module, "pytest_asyncio", None)
    async_inner = postgresql_async("postgresql_proc")
    assert typing.get_type_hints(async_inner)["return"].__args__[0] is driver.AsyncConnection


def test_get_type_hints_resolve_driver_types_before_cache_population(tmp_path: Path) -> None:
    """Runtime annotation inspection returns real driver types before lazy names are accessed."""
    _skip_unless_psycopg_imports()
    script = tmp_path / "check_type_hints.py"
    script.write_text(
        "import typing\n"
        "import pytest_postgresql.factories.client as client\n"
        "from pytest_postgresql.factories.client import postgresql, postgresql_async\n"
        "from pytest_postgresql.janitor import DatabaseJanitor\n"
        "import psycopg\n"
        "assert type(client.__dict__['Connection']).__name__ == 'LazyAttr'\n"
        "assert typing.get_type_hints(postgresql)['return'].__args__[1].__args__[0] is psycopg.Connection\n"
        "inner = postgresql('postgresql_proc')\n"
        "assert typing.get_type_hints(inner)['return'].__args__[0] is psycopg.Connection\n"
        "async_inner = postgresql_async('postgresql_proc')\n"
        "assert typing.get_type_hints(async_inner)['return'].__args__[0] is psycopg.AsyncConnection\n"
        "assert typing.get_type_hints(DatabaseJanitor.cursor)['return'].__args__[0] is psycopg.Cursor\n",
        encoding="utf-8",
    )
    env = os.environ.copy()
    env.pop("PYTHONOPTIMIZE", None)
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


def test_psycopg_import_module_collects_when_libpq_is_missing(tmp_path: Path) -> None:
    """Collecting this module must succeed when psycopg cannot import libpq."""
    marker = tmp_path / "psycopg-imported.txt"
    _write_fake_psycopg(tmp_path, marker)
    env = os.environ.copy()
    env["PYTHONPATH"] = _pythonpath(tmp_path)
    env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
    env.pop("PYTEST_PLUGINS", None)
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "--collect-only",
            "-q",
            "-p",
            "pytest_postgresql",
            str(_REPO_ROOT / "tests" / "test_psycopg_import.py"),
        ],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        cwd=tmp_path,
        timeout=60,
    )
    output = f"{completed.stdout}\n{completed.stderr}"
    assert completed.returncode == 0, output
    assert "ERROR collecting" not in output
    assert "test_plugin_import_does_not_import_psycopg" in output
    assert not marker.exists()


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
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    monkeypatch.delenv("PYTEST_PLUGINS", raising=False)
    pytester.makepyfile(
        """
        def test_unrelated():
            assert True
        """
    )
    result = pytester.runpytest_subprocess(
        "-p",
        "pytest_postgresql",
        "--collect-only",
        "--trace-config",
        "-q",
        timeout=60,
    )
    output = _output(result)
    assert result.ret == 0, output
    assert "Error while loading plugin" not in output
    assert "pytest_postgresql" in output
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
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    monkeypatch.delenv("PYTEST_PLUGINS", raising=False)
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
    result = pytester.runpytest_subprocess("-p", "pytest_postgresql", "--show-capture=no", timeout=60)
    output = _output(result)
    assert result.ret != 0, output
    assert "Error while loading plugin" not in output
    result.assert_outcomes(passed=2, errors=3)
    for test_name in ("test_proc", "test_client", "test_noproc"):
        section = _setup_error_section(output, test_name)
        assert "ImportError" in section
        assert "libpq library not found" in section
        assert "pytest-postgresql could not import psycopg" in section
        assert "psycopg[binary]" in section
    assert marker.exists()


def test_postgresql_client_reports_missing_libpq_without_process_fixture(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client fixture still reports the libpq error when its process fixture does not import psycopg."""
    marker = pytester.path / "psycopg-imported.txt"
    _write_fake_psycopg(pytester.path, marker)
    monkeypatch.setenv("PYTHONPATH", _pythonpath(pytester.path))
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    monkeypatch.delenv("PYTEST_PLUGINS", raising=False)
    pytester.makepyfile(
        """
        import pytest

        @pytest.fixture
        def stub_proc():
            class Proc:
                host = "127.0.0.1"
                port = 5432
                user = "postgres"
                password = None
                options = ""
                dbname = "tests"
                template_dbname = "tests_tmpl"
                maintenance_dbname = "postgres"
                create_strategy = None
            return Proc()

        from pytest_postgresql.factories import postgresql

        postgresql_client = postgresql("stub_proc")

        def test_client(postgresql_client):
            raise AssertionError("postgresql client should have failed during setup")
        """
    )
    pytester.makeconftest("import pytest_postgresql\n")
    result = pytester.runpytest_subprocess("-p", "pytest_postgresql", "--show-capture=no", timeout=60)
    output = _output(result)
    assert result.ret != 0, output
    result.assert_outcomes(errors=1)
    section = _setup_error_section(output, "test_client")
    assert "ImportError" in section
    assert "libpq library not found" in section
    assert "pytest-postgresql could not import psycopg" in section
    assert "psycopg[binary]" in section
    assert marker.exists()
