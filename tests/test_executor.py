"""Test various executor behaviours."""

import logging
import os
import platform
import socket
import tempfile
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Self, cast
from unittest.mock import AsyncMock, MagicMock, patch

import psycopg
import pytest
from packaging.version import parse
from port_for import PortForException, get_port
from psycopg import Connection

import pytest_postgresql.factories.process as process
from pytest_postgresql.config import get_config
from pytest_postgresql.exceptions import ExecutableMissingException, PostgreSQLUnsupported
from pytest_postgresql.executors import PostgreSQLExecutor
from pytest_postgresql.factories import _pg, postgresql, postgresql_async, postgresql_noproc, postgresql_proc
from pytest_postgresql.factories.noprocess import (
    _hostaddr_from_service_file,
    _postgres_available,
    _postgres_confirmed_reachable,
    _same_endpoint,
    _server_unreachable,
    _user_service_file,
    xdistify_dbname,
)
from pytest_postgresql.factories.process import (
    _acquire_port_lock,
    _cleanup_executor_resources,
    _pg_port,
    _port_directory,
)
from pytest_postgresql.retry import retry


@pytest.fixture(autouse=True)
def _clear_libpq_address_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep availability probes independent of the developer's libpq environment."""
    monkeypatch.delenv("PGHOSTADDR", raising=False)
    monkeypatch.delenv("PGHOST", raising=False)
    monkeypatch.delenv("PGSERVICE", raising=False)
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.delenv("PGSYSCONFDIR", raising=False)


class _FailingPortLock:
    """Port-lock handle whose write fails after exclusive creation."""

    def __init__(self, handle: Any) -> None:
        """Wrap an already created lock-file handle."""
        self._handle = handle

    def write(self, _data: str) -> int:
        """Fail the lock-file write."""
        raise OSError("disk full")

    def __enter__(self) -> Self:
        """Enter the wrapped lock-file context."""
        self._handle.__enter__()
        return self

    def __exit__(self, *args: object) -> None:
        """Close the wrapped lock-file handle."""
        self._handle.__exit__(*args)


class _ProbeConnection:
    """Stand-in libpq connection used by availability-probe tests."""

    def close(self) -> None:
        """Close the fake connection."""
        return None


def _patch_libpq_probe(monkeypatch: pytest.MonkeyPatch, *, available: bool) -> MagicMock:
    """Replace the noproc libpq probe with a deterministic success or refusal."""
    fake_psycopg = MagicMock()
    fake_psycopg.Error = psycopg.Error
    if available:
        fake_psycopg.connect.return_value = _ProbeConnection()
    else:
        fake_psycopg.connect.side_effect = psycopg.OperationalError("connection refused")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._psycopg", lambda: fake_psycopg)
    return fake_psycopg


class UnitTestPostgreSQLExecutor(PostgreSQLExecutor):
    """PostgreSQLExecutor variant that skips __del__ cleanup in unit tests."""

    def __del__(self) -> None:
        """Skip teardown that would invoke pg_ctl during garbage collection."""


def _minimal_executor(
    datadir: str, *, executable: str = "/usr/bin/pg_ctl", **kwargs: Any
) -> UnitTestPostgreSQLExecutor:
    """Build a PostgreSQLExecutor for unit tests without starting PostgreSQL."""
    return UnitTestPostgreSQLExecutor(
        executable=executable,
        host="127.0.0.1",
        port=5432,
        datadir=datadir,
        unixsocketdir="/tmp/socket",
        logfile="/tmp/log",
        startparams="-w",
        dbname="test",
        **kwargs,
    )


def assert_executor_start_stop(executor: PostgreSQLExecutor) -> None:
    """Check that the executor is working."""
    with executor:
        assert executor.running()
        # Retry the connection: under parallel xdist runs the TCP port
        # becomes accessible before PostgreSQL finishes database recovery,
        # so an immediate connect may raise OperationalError with
        # "the database system is starting up".
        conn = retry(
            lambda: psycopg.connect(
                dbname=executor.user,
                user=executor.user,
                password=executor.password,
                host=executor.host,
                port=executor.port,
            ),
            possible_exception=psycopg.OperationalError,
        )
        conn.close()
        with pytest.raises(psycopg.OperationalError):
            psycopg.connect(
                dbname=executor.user,
                user=executor.user,
                password="bogus",
                host=executor.host,
                port=executor.port,
            )
    assert not executor.running()


class PatchedPostgreSQLExecutor(PostgreSQLExecutor):
    """PostgreSQLExecutor that always says it's 8.9 version."""

    @property
    def version(self) -> Any:
        """Overwrite version, to always return highest unsupported version."""
        return parse("8.9")


def test_unsupported_version(request: pytest.FixtureRequest) -> None:
    """Check that the error gets raised on unsupported postgres version."""
    config = get_config(request)
    port = get_port(config.port)
    assert port is not None
    executor = PatchedPostgreSQLExecutor(
        executable=config.exec,
        host=config.host,
        port=port,
        datadir="/tmp/error",
        unixsocketdir=config.unixsocketdir,
        logfile="/tmp/version.error.log",
        startparams=config.startparams,
        dbname="random_name",
    )

    with pytest.raises(PostgreSQLUnsupported) as exc_info:
        executor.start()

    assert str(exc_info.value) == (
        "Your version of PostgreSQL is not supported. "
        "Consider updating to PostgreSQL 14 at least. "
        "The currently installed version of PostgreSQL: 8.9."
    )


def test_version_reports_missing_executable(tmp_path: Path) -> None:
    """A missing pg_ctl is reported by the version check with the discovery remedies."""
    executor = _minimal_executor(str(tmp_path), executable=str(tmp_path / "missing" / "pg_ctl"))

    with pytest.raises(ExecutableMissingException) as exc_info:
        executor.version

    message = str(exc_info.value)
    assert "Could not run" in message
    assert "to read the PostgreSQL version" in message
    assert "--postgresql-exec" in message
    assert isinstance(exc_info.value.__cause__, OSError)


def test_clean_directory_retains_directory_initialised_on_rmtree_failure(tmp_path: Path) -> None:
    """Failed rmtree must not clear _directory_initialised."""
    datadir = tmp_path / "data"
    datadir.mkdir()
    executor = _minimal_executor(str(datadir))
    executor._directory_initialised = True

    with (
        patch.object(executor, "running_state", return_value=False),
        patch("pytest_postgresql.executors.proc.shutil.rmtree", side_effect=OSError("permission denied")),
    ):
        executor.clean_directory()

    assert executor._directory_initialised is True


def test_clean_directory_clears_directory_initialised_on_success(tmp_path: Path) -> None:
    """Successful rmtree must clear _directory_initialised."""
    datadir = tmp_path / "data"
    datadir.mkdir()
    executor = _minimal_executor(str(datadir))
    executor._directory_initialised = True

    with (
        patch.object(executor, "running_state", return_value=False),
        patch("pytest_postgresql.executors.proc.shutil.rmtree") as rmtree_mock,
    ):
        executor.clean_directory()

    rmtree_mock.assert_called_once_with(str(datadir))
    assert executor._directory_initialised is False


def test_clean_directory_skips_removal_when_status_is_unknown(tmp_path: Path) -> None:
    """Unknown pg_ctl status must not delete a data directory that may still be live."""
    datadir = tmp_path / "data"
    datadir.mkdir()
    (datadir / "PG_VERSION").write_text("16\n", encoding="utf-8")
    executor = _minimal_executor(str(datadir))
    executor._directory_initialised = True

    with (
        patch.object(executor, "running_state", return_value=None),
        patch("pytest_postgresql.executors.proc.shutil.rmtree") as rmtree_mock,
    ):
        executor.clean_directory()

    rmtree_mock.assert_not_called()
    assert datadir.is_dir()
    assert executor._directory_initialised is True


def test_clean_directory_removes_incomplete_datadir_when_status_is_unknown(tmp_path: Path) -> None:
    """An incomplete data directory can be replaced even when pg_ctl status is unknown."""
    datadir = tmp_path / "data"
    datadir.mkdir()
    (datadir / "postgresql.conf").write_text("# leftover\n", encoding="utf-8")
    executor = _minimal_executor(str(datadir))
    executor._directory_initialised = True

    with patch.object(executor, "running_state", return_value=None):
        executor.clean_directory()

    assert not datadir.exists()
    assert executor._directory_initialised is False


def test_init_directory_logs_password_file_cleanup_failure(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Password file cleanup failures are logged without masking init errors."""
    datadir = tmp_path / "data"
    executor = _minimal_executor(str(datadir), password="secret")

    with (
        patch.object(executor, "clean_directory"),
        patch.object(executor, "_run_initdb"),
        patch("pytest_postgresql.executors.proc.os.unlink", side_effect=OSError("busy")),
        caplog.at_level(logging.WARNING, logger="pytest_postgresql.executor"),
    ):
        executor.init_directory()

    assert any("Failed to remove password file" in record.message for record in caplog.records)
    assert executor._directory_initialised is True


def test_postgresql_client_closes_on_pre_yield_failure() -> None:
    """Sync client fixture closes the connection when setup fails before yield."""
    fixture_func = postgresql("postgresql_proc", isolation_level=psycopg.IsolationLevel.SERIALIZABLE)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    conn_mock = MagicMock()
    type(conn_mock).isolation_level = property(
        lambda self: psycopg.IsolationLevel.READ_COMMITTED,
        lambda self, value: (_ for _ in ()).throw(RuntimeError("level failed")),
    )

    proc_mock = MagicMock()
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.dbname = "tests"
    proc_mock.create_strategy = None
    proc_mock.template_dbname = "tests_tmpl"
    proc_mock.version = 14

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.__enter__ = MagicMock(return_value=janitor_mock)
    janitor_mock.__exit__ = MagicMock(return_value=False)

    with (
        patch("pytest_postgresql.factories.client.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.client.DatabaseJanitor", return_value=janitor_mock),
        patch("pytest_postgresql.factories.client.psycopg.connect", return_value=conn_mock),
    ):
        get_config_mock.return_value = MagicMock(drop_test_database=False)
        generator = raw_func(request_mock)
        with pytest.raises(RuntimeError, match="level failed"):
            next(generator)

    conn_mock.close.assert_called_once()


@pytest.mark.asyncio
async def test_postgresql_async_client_closes_on_pre_yield_failure() -> None:
    """Async client fixture closes the connection when setup fails before yield."""
    fixture_func = postgresql_async("postgresql_proc", isolation_level=psycopg.IsolationLevel.SERIALIZABLE)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    conn_mock = MagicMock()
    conn_mock.set_isolation_level = AsyncMock(side_effect=RuntimeError("level failed"))
    conn_mock.close = AsyncMock()

    proc_mock = MagicMock()
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.dbname = "tests"
    proc_mock.create_strategy = None
    proc_mock.template_dbname = "tests_tmpl"
    proc_mock.version = 14

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.__aenter__ = AsyncMock(return_value=janitor_mock)
    janitor_mock.__aexit__ = AsyncMock(return_value=False)

    with (
        patch("pytest_postgresql.factories.client.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.client.AsyncDatabaseJanitor", return_value=janitor_mock),
        patch("pytest_postgresql.factories.client.AsyncConnection.connect", new=AsyncMock(return_value=conn_mock)),
    ):
        get_config_mock.return_value = MagicMock(drop_test_database=False)
        generator = raw_func(request_mock)
        with pytest.raises(RuntimeError, match="level failed"):
            await generator.__anext__()

    conn_mock.close.assert_awaited_once()


def test_postgresql_client_uses_replaced_psycopg_module() -> None:
    """Replacing ``client.psycopg`` still reaches the sync fixture connection call."""
    fixture_func = postgresql("postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    conn_mock = MagicMock()
    fake_psycopg = MagicMock()
    fake_psycopg.connect.return_value = conn_mock

    proc_mock = MagicMock()
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.dbname = "tests"
    proc_mock.create_strategy = None
    proc_mock.template_dbname = "tests_tmpl"
    proc_mock.maintenance_dbname = "postgres"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.__enter__ = MagicMock(return_value=janitor_mock)
    janitor_mock.__exit__ = MagicMock(return_value=False)

    with (
        patch("pytest_postgresql.factories.client.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.client.DatabaseJanitor", return_value=janitor_mock),
        patch("pytest_postgresql.factories.client.psycopg", fake_psycopg),
    ):
        get_config_mock.return_value = MagicMock(drop_test_database=False)
        generator = raw_func(request_mock)
        assert next(generator) is conn_mock
        with pytest.raises(StopIteration):
            next(generator)

    fake_psycopg.connect.assert_called_once()
    conn_mock.close.assert_called_once()


def test_postgresql_client_uses_captured_noproc_hostaddr() -> None:
    """Sync client connections keep the hostaddr captured by the noproc fixture."""
    fixture_func = postgresql("postgresql_noproc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    conn_mock = MagicMock()
    proc_mock = MagicMock()
    proc_mock.host = "database.invalid"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.dbname = "tests"
    proc_mock.create_strategy = None
    proc_mock.template_dbname = "tests_tmpl"
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.hostaddr = "127.0.0.1"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock
    janitor_mock = MagicMock()
    janitor_mock.__enter__ = MagicMock(return_value=janitor_mock)
    janitor_mock.__exit__ = MagicMock(return_value=False)

    with (
        patch("pytest_postgresql.factories.client.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.client.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
        patch("pytest_postgresql.factories.client.psycopg.connect", return_value=conn_mock) as connect_mock,
    ):
        get_config_mock.return_value = MagicMock(drop_test_database=False)
        generator = raw_func(request_mock)
        assert next(generator) is conn_mock
        with pytest.raises(StopIteration):
            next(generator)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.1"
    assert connect_mock.call_args.kwargs["hostaddr"] == "127.0.0.1"


@pytest.mark.asyncio
async def test_postgresql_async_client_uses_replaced_async_connection() -> None:
    """Replacing ``client.AsyncConnection`` still reaches the async fixture connection call."""
    fixture_func = postgresql_async("postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    conn_mock = MagicMock()
    conn_mock.close = AsyncMock()
    fake_async_connection = MagicMock()
    fake_async_connection.connect = AsyncMock(return_value=conn_mock)

    proc_mock = MagicMock()
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.dbname = "tests"
    proc_mock.create_strategy = None
    proc_mock.template_dbname = "tests_tmpl"
    proc_mock.maintenance_dbname = "postgres"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.__aenter__ = AsyncMock(return_value=janitor_mock)
    janitor_mock.__aexit__ = AsyncMock(return_value=False)

    with (
        patch("pytest_postgresql.factories.client.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.client.AsyncDatabaseJanitor", return_value=janitor_mock),
        patch("pytest_postgresql.factories.client.AsyncConnection", fake_async_connection),
    ):
        get_config_mock.return_value = MagicMock(drop_test_database=False)
        generator = raw_func(request_mock)
        assert await generator.__anext__() is conn_mock
        with pytest.raises(StopAsyncIteration):
            await generator.__anext__()

    fake_async_connection.connect.assert_awaited_once()
    conn_mock.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_postgresql_async_client_uses_captured_noproc_hostaddr() -> None:
    """Async client connections keep the hostaddr captured by the noproc fixture."""
    fixture_func = postgresql_async("postgresql_noproc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    conn_mock = MagicMock()
    conn_mock.close = AsyncMock()
    proc_mock = MagicMock()
    proc_mock.host = "database.invalid"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.dbname = "tests"
    proc_mock.create_strategy = None
    proc_mock.template_dbname = "tests_tmpl"
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.hostaddr = "127.0.0.1"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock
    janitor_mock = MagicMock()
    janitor_mock.__aenter__ = AsyncMock(return_value=janitor_mock)
    janitor_mock.__aexit__ = AsyncMock(return_value=False)
    connect_mock = AsyncMock(return_value=conn_mock)

    with (
        patch("pytest_postgresql.factories.client.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.client.AsyncDatabaseJanitor", return_value=janitor_mock) as janitor_cls,
        patch("pytest_postgresql.factories.client.AsyncConnection.connect", new=connect_mock),
    ):
        get_config_mock.return_value = MagicMock(drop_test_database=False)
        generator = raw_func(request_mock)
        assert await generator.__anext__() is conn_mock
        with pytest.raises(StopAsyncIteration):
            await generator.__anext__()

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.1"
    assert connect_mock.await_args is not None
    assert connect_mock.await_args.kwargs["hostaddr"] == "127.0.0.1"


@pytest.mark.xdist_group(name="executor_no_xdist_guard")
@pytest.mark.parametrize("locale", ["en_US.UTF-8", "de_DE.UTF-8", "nl_NO.UTF-8"])
def test_executor_init_with_password(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path_factory: pytest.TempPathFactory,
    locale: str,
) -> None:
    """Test whether the executor initializes properly."""
    config = get_config(request)
    monkeypatch.setenv("LC_ALL", locale)
    pg_exe = _pg._pg_exe(None, config)
    port = process._pg_port(None, config, [])
    tmpdir = tmp_path_factory.mktemp(f"pytest-postgresql-{request.node.name}")
    datadir, logfile_path = process._prepare_dir(tmpdir, port, "test")
    executor = PostgreSQLExecutor(
        executable=pg_exe,
        host=config.host,
        port=port,
        datadir=str(datadir),
        unixsocketdir=config.unixsocketdir,
        logfile=str(logfile_path),
        startparams=config.startparams,
        password="somepassword",
        dbname="somedatabase",
    )
    assert_executor_start_stop(executor)


def test_executor_init_bad_tmp_path(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    r"""Test init with \ and space chars in the path."""
    config = get_config(request)
    pg_exe = _pg._pg_exe(None, config)
    port = process._pg_port(None, config, [])
    tmpdir = tmp_path_factory.mktemp(f"pytest-postgresql-{request.node.name}") / r"a bad\path/"
    tmpdir.mkdir(parents=True, exist_ok=True)
    datadir, logfile_path = process._prepare_dir(tmpdir, port, "test")
    executor = PostgreSQLExecutor(
        executable=pg_exe,
        host=config.host,
        port=port,
        datadir=str(datadir),
        unixsocketdir=config.unixsocketdir,
        logfile=str(logfile_path),
        startparams=config.startparams,
        password="some password",
        dbname="some database",
    )

    # Verify the correct template was selected based on platform
    current_platform = platform.system()
    if current_platform == "Windows":
        # Windows template should not have unix_socket_directories
        assert "unix_socket_directories" not in executor.command
        assert "log_destination=stderr" in executor.command
    else:
        # Unix/Darwin template should have unix_socket_directories with single quotes
        assert "unix_socket_directories='" in executor.command
        assert "log_destination='stderr'" in executor.command

    assert_executor_start_stop(executor)


@pytest.mark.parametrize(
    "platform_name",
    ["Windows", "Linux", "Darwin", "FreeBSD"],
)
def test_executor_platform_template_selection(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    platform_name: str,
) -> None:
    """Test that correct template is selected for each platform.

    This parametrized test verifies that the executor selects the appropriate
    command template based on the platform.
    """
    config = get_config(request)
    # The executor is never started here, only its command inspected, so an arbitrary
    # path will do - discovering a real pg_ctl would tie this to an installed server.
    pg_exe = "/usr/bin/pg_ctl"
    port = process._pg_port(-1, config, [])
    tmpdir = tmp_path_factory.mktemp(f"pytest-postgresql-{request.node.name}")
    datadir, logfile_path = process._prepare_dir(tmpdir, port, "test")

    with patch("pytest_postgresql.executors.proc.platform.system", return_value=platform_name):
        executor = PostgreSQLExecutor(
            executable=pg_exe,
            host=config.host,
            port=port,
            datadir=str(datadir),
            unixsocketdir=config.unixsocketdir,
            logfile=str(logfile_path),
            startparams=config.startparams,
            dbname="test",
        )

        # Verify correct template was selected
        if platform_name == "Windows":
            # Windows template
            assert "unix_socket_directories" not in executor.command
            assert "log_destination=stderr" in executor.command
        else:
            # Unix/Darwin template
            assert "unix_socket_directories='" in executor.command
            assert "log_destination='stderr'" in executor.command


def test_executor_with_special_chars_in_all_paths(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """Test executor with special characters in multiple paths simultaneously.

    This integration test verifies that the executor can handle special
    characters (spaces, Unicode) in datadir, logfile, unixsocketdir, and
    postgres_options all at the same time.
    """
    config = get_config(request)
    pg_exe = _pg._pg_exe(None, config)
    port = process._pg_port(None, config, [])
    # Create a tmpdir with spaces in the name
    tmpdir = tmp_path_factory.mktemp(f"pytest-postgresql-{request.node.name}") / "my test dir"
    tmpdir.mkdir(exist_ok=True)
    datadir, logfile_path = process._prepare_dir(tmpdir, port, "test")

    # Create the socket directory for Unix systems.
    # Use basetemp to keep the path short: Unix domain sockets have a 108-char
    # OS-level path limit, and the nested test temp path easily exceeds it.
    socket_dir = tmp_path_factory.getbasetemp() / "sock dir"
    socket_dir.mkdir(exist_ok=True)

    executor = PostgreSQLExecutor(
        executable=pg_exe,
        host=config.host,
        port=port,
        datadir=str(datadir),
        unixsocketdir=str(socket_dir),
        logfile=str(logfile_path),
        startparams=config.startparams,
        password="test pass",
        dbname="test db",
        postgres_options="-N 50",
    )

    # Verify the command contains properly quoted paths
    command = executor.command
    assert f'"{datadir}"' in command
    assert f'"{logfile_path}"' in command

    # Verify correct template was selected based on actual platform
    current_platform = platform.system()
    if current_platform == "Windows":
        assert "unix_socket_directories" not in executor.command
    else:
        assert f"unix_socket_directories='{socket_dir}'" in executor.command

    # Start and stop the executor to verify it works
    assert_executor_start_stop(executor)


postgres_with_password = postgresql_proc(password="hunter2")


def test_proc_with_password(
    postgres_with_password: PostgreSQLExecutor,
) -> None:
    """Check that password option to postgresql_proc factory is honored."""
    assert postgres_with_password.running() is True

    # no assertion necessary here; we just want to make sure it connects with
    # the password
    retry(
        lambda: psycopg.connect(
            dbname=postgres_with_password.user,
            user=postgres_with_password.user,
            password=postgres_with_password.password,
            host=postgres_with_password.host,
            port=postgres_with_password.port,
        ),
        possible_exception=psycopg.OperationalError,
    )

    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(
            dbname=postgres_with_password.user,
            user=postgres_with_password.user,
            password="bogus",
            host=postgres_with_password.host,
            port=postgres_with_password.port,
        )


postgresql_max_conns_proc = postgresql_proc(postgres_options="-N 42")
postgres_max_conns = postgresql("postgresql_max_conns_proc")


def test_postgres_options(postgres_max_conns: Connection) -> None:
    """Check that max connections (-N 42) is honored."""
    cur = postgres_max_conns.cursor()
    cur.execute("SHOW max_connections")
    assert cur.fetchone() == ("42",)


postgres_isolation_level = postgresql("postgresql_proc", isolation_level=psycopg.IsolationLevel.SERIALIZABLE)


def test_custom_isolation_level(postgres_isolation_level: Connection) -> None:
    """Check that a client fixture with a custom isolation level works."""
    cur = postgres_isolation_level.cursor()
    cur.execute("SHOW transaction_isolation")
    assert cur.fetchone() == ("serializable",)


postgres_async_isolation_level = postgresql_async(
    "postgresql_proc",
    isolation_level=psycopg.IsolationLevel.SERIALIZABLE,
)


@pytest.mark.asyncio
async def test_custom_async_isolation_level(postgres_async_isolation_level: psycopg.AsyncConnection) -> None:
    """Check that an async client fixture with a custom isolation level works."""
    async with postgres_async_isolation_level.cursor() as cur:
        await cur.execute("SHOW transaction_isolation")
        assert await cur.fetchone() == ("serializable",)


@contextmanager
def _isolated_port_basetemp(
    tmp_path_factory: pytest.TempPathFactory,
    request: pytest.FixtureRequest,
    tmp_path: Path,
) -> Generator[Path, None, None]:
    """Patch session basetemp to a per-test directory for port-lock sentinel files."""
    isolated = tmp_path / "basetemp"
    isolated.mkdir()
    with patch.object(tmp_path_factory, "getbasetemp", return_value=isolated):
        port_path = tmp_path_factory.getbasetemp()
        if hasattr(request.config, "workerinput"):
            port_path = tmp_path_factory.getbasetemp().parent
        yield port_path


def _running_until_stop(executor_mock: MagicMock) -> None:
    """Report the mocked postmaster as running until stop() is called."""
    executor_mock.running.side_effect = lambda: not executor_mock.stop.called


def test_postgresql_proc_removes_port_lock_on_teardown(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Port sentinel file is removed when the process fixture tears down."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        _running_until_stop(executor_mock)
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock()

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            port_file = port_path / f"postgresql-{pg_port}.port"
            assert port_file.exists()
            next(generator, None)

        assert not port_file.exists()


def test_postgresql_proc_removes_port_lock_on_setup_failure(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Port sentinel file is removed when fixture setup fails after claiming a port."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        pg_port = get_port(None)
        assert pg_port is not None

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
            patch.object(tmp_path_factory, "mktemp", side_effect=OSError("setup failed")),
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            with pytest.raises(OSError, match="setup failed"):
                next(raw_func(request, tmp_path_factory))

        port_file = port_path / f"postgresql-{pg_port}.port"
        assert not port_file.exists()


def test_postgresql_proc_preserves_setup_error_when_stop_also_fails(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """A seed or init failure remains the setup error when shutdown also fails."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path):
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(side_effect=RuntimeError("stop failed"))
        executor_mock.running.return_value = True
        executor_mock.clean_directory = MagicMock()
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock(side_effect=RuntimeError("init failed"))
        janitor_mock.drop = MagicMock()

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            with pytest.raises(RuntimeError, match="init failed"):
                next(raw_func(request, tmp_path_factory))

        executor_mock.stop.assert_called_once()


def test_postgresql_proc_reraises_stop_failure_after_successful_session(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """A failed shutdown still fails the fixture when no earlier error is propagating."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path):
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(side_effect=RuntimeError("stop failed"))
        executor_mock.running.return_value = True
        executor_mock.clean_directory = MagicMock()
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.maintenance_dbname = "postgres"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock()

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.load_autocommit = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            with pytest.raises(RuntimeError, match="stop failed"):
                next(generator, None)


def test_postgresql_proc_stops_executor_on_setup_failure_after_start(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Executor is stopped when fixture setup fails after the server starts."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        executor_mock.clean_directory = MagicMock()
        _running_until_stop(executor_mock)
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock(side_effect=RuntimeError("init failed"))
        janitor_mock.drop = MagicMock()

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            with pytest.raises(RuntimeError, match="init failed"):
                next(raw_func(request, tmp_path_factory))

        executor_mock.stop.assert_called_once()
        executor_mock.clean_directory.assert_called_once()
        port_file = port_path / f"postgresql-{pg_port}.port"
        assert not port_file.exists()


def test_postgresql_proc_cleanup_stops_executor_when_drop_fails(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Executor is stopped and port lock removed even when janitor.drop() fails."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        _running_until_stop(executor_mock)
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock(side_effect=RuntimeError("drop failed"))

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            port_file = port_path / f"postgresql-{pg_port}.port"
            assert port_file.exists()
            with pytest.raises(RuntimeError, match="drop failed"):
                next(generator, None)

        executor_mock.stop.assert_called_once()
        assert not port_file.exists()


def test_postgresql_proc_skips_drop_when_server_already_stopped(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Teardown does not call drop() or fail when the postmaster has already exited."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        executor_mock.clean_directory = MagicMock()
        executor_mock.running.return_value = False
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.datadir = str(tmp_path / "data")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.maintenance_dbname = "postgres"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock(side_effect=RuntimeError("drop should not run"))

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            next(generator, None)

        janitor_mock.drop.assert_not_called()
        executor_mock.stop.assert_called_once()
        port_file = port_path / f"postgresql-{pg_port}.port"
        assert not port_file.exists()


def test_postgresql_proc_drops_template_when_server_is_running(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Teardown still drops the template database while the postmaster is running."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path):
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        executor_mock.clean_directory = MagicMock()
        _running_until_stop(executor_mock)
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.datadir = str(tmp_path / "data")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.maintenance_dbname = "postgres"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock()
        events: list[str] = []

        def _record_drop() -> None:
            events.append("drop")

        def _record_stop() -> MagicMock:
            events.append("stop")
            return executor_mock

        janitor_mock.drop.side_effect = _record_drop
        executor_mock.stop.side_effect = _record_stop

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            next(generator, None)

        janitor_mock.drop.assert_called_once()
        executor_mock.stop.assert_called_once()
        assert events == ["drop", "stop"]


def test_postgresql_proc_drops_template_when_status_check_fails(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """A failed pg_ctl status check still lets the janitor drop the template."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path):
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        executor_mock.clean_directory = MagicMock()
        executor_mock.running.side_effect = FileNotFoundError("pg_ctl")
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.datadir = str(tmp_path / "data")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.maintenance_dbname = "postgres"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock()

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            next(generator, None)

        janitor_mock.drop.assert_called_once()
        executor_mock.stop.assert_called_once()
        executor_mock.clean_directory.assert_called_once()


def test_postgresql_proc_ignores_drop_timeout_when_server_exits(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """A drop timeout is ignored when the postmaster exits during teardown."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path):
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        executor_mock.clean_directory = MagicMock()
        running_checks = {"count": 0}

        def _running_until_drop_timeout() -> bool:
            running_checks["count"] += 1
            return running_checks["count"] == 1

        executor_mock.running.side_effect = _running_until_drop_timeout
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.datadir = str(tmp_path / "data")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.maintenance_dbname = "postgres"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock(side_effect=TimeoutError("Failed after 61 attempts"))

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            next(generator, None)

        janitor_mock.drop.assert_called_once()
        executor_mock.stop.assert_called_once()


def test_postgresql_proc_reraises_drop_timeout_when_server_is_running(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """A drop timeout still fails teardown while the postmaster remains running."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        executor_mock.clean_directory = MagicMock()
        _running_until_stop(executor_mock)
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.datadir = str(tmp_path / "data")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.maintenance_dbname = "postgres"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock(side_effect=TimeoutError("Failed after 61 attempts"))

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            with pytest.raises(TimeoutError, match="Failed after 61 attempts"):
                next(generator, None)

        executor_mock.stop.assert_called_once()
        port_file = port_path / f"postgresql-{pg_port}.port"
        assert not port_file.exists()


def test_postgresql_proc_reraises_drop_timeout_when_status_check_fails(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """A drop timeout still fails teardown when pg_ctl status cannot confirm shutdown."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        executor_mock.clean_directory = MagicMock()
        running_checks = {"count": 0}

        def _running_then_status_fails() -> bool:
            running_checks["count"] += 1
            if running_checks["count"] == 1:
                return True
            raise FileNotFoundError("pg_ctl")

        executor_mock.running.side_effect = _running_then_status_fails
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        Path(executor_mock.logfile).write_text("log", encoding="utf-8")
        executor_mock.datadir = str(tmp_path / "data")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.maintenance_dbname = "postgres"
        executor_mock.version = 14
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        janitor_mock.init = MagicMock()
        janitor_mock.drop = MagicMock(side_effect=TimeoutError("Failed after 61 attempts"))

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            with pytest.raises(TimeoutError, match="Failed after 61 attempts"):
                next(generator, None)

        executor_mock.stop.assert_called_once()
        executor_mock.clean_directory.assert_called_once()
        port_file = port_path / f"postgresql-{pg_port}.port"
        assert port_file.exists()
        assert Path(executor_mock.logfile).exists()


def test_postgresql_noproc_skips_drop_when_depended_server_already_stopped() -> None:
    """Noproc teardown skips drop() when the depended-on postmaster has already exited."""
    fixture_func = postgresql_noproc(depends_on="postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    proc_mock = MagicMock()
    proc_mock.running.return_value = False
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock(side_effect=RuntimeError("drop should not run"))

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        config_mock = MagicMock()
        config_mock.host = "127.0.0.1"
        config_mock.port = 5432
        config_mock.user = "postgres"
        config_mock.password = None
        config_mock.options = ""
        config_mock.maintenance_dbname = "postgres"
        config_mock.dbname = "tests"
        config_mock.load = []
        config_mock.drop_test_database = False
        config_mock.load_autocommit = False
        config_mock.create_strategy = None
        get_config_mock.return_value = config_mock

        generator = raw_func(request_mock)
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_not_called()


def test_postgresql_noproc_drops_template_when_depended_server_is_running() -> None:
    """Noproc teardown still drops the template when the depended-on server is running."""
    fixture_func = postgresql_noproc(depends_on="postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    proc_mock = MagicMock()
    proc_mock.running.return_value = True
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        config_mock = MagicMock()
        config_mock.host = "127.0.0.1"
        config_mock.port = 5432
        config_mock.user = "postgres"
        config_mock.password = None
        config_mock.options = ""
        config_mock.maintenance_dbname = "postgres"
        config_mock.dbname = "tests"
        config_mock.load = []
        config_mock.drop_test_database = False
        config_mock.load_autocommit = False
        config_mock.create_strategy = None
        get_config_mock.return_value = config_mock

        generator = raw_func(request_mock)
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_drops_template_on_overridden_server_when_base_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicit host override still drops the template when the depended-on server stops."""
    _patch_libpq_probe(monkeypatch, available=True)
    override_port = 55432
    fixture_func = postgresql_noproc(
        depends_on="postgresql_proc",
        host="127.0.0.1",
        port=override_port,
    )
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    proc_mock = MagicMock()
    proc_mock.running.return_value = False
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(request_mock)
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_probes_pghostaddr_when_depended_server_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PGHOSTADDR keeps teardown probing the janitor address after the base executor stops."""
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    fixture_func = postgresql_noproc(depends_on="postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    proc_mock = MagicMock()
    proc_mock.running.return_value = False
    proc_mock.host = "database.invalid"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(request_mock)
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"


def _noproc_config_mock(*, host: str, port: int) -> MagicMock:
    """Return a noproc configuration mock for teardown tests."""
    config_mock = MagicMock()
    config_mock.host = host
    config_mock.port = port
    config_mock.user = "postgres"
    config_mock.password = None
    config_mock.options = ""
    config_mock.maintenance_dbname = "postgres"
    config_mock.dbname = "tests"
    config_mock.load = []
    config_mock.drop_test_database = False
    config_mock.load_autocommit = False
    config_mock.create_strategy = None
    return config_mock


@contextmanager
def _bound_closed_port() -> Generator[int]:
    """Reserve a TCP port that refuses connections for the duration of a test."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as reserved:
        reserved.bind(("127.0.0.1", 0))
        yield int(reserved.getsockname()[1])


def test_postgresql_noproc_skips_drop_when_standalone_server_is_unreachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Standalone noproc teardown skips drop() when the TCP port is closed."""
    _patch_libpq_probe(monkeypatch, available=False)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess.time.sleep", lambda _seconds: None)
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock(side_effect=RuntimeError("drop should not run"))

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_not_called()


def test_postgresql_noproc_drops_template_when_probe_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A short probe timeout still lets janitor.drop() use its normal connection budget."""
    fake_psycopg = MagicMock()
    fake_psycopg.Error = psycopg.Error
    fake_psycopg.connect.side_effect = psycopg.OperationalError("connection timeout expired")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._psycopg", lambda: fake_psycopg)
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_uses_setup_pghostaddr_during_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Teardown drops the template with the PGHOSTADDR value captured at setup."""
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        monkeypatch.setenv("PGHOSTADDR", "203.0.113.1")
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.1"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"
    assert os.environ.get("PGHOSTADDR") == "203.0.113.1"
    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_captures_pghostaddr_after_depends_on_setup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A depends_on fixture can set PGHOSTADDR before noproc creates the template."""
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    fixture_func = postgresql_noproc(depends_on="postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    proc_mock = MagicMock()
    proc_mock.running.return_value = True
    proc_mock.host = "database.invalid"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"

    def _depends_on(_name: str) -> MagicMock:
        monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
        return proc_mock

    request_mock = MagicMock()
    request_mock.getfixturevalue.side_effect = _depends_on

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(request_mock)
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.1"
    janitor_mock.init.assert_called_once()
    janitor_mock.drop.assert_called_once()
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"


def test_postgresql_noproc_inherits_depends_on_hostaddr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A chained noproc fixture keeps the depended-on fixture's captured hostaddr."""
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    fixture_func = postgresql_noproc(depends_on="postgresql_noproc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    base_mock = MagicMock()
    base_mock.running.return_value = True
    base_mock.host = "database.invalid"
    base_mock.port = 5432
    base_mock.user = "postgres"
    base_mock.password = None
    base_mock.options = ""
    base_mock.maintenance_dbname = "postgres"
    base_mock.template_dbname = "tests_tmpl"
    base_mock.hostaddr = "127.0.0.1"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = base_mock
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    monkeypatch.setenv("PGHOSTADDR", "203.0.113.1")

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(request_mock)
        executor = next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.1"
    assert executor.hostaddr == "127.0.0.1"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"


def test_postgresql_noproc_freezes_empty_hostaddr_when_setup_had_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A later PGHOSTADDR value does not redirect teardown when setup had none."""
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        monkeypatch.setenv("PGHOSTADDR", "203.0.113.1")
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == ""
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == ""
    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_captures_pgservice_hostaddr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """PGSERVICE hostaddr is captured at setup and reused during teardown."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text("[pytestpostgresql]\nhostaddr=127.0.0.1\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        monkeypatch.setenv("PGHOSTADDR", "203.0.113.1")
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.1"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"


def test_postgresql_noproc_prefers_pgservice_hostaddr_over_pghostaddr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A PGSERVICE hostaddr overrides PGHOSTADDR, matching libpq precedence."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text("[pytestpostgresql]\nhostaddr=127.0.0.2\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        executor = next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.2"
    assert executor.hostaddr == "127.0.0.2"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.2"


def test_postgresql_noproc_stops_at_user_service_without_hostaddr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A user service section without hostaddr does not inherit the system file address."""
    user_file = tmp_path / "pg_service.conf"
    user_file.write_text("[pytestpostgresql]\nhost=127.0.0.1\n", encoding="utf-8")
    system_dir = tmp_path / "sysconf"
    system_dir.mkdir()
    (system_dir / "pg_service.conf").write_text("[pytestpostgresql]\nhostaddr=203.0.113.1\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(user_file))
    monkeypatch.setenv("PGSYSCONFDIR", str(system_dir))
    _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        monkeypatch.setenv("PGHOSTADDR", "203.0.113.1")
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == ""


def test_postgresql_noproc_uses_pghostaddr_when_service_has_no_hostaddr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """PGHOSTADDR still applies when the selected service does not define hostaddr."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text("[pytestpostgresql]\nhost=127.0.0.1\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.1"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"


def test_postgresql_noproc_preserves_empty_service_hostaddr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An explicit empty service hostaddr overrides PGHOSTADDR, matching libpq."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text("[pytestpostgresql]\nhost=127.0.0.1\nhostaddr=\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.2")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == ""
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == ""


def test_postgresql_noproc_reads_pgsysconfdir_service_hostaddr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """PGSYSCONFDIR still supplies the system service hostaddr."""
    system_dir = tmp_path / "sysconf"
    system_dir.mkdir()
    (system_dir / "pg_service.conf").write_text("[pytestpostgresql]\nhostaddr=127.0.0.2\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSYSCONFDIR", str(system_dir))
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._user_service_file", lambda: tmp_path / "missing.conf")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.2"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.2"


def test_postgresql_noproc_leaves_unresolved_pgservice_to_libpq(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An unresolved PGSERVICE is not replaced with a PATH pg_config address."""
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._user_service_file", lambda: tmp_path / "missing.conf")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] is None
    assert "hostaddr" not in fake_psycopg.connect.call_args.kwargs


def test_postgresql_noproc_freezes_hostaddr_from_unresolved_pgservice_connection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An unresolved PGSERVICE keeps the address libpq used during template setup."""
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._user_service_file", lambda: tmp_path / "missing.conf")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    janitor_mock.connected_hostaddr = "127.0.0.1"
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        noop_exec = next(generator)
        monkeypatch.setenv("PGHOSTADDR", "203.0.113.1")
        next(generator, None)

    assert noop_exec.hostaddr == "127.0.0.1"
    assert janitor_mock.hostaddr == "127.0.0.1"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"


def test_postgresql_noproc_adopts_selected_host_from_unresolved_pgservice_host_list(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An unresolved multi-host PGSERVICE freezes the host and address libpq selected."""
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._user_service_file", lambda: tmp_path / "missing.conf")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    janitor_mock.host = "127.0.0.1,127.0.0.2"
    janitor_mock.port = 5432
    janitor_mock.connected_host = "127.0.0.1"
    janitor_mock.connected_port = 5432
    janitor_mock.connected_hostaddr = "127.0.0.1"
    fixture_func = postgresql_noproc(host="127.0.0.1,127.0.0.2", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1,127.0.0.2", port=5432)
        generator = raw_func(MagicMock())
        noop_exec = next(generator)
        next(generator, None)

    assert noop_exec.host == "127.0.0.1"
    assert noop_exec.port == 5432
    assert noop_exec.hostaddr == "127.0.0.1"
    assert janitor_mock.host == "127.0.0.1"
    assert janitor_mock.hostaddr == "127.0.0.1"
    assert fake_psycopg.connect.call_args.kwargs["host"] == "127.0.0.1"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"


def test_postgresql_noproc_does_not_freeze_hostaddr_against_unresolved_host_list(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A captured address is not applied while the original host list is still in use."""
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._user_service_file", lambda: tmp_path / "missing.conf")
    _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    janitor_mock.host = "127.0.0.1,127.0.0.2"
    janitor_mock.hostaddr = None
    janitor_mock.connected_hostaddr = "127.0.0.1"
    fixture_func = postgresql_noproc(host="127.0.0.1,127.0.0.2", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1,127.0.0.2", port=5432)
        generator = raw_func(MagicMock())
        noop_exec = next(generator)
        next(generator, None)

    assert noop_exec.host == "127.0.0.1,127.0.0.2"
    assert noop_exec.hostaddr is None
    assert janitor_mock.hostaddr is None


def test_postgresql_noproc_keeps_host_list_when_connected_hostaddr_unavailable(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Keep the original host list when setup cannot inspect the selected address."""
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._user_service_file", lambda: tmp_path / "missing.conf")
    _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    janitor_mock.host = "127.0.0.1,127.0.0.2"
    janitor_mock.port = 5432
    janitor_mock.hostaddr = None
    janitor_mock.connected_host = "127.0.0.1"
    janitor_mock.connected_port = 5432
    janitor_mock.connected_hostaddr = None
    fixture_func = postgresql_noproc(host="127.0.0.1,127.0.0.2", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1,127.0.0.2", port=5432)
        generator = raw_func(MagicMock())
        noop_exec = next(generator)
        next(generator, None)

    assert noop_exec.host == "127.0.0.1,127.0.0.2"
    assert noop_exec.port == 5432
    assert noop_exec.hostaddr is None
    assert janitor_mock.host == "127.0.0.1,127.0.0.2"
    assert janitor_mock.port == 5432
    assert janitor_mock.hostaddr is None


def test_postgresql_noproc_leaves_ldap_service_unresolved(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An LDAP-backed PGSERVICE is not replaced with an empty hostaddr."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text(
        "[pytestpostgresql]\n"
        "dbname=customer\n"
        "ldap://ldap.example.invalid/cn=dbserver,cn=hosts?pgconnectinfo?base?(objectclass=*)\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] is None
    assert "hostaddr" not in fake_psycopg.connect.call_args.kwargs


def test_postgresql_noproc_freezes_hostaddr_from_ldap_service_connection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An LDAP-backed PGSERVICE keeps the address libpq used during template setup."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text(
        "[pytestpostgresql]\nldap://ldap.example.invalid/cn=dbserver,cn=hosts?pgconnectinfo?base?(objectclass=*)\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    janitor_mock.connected_host = "database.example"
    janitor_mock.connected_port = 5432
    janitor_mock.connected_hostaddr = "127.0.0.8"
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        noop_exec = next(generator)
        next(generator, None)

    assert noop_exec.host == "database.example"
    assert noop_exec.hostaddr == "127.0.0.8"
    assert janitor_mock.hostaddr == "127.0.0.8"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.8"


def test_postgresql_noproc_probes_unresolved_pgservice_when_depended_server_stops(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An unresolved PGSERVICE still drops the template after the depended-on server stops."""
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._user_service_file", lambda: tmp_path / "missing.conf")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    fixture_func = postgresql_noproc(depends_on="postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    proc_mock = MagicMock()
    proc_mock.running.return_value = False
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(request_mock)
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] is None
    janitor_mock.drop.assert_called_once()
    assert "hostaddr" not in fake_psycopg.connect.call_args.kwargs
    proc_mock.running.assert_not_called()


def test_user_service_file_lookup_matches_libpq(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Per-user service file lookup follows PGSERVICEFILE and the loaded libpq directory rules."""
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess.platform.system", lambda: "Linux")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._libpq_version", lambda: 180000)
    monkeypatch.setenv("HOME", str(tmp_path))
    assert _user_service_file() == tmp_path / ".pg_service.conf"

    monkeypatch.setattr("pytest_postgresql.factories.noprocess.platform.system", lambda: "Windows")
    monkeypatch.setattr(
        "pytest_postgresql.factories.noprocess._windows_appdata_dir",
        lambda: tmp_path,
    )
    assert _user_service_file() == tmp_path / "postgresql" / ".pg_service.conf"

    monkeypatch.setattr("pytest_postgresql.factories.noprocess._windows_appdata_dir", lambda: None)
    assert _user_service_file() is None

    configured = tmp_path / "custom.conf"
    monkeypatch.setenv("PGSERVICEFILE", str(configured))
    assert _user_service_file() == configured


def test_user_service_file_skips_missing_home_directory(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unix service lookup continues when HOME and the passwd home are unavailable."""
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.delenv("HOME", raising=False)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess.platform.system", lambda: "Linux")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._libpq_version", lambda: 180000)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._unix_passwd_home", lambda: None)
    assert _user_service_file() is None


def test_postgresql_noproc_reads_system_service_when_home_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """PGSYSCONFDIR still supplies the service hostaddr when HOME and passwd home are unavailable."""
    system_dir = tmp_path / "sysconf"
    system_dir.mkdir()
    (system_dir / "pg_service.conf").write_text("[pytestpostgresql]\nhostaddr=127.0.0.2\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSYSCONFDIR", str(system_dir))
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.delenv("HOME", raising=False)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess.platform.system", lambda: "Linux")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._libpq_version", lambda: 180000)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._unix_passwd_home", lambda: None)
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.2"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.2"


def test_postgresql_noproc_reads_system_service_when_user_file_cannot_be_inspected(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """PGSYSCONFDIR still supplies the service hostaddr when the user file cannot be inspected."""
    user_file = tmp_path / "home" / ".pg_service.conf"
    system_dir = tmp_path / "sysconf"
    system_dir.mkdir()
    (system_dir / "pg_service.conf").write_text("[pytestpostgresql]\nhostaddr=127.0.0.2\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSYSCONFDIR", str(system_dir))
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._user_service_file", lambda: user_file)
    original_is_file = Path.is_file

    def _is_file(self: Path) -> bool:
        if self == user_file:
            raise PermissionError("permission denied")
        return original_is_file(self)

    monkeypatch.setattr(Path, "is_file", _is_file)
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.2"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.2"


def test_postgresql_noproc_reraises_when_explicit_service_file_cannot_be_inspected(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An unreadable PGSERVICEFILE fails setup instead of using the system service file."""
    user_file = tmp_path / "custom.conf"
    system_dir = tmp_path / "sysconf"
    system_dir.mkdir()
    (system_dir / "pg_service.conf").write_text("[pytestpostgresql]\nhostaddr=127.0.0.2\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(user_file))
    monkeypatch.setenv("PGSYSCONFDIR", str(system_dir))
    original_is_file = Path.is_file

    def _is_file(self: Path) -> bool:
        if self == user_file:
            raise PermissionError("permission denied")
        return original_is_file(self)

    monkeypatch.setattr(Path, "is_file", _is_file)
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor") as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        with pytest.raises(PermissionError, match="permission denied"):
            next(generator)

    janitor_cls.assert_not_called()


def test_user_service_file_uses_passwd_home_for_libpq_14(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Libpq 14 ignores HOME and reads the per-user service file from the passwd home."""
    passwd_home = tmp_path / "passwd-home"
    env_home = tmp_path / "env-home"
    passwd_home.mkdir()
    env_home.mkdir()
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.setenv("HOME", str(env_home))
    monkeypatch.setattr("pytest_postgresql.factories.noprocess.platform.system", lambda: "Linux")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._libpq_version", lambda: 140000)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._unix_passwd_home", lambda: passwd_home)
    assert _user_service_file() == passwd_home / ".pg_service.conf"


def test_user_service_file_uses_passwd_home_when_home_is_empty(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Libpq 15+ treats an empty HOME as unset and uses the passwd home."""
    passwd_home = tmp_path / "passwd-home"
    passwd_home.mkdir()
    monkeypatch.delenv("PGSERVICEFILE", raising=False)
    monkeypatch.setenv("HOME", "")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess.platform.system", lambda: "Linux")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._libpq_version", lambda: 180000)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._unix_passwd_home", lambda: passwd_home)
    assert _user_service_file() == passwd_home / ".pg_service.conf"


def test_malformed_service_section_stops_hostaddr_scan(tmp_path: Path) -> None:
    """A later line that starts with '[' ends the selected service, matching libpq."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text(
        "[pytestpostgresql]\nhost=127.0.0.1\n[unused\nhostaddr=127.0.0.2\n",
        encoding="utf-8",
    )
    assert _hostaddr_from_service_file(service_file, "pytestpostgresql") == (True, None)


def test_unreadable_service_file_is_treated_as_missing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A service file that cannot be read does not supply a hostaddr."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text("[pytestpostgresql]\nhostaddr=127.0.0.1\n", encoding="utf-8")

    def _raise_oserror(self: Path) -> bytes:
        raise OSError("permission denied")

    monkeypatch.setattr(Path, "read_bytes", _raise_oserror)
    assert _hostaddr_from_service_file(service_file, "pytestpostgresql") == (False, None)


def test_postgresql_noproc_missing_pgservicefile_does_not_fall_back(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A missing PGSERVICEFILE does not inherit the system service hostaddr."""
    system_dir = tmp_path / "sysconf"
    system_dir.mkdir()
    (system_dir / "pg_service.conf").write_text("[pytestpostgresql]\nhostaddr=127.0.0.2\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(tmp_path / "missing.conf"))
    monkeypatch.setenv("PGSYSCONFDIR", str(system_dir))
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] is None
    assert "hostaddr" not in fake_psycopg.connect.call_args.kwargs


def test_postgresql_noproc_keeps_service_hostaddr_after_later_duplicate_sections(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Duplicate sections after the selected service do not discard its hostaddr."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text(
        "[pytestpostgresql]\nhostaddr=127.0.0.2\n[other]\nhost=localhost\n[other]\nhost=127.0.0.1\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    monkeypatch.setenv("PGHOSTADDR", "127.0.0.1")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.2"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.2"


def test_postgresql_noproc_keeps_first_service_hostaddr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """The first hostaddr in a service section wins, matching libpq."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_text("[pytestpostgresql]\nhostaddr=127.0.0.2\nhostaddr=127.0.0.1\n", encoding="utf-8")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.2"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.2"


def test_postgresql_noproc_reads_service_file_with_non_utf8_comment(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A Latin-1 comment does not prevent reading the selected service hostaddr."""
    service_file = tmp_path / "pg_service.conf"
    service_file.write_bytes(b"# caf\xe9\n[pytestpostgresql]\nhostaddr=127.0.0.2\n")
    monkeypatch.setenv("PGSERVICE", "pytestpostgresql")
    monkeypatch.setenv("PGSERVICEFILE", str(service_file))
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    fixture_func = postgresql_noproc(host="database.invalid", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        get_config_mock.return_value = _noproc_config_mock(host="database.invalid", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    assert janitor_cls.call_args.kwargs["hostaddr"] == "127.0.0.2"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.2"


def test_postgresql_noproc_skips_drop_when_init_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed template create does not drop a database this fixture never owned."""
    _patch_libpq_probe(monkeypatch, available=True)
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock(side_effect=RuntimeError("template exists"))
    janitor_mock.drop = MagicMock()
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        with pytest.raises(RuntimeError, match="template exists"):
            next(generator)

    janitor_mock.drop.assert_not_called()


def test_postgresql_noproc_preserves_load_error_when_drop_also_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A loader failure remains the setup error when template cleanup also fails."""
    _patch_libpq_probe(monkeypatch, available=True)
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432, load=["seed"])
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock(side_effect=RuntimeError("load failed"))
    janitor_mock.drop = MagicMock(side_effect=RuntimeError("drop failed"))
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        with pytest.raises(RuntimeError, match="load failed"):
            next(generator)


def test_postgresql_noproc_retries_standalone_probe_before_drop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Standalone teardown retries a failed availability probe before dropping the template."""
    probe_results = iter([False, True])
    probe_calls: list[bool] = []

    def _probe(host: str, port: str | int, executor: object | None = None, **_kwargs: object) -> bool:
        result = next(probe_results)
        probe_calls.append(result)
        return result

    monkeypatch.setattr("pytest_postgresql.factories.noprocess.time.sleep", lambda _seconds: None)

    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        monkeypatch.setattr("pytest_postgresql.factories.noprocess._postgres_available", _probe)
        next(generator, None)

    assert probe_calls == [False, True]
    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_drops_template_when_standalone_server_is_reachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Standalone noproc teardown drops the template while libpq can still connect."""
    _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_loads_template_and_honours_drop_and_autocommit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Noproc setup drops an old template, applies load_autocommit, and loads seed data."""
    _patch_libpq_probe(monkeypatch, available=True)

    def _load_marker() -> None:
        """Stand-in loader used to check fixture load ordering."""

    fixture_func = postgresql_noproc(
        host="127.0.0.1",
        port=5432,
        load=[_load_marker],
        load_autocommit=True,
    )
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()
    events: list[str] = []
    janitor_mock.drop.side_effect = lambda: events.append("drop")
    janitor_mock.init.side_effect = lambda: events.append("init")

    def _record_load(loader: object, **_kwargs: object) -> None:
        events.append("load")
        assert loader is _load_marker

    janitor_mock.load.side_effect = _record_load
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
    ):
        config_mock = _noproc_config_mock(host="127.0.0.1", port=5432)
        config_mock.drop_test_database = True
        get_config_mock.return_value = config_mock
        generator = raw_func(MagicMock())
        next(generator)
        assert events == ["drop", "init", "load"]
        next(generator, None)

    janitor_cls.assert_called_once()
    assert janitor_cls.call_args.kwargs["autocommit"] is True
    janitor_mock.load.assert_called_once_with(_load_marker)
    assert events == ["drop", "init", "load", "drop"]


def test_postgresql_noproc_drops_template_when_load_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """A loader failure after template creation still drops the template."""
    _patch_libpq_probe(monkeypatch, available=True)
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432, load=["seed"])
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock(side_effect=RuntimeError("load failed"))
    janitor_mock.drop = MagicMock()
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        with pytest.raises(RuntimeError, match="load failed"):
            next(generator)

    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_ignores_drop_timeout_when_server_exits() -> None:
    """A noproc drop timeout is ignored when the server exits during teardown."""
    fixture_func = postgresql_noproc(depends_on="postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    proc_mock = MagicMock()
    proc_mock.running.side_effect = [True, False]
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock(side_effect=TimeoutError("Failed after 61 attempts"))

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(request_mock)
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_reraises_drop_timeout_when_server_is_available() -> None:
    """A noproc drop timeout still fails teardown while the server remains reachable."""
    fixture_func = postgresql_noproc(depends_on="postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    proc_mock = MagicMock()
    proc_mock.running.return_value = True
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"

    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock

    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock(side_effect=TimeoutError("Failed after 61 attempts"))

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(request_mock)
        next(generator)
        with pytest.raises(TimeoutError, match="Failed after 61 attempts"):
            next(generator, None)


def test_postgres_available_uses_running_and_libpq_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Availability prefers executor.running() and otherwise asks libpq."""
    executor = MagicMock()
    executor.running.return_value = True
    assert _postgres_available("127.0.0.1", 1, executor) is True
    executor.running.return_value = False
    assert _postgres_available("127.0.0.1", 1, executor) is False

    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    assert _postgres_available("database.invalid", 5432, hostaddr="127.0.0.1") is True
    assert fake_psycopg.connect.call_args.kwargs["host"] == "database.invalid"
    assert fake_psycopg.connect.call_args.kwargs["hostaddr"] == "127.0.0.1"
    assert fake_psycopg.connect.call_args.kwargs["connect_timeout"] == 2

    omitted = _patch_libpq_probe(monkeypatch, available=True)
    assert _postgres_available("127.0.0.1", 5432) is True
    assert "hostaddr" not in omitted.connect.call_args.kwargs

    _patch_libpq_probe(monkeypatch, available=False)
    assert _postgres_available("127.0.0.1", 5432) is False

    failing = MagicMock()
    failing.running.side_effect = FileNotFoundError("pg_ctl")
    fallback = _patch_libpq_probe(monkeypatch, available=True)
    assert _postgres_available("127.0.0.1", 5432, failing) is True
    fallback.connect.assert_called_once()


def test_postgresql_noproc_retries_when_running_check_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed running() check retries the libpq probe instead of treating the server as stopped."""
    fake_psycopg = MagicMock()
    fake_psycopg.Error = psycopg.Error
    fake_psycopg.connect.side_effect = [
        psycopg.OperationalError("connection refused"),
        _ProbeConnection(),
    ]
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._psycopg", lambda: fake_psycopg)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess.time.sleep", lambda _seconds: None)

    fixture_func = postgresql_noproc(depends_on="postgresql_proc")
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    proc_mock = MagicMock()
    proc_mock.running.side_effect = FileNotFoundError("pg_ctl")
    proc_mock.host = "127.0.0.1"
    proc_mock.port = 5432
    proc_mock.user = "postgres"
    proc_mock.password = None
    proc_mock.options = ""
    proc_mock.maintenance_dbname = "postgres"
    proc_mock.template_dbname = "tests_tmpl"
    request_mock = MagicMock()
    request_mock.getfixturevalue.return_value = proc_mock
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(request_mock)
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()
    assert fake_psycopg.connect.call_count == 2


def test_postgres_available_for_a_closed_port() -> None:
    """A closed TCP port is unreachable when refused and unconfirmed when it times out."""
    with _bound_closed_port() as closed_port:
        with pytest.raises(psycopg.Error) as exc_info:
            psycopg.connect(
                host="127.0.0.1",
                port=closed_port,
                dbname="postgres",
                user="postgres",
                connect_timeout=2,
            )
        if _server_unreachable(exc_info.value):
            assert _postgres_available("127.0.0.1", closed_port) is False
            assert _postgres_confirmed_reachable("127.0.0.1", closed_port) is False
        else:
            assert _postgres_available("127.0.0.1", closed_port) is True
            assert _postgres_confirmed_reachable("127.0.0.1", closed_port) is False


def test_postgres_available_passes_host_lists_to_libpq(monkeypatch: pytest.MonkeyPatch) -> None:
    """Comma-separated hosts are left for libpq to try in order."""
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    assert _postgres_available("no-such-host.invalid,127.0.0.1", 5432) is True
    assert fake_psycopg.connect.call_args.kwargs["host"] == "no-such-host.invalid,127.0.0.1"


def test_postgres_available_treats_server_errors_as_reachable(monkeypatch: pytest.MonkeyPatch) -> None:
    """An authentication failure still means PostgreSQL answered the probe."""
    fake_psycopg = MagicMock()
    fake_psycopg.Error = psycopg.Error
    auth_error = psycopg.OperationalError('password authentication failed for user "postgres"')
    auth_error.sqlstate = "28P01"
    auth_error_without_sqlstate = psycopg.OperationalError('password authentication failed for user "postgres"')
    fake_psycopg.connect.side_effect = auth_error
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._psycopg", lambda: fake_psycopg)
    assert _postgres_available("127.0.0.1", 5432) is True
    assert _server_unreachable(auth_error) is False
    assert _server_unreachable(auth_error_without_sqlstate) is False
    assert _server_unreachable(psycopg.OperationalError("connection timeout expired")) is False
    assert _server_unreachable(psycopg.OperationalError("timeout expired")) is False
    assert _server_unreachable(psycopg.OperationalError("failed to resolve host 'missing.invalid'")) is True
    assert _server_unreachable(psycopg.OperationalError("No route to host")) is True
    assert _server_unreachable(psycopg.OperationalError("connection to server failed: No route to host")) is True
    mixed_error = psycopg.OperationalError(
        "connection refused\n"
        "Multiple connection attempts failed. All failures were:\n"
        "- host: '127.0.0.1', port: '5432', hostaddr: None: connection refused\n"
        "- host: '127.0.0.2', port: '5432', hostaddr: None: "
        'FATAL:  password authentication failed for user "postgres"'
    )
    assert _server_unreachable(mixed_error) is False
    mixed_timeout_error = psycopg.OperationalError(
        "connection timeout expired\n"
        "Multiple connection attempts failed. All failures were:\n"
        "- host: '127.0.0.1', port: '5432', hostaddr: '127.0.0.1': connection timeout expired\n"
        "- host: '127.0.0.2', port: '5432', hostaddr: '127.0.0.2': connection refused"
    )
    assert _server_unreachable(mixed_timeout_error) is False
    fake_psycopg.connect.side_effect = mixed_timeout_error
    assert _postgres_available("127.0.0.1,127.0.0.2", 5432) is True
    assert _postgres_confirmed_reachable("127.0.0.1,127.0.0.2", 5432) is False


def test_postgres_probe_classifies_transport_and_unknown_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Transport failures are unreachable or unconfirmed; only server answers confirm reachability."""
    fake_psycopg = MagicMock()
    fake_psycopg.Error = psycopg.Error
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._psycopg", lambda: fake_psycopg)

    fake_psycopg.connect.side_effect = psycopg.OperationalError("No route to host")
    assert _postgres_available("127.0.0.1", 5432) is False
    assert _postgres_confirmed_reachable("127.0.0.1", 5432) is False

    fake_psycopg.connect.side_effect = psycopg.OperationalError("Connection timed out")
    assert _postgres_available("127.0.0.1", 5432) is True
    assert _postgres_confirmed_reachable("127.0.0.1", 5432) is False

    fake_psycopg.connect.side_effect = psycopg.OperationalError("something unexpected happened")
    assert _postgres_available("127.0.0.1", 5432) is True
    assert _postgres_confirmed_reachable("127.0.0.1", 5432) is False

    fake_psycopg.connect.side_effect = psycopg.OperationalError('password authentication failed for user "postgres"')
    assert _postgres_available("127.0.0.1", 5432) is True
    assert _postgres_confirmed_reachable("127.0.0.1", 5432) is True


def test_postgres_available_honours_pgservice(monkeypatch: pytest.MonkeyPatch) -> None:
    """The probe leaves host selection to libpq so PGSERVICE can supply the address."""
    monkeypatch.setenv("PGSERVICE", "pytest-postgresql")
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    assert _postgres_available("no-such-host.invalid", 5432) is True
    connect_kwargs = fake_psycopg.connect.call_args.kwargs
    assert connect_kwargs["host"] == "no-such-host.invalid"
    assert "hostaddr" not in connect_kwargs
    fake_psycopg.connect.assert_called_once()


def test_postgresql_noproc_ignores_timeout_when_libpq_probe_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drop timeout is ignored when libpq can no longer reach the server."""
    monkeypatch.setattr(
        "pytest_postgresql.factories.noprocess._postgres_available",
        lambda host, port, executor=None, **_kwargs: True,
    )
    monkeypatch.setattr(
        "pytest_postgresql.factories.noprocess._postgres_confirmed_reachable",
        lambda host, port, executor=None, **_kwargs: False,
    )
    fixture_func = postgresql_noproc(host="", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock(side_effect=TimeoutError("Failed after 61 attempts"))
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()


def test_postgresql_noproc_ignores_timeout_when_follow_up_probe_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A drop timeout is ignored when the follow-up probe still cannot confirm the server."""
    fake_psycopg = MagicMock()
    fake_psycopg.Error = psycopg.Error
    fake_psycopg.connect.side_effect = psycopg.OperationalError("connection timeout expired")
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._psycopg", lambda: fake_psycopg)
    fixture_func = postgresql_noproc(host="127.0.0.1", port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock(side_effect=TimeoutError("Failed after 61 attempts"))
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host="127.0.0.1", port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()


@pytest.mark.parametrize("message", ["connection timeout expired", "timeout expired"])
def test_postgres_available_treats_timeout_as_unconfirmed(
    monkeypatch: pytest.MonkeyPatch,
    message: str,
) -> None:
    """A short probe timeout still allows cleanup, but does not confirm the server answered."""
    fake_psycopg = MagicMock()
    fake_psycopg.Error = psycopg.Error
    fake_psycopg.connect.side_effect = psycopg.OperationalError(message)
    monkeypatch.setattr("pytest_postgresql.factories.noprocess._psycopg", lambda: fake_psycopg)
    assert _postgres_available("127.0.0.1", 5432) is True
    assert _postgres_confirmed_reachable("127.0.0.1", 5432) is False


def test_same_endpoint_requires_host_and_port() -> None:
    """Endpoint matching fails when the executor does not expose host or port."""
    executor = MagicMock()
    executor.host = "127.0.0.1"
    executor.port = 5432
    assert _same_endpoint(executor, "127.0.0.1", 5432) is True
    executor.host = None
    assert _same_endpoint(executor, "127.0.0.1", 5432) is False


def test_postgresql_noproc_drops_template_when_host_list_is_reachable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Standalone noproc teardown still drops the template when libpq can connect."""
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    janitor_mock = MagicMock()
    janitor_mock.init = MagicMock()
    janitor_mock.load = MagicMock()
    janitor_mock.drop = MagicMock()

    host_list = "no-such-host.invalid,127.0.0.1"
    fixture_func = postgresql_noproc(host=host_list, port=5432)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    with (
        patch("pytest_postgresql.factories.noprocess.get_config") as get_config_mock,
        patch("pytest_postgresql.factories.noprocess.DatabaseJanitor", return_value=janitor_mock),
    ):
        get_config_mock.return_value = _noproc_config_mock(host=host_list, port=5432)
        generator = raw_func(MagicMock())
        next(generator)
        next(generator, None)

    janitor_mock.drop.assert_called_once()
    assert fake_psycopg.connect.call_args.kwargs["host"] == host_list


def test_pg_port_falls_back_to_config_port() -> None:
    """An unset factory port uses the configured port when one is available."""
    config = MagicMock()
    config.port = "5433"
    with patch("pytest_postgresql.factories.process.get_port", side_effect=[None, 5433]) as get_port_mock:
        assert _pg_port(None, config, set()) == 5433
    assert get_port_mock.call_args_list[0].args == (None, set())
    assert get_port_mock.call_args_list[1].args == ("5433", set())

    with (
        patch("pytest_postgresql.factories.process.get_port", return_value=None),
        pytest.raises(PortForException, match="Unable to find a free TCP port"),
    ):
        _pg_port(None, config, set())


def test_port_directory_uses_parent_basetemp_for_xdist_workers(
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Workers under xdist share the parent basetemp for port lock files."""
    worker_temp = tmp_path / "worker"
    worker_temp.mkdir()
    request = MagicMock()
    request.config.workerinput = {"workerid": "gw0"}
    with patch.object(tmp_path_factory, "getbasetemp", return_value=worker_temp):
        assert _port_directory(request, tmp_path_factory) == worker_temp.parent


def test_acquire_port_lock_rejects_a_repeated_port(tmp_path: Path) -> None:
    """A port already reserved in this search is rejected before the lock file is reused."""
    config = MagicMock()
    config.port_search_count = 1
    (tmp_path / "postgresql-2345.port").write_text("pg_port 2345\n", encoding="utf-8")
    with (
        patch("pytest_postgresql.factories.process._pg_port", side_effect=[2345, 2345]),
        pytest.raises(PortForException, match="Port 2345 already in use"),
    ):
        _acquire_port_lock(None, config, tmp_path)


def test_acquire_port_lock_removes_owned_sentinel_when_write_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed lock-file write removes the sentinel created by this attempt."""
    config = MagicMock()
    config.port_search_count = 1
    original_open = Path.open

    def _failing_open(self: Path, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        handle = original_open(self, mode, *args, **kwargs)
        if mode == "x" and self.name.endswith(".port"):
            return _FailingPortLock(handle)
        return handle

    monkeypatch.setattr(Path, "open", _failing_open)
    with (
        patch("pytest_postgresql.factories.process._pg_port", return_value=2345),
        pytest.raises(OSError, match="disk full"),
    ):
        _acquire_port_lock(None, config, tmp_path)

    assert not (tmp_path / "postgresql-2345.port").exists()


def test_acquire_port_lock_keeps_foreign_sentinel_when_create_fails(tmp_path: Path) -> None:
    """Exclusive creation must not delete a lock file owned by another process."""
    config = MagicMock()
    config.port_search_count = 0
    foreign_lock = tmp_path / "postgresql-2345.port"
    foreign_lock.write_text("pg_port 2345\n", encoding="utf-8")
    with (
        patch("pytest_postgresql.factories.process._pg_port", return_value=2345),
        pytest.raises(PortForException, match="already"),
    ):
        _acquire_port_lock(None, config, tmp_path)

    assert foreign_lock.read_text(encoding="utf-8") == "pg_port 2345\n"


def test_cleanup_helpers_log_and_continue_after_failures(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """Cleanup keeps going when stop, directory removal, or log deletion fails."""
    executor = MagicMock()
    executor.stop.side_effect = RuntimeError("stop failed")
    executor.running.return_value = False
    executor.clean_directory.side_effect = RuntimeError("clean failed")
    executor.logfile = str(tmp_path / "postgresql.log")
    Path(executor.logfile).write_text("log", encoding="utf-8")

    with (
        patch.object(Path, "unlink", side_effect=OSError("unlink failed")),
        caplog.at_level(logging.ERROR),
    ):
        _cleanup_executor_resources(executor, None)

    assert "Failed to stop PostgreSQL executor during cleanup" in caplog.text
    assert "Failed to clean PostgreSQL data directory during cleanup" in caplog.text
    assert "Failed to remove PostgreSQL log file during cleanup" in caplog.text


def test_cleanup_reraises_stop_failure_when_server_is_still_running(tmp_path: Path) -> None:
    """A failed stop still fails teardown when PostgreSQL remains running."""
    executor = MagicMock()
    executor.stop.side_effect = RuntimeError("stop failed")
    executor.running.return_value = True
    executor.clean_directory = MagicMock()
    executor.logfile = str(tmp_path / "postgresql.log")
    Path(executor.logfile).write_text("log", encoding="utf-8")

    port_file = tmp_path / "postgresql-5432.port"
    port_file.write_text("pg_port 5432\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="stop failed"):
        _cleanup_executor_resources(executor, port_file)

    executor.clean_directory.assert_called_once()
    assert Path(executor.logfile).exists()
    assert port_file.exists()


def test_cleanup_releases_resources_when_server_exits_during_directory_cleanup(tmp_path: Path) -> None:
    """Log and port reservation are released if PostgreSQL exits after the first running check."""
    executor = MagicMock()
    executor.stop.side_effect = RuntimeError("stop failed")
    executor.running.side_effect = [True, False, False]
    executor.clean_directory = MagicMock()
    executor.logfile = str(tmp_path / "postgresql.log")
    Path(executor.logfile).write_text("log", encoding="utf-8")

    port_file = tmp_path / "postgresql-5432.port"
    port_file.write_text("pg_port 5432\n", encoding="utf-8")
    _cleanup_executor_resources(executor, port_file)

    executor.clean_directory.assert_called_once()
    assert not Path(executor.logfile).exists()
    assert not port_file.exists()


def test_cleanup_keeps_resources_when_status_check_fails(tmp_path: Path) -> None:
    """Directory cleanup still runs when pg_ctl status cannot be queried."""
    executor = MagicMock()
    executor.stop.return_value = executor
    executor.running.side_effect = FileNotFoundError("pg_ctl")
    executor.clean_directory = MagicMock()
    executor.logfile = str(tmp_path / "postgresql.log")
    Path(executor.logfile).write_text("log", encoding="utf-8")
    executor.datadir = str(tmp_path / "data")

    port_file = tmp_path / "postgresql-5432.port"
    port_file.write_text("pg_port 5432\n", encoding="utf-8")
    _cleanup_executor_resources(executor, port_file)

    executor.clean_directory.assert_called_once()
    assert Path(executor.logfile).exists()
    assert port_file.exists()


class _UnknownStatusExecutor:
    """Executor stub whose pg_ctl status cannot confirm a stop."""

    def __init__(self, tmp_path: Path) -> None:
        """Store cleanup paths used by the process fixture helpers."""
        self.datadir = str(tmp_path / "data")
        self.logfile = str(tmp_path / "postgresql.log")
        Path(self.logfile).write_text("log", encoding="utf-8")
        self.cleaned = False

    def stop(self) -> None:
        """Simulate a shutdown failure while status is unknown."""
        raise RuntimeError("stop failed")

    def running_state(self) -> bool | None:
        """Report an unknown postmaster status."""
        return None

    def running(self) -> bool:
        """Return False because unknown status is not a confirmed running server."""
        return False

    def clean_directory(self) -> None:
        """Record that directory cleanup still ran."""
        self.cleaned = True


def test_cleanup_keeps_resources_when_status_is_unknown(tmp_path: Path) -> None:
    """Unknown pg_ctl status is not treated as a confirmed shutdown."""
    executor = _UnknownStatusExecutor(tmp_path)
    port_file = tmp_path / "postgresql-5432.port"
    port_file.write_text("pg_port 5432\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="stop failed"):
        _cleanup_executor_resources(cast(PostgreSQLExecutor, executor), port_file)

    assert executor.cleaned is True
    assert Path(executor.logfile).exists()
    assert port_file.exists()


def test_postgres_available_falls_back_to_libpq_when_status_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """An unknown executor status still lets the libpq probe decide availability."""
    executor = _UnknownStatusExecutor(tmp_path)
    fake_psycopg = _patch_libpq_probe(monkeypatch, available=True)
    assert _postgres_available("127.0.0.1", 5432, executor) is True
    fake_psycopg.connect.assert_called_once()


def test_postgresql_proc_loads_template_and_honours_drop_and_autocommit(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Proc setup drops an old template, applies load_autocommit, and loads seed data."""
    fixture_func = postgresql_proc(port=None, load=[Path("seed.sql")], load_autocommit=True)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path):
        pg_port = get_port(None)
        assert pg_port is not None

        executor_mock = MagicMock()
        executor_mock.start = MagicMock(return_value=executor_mock)
        executor_mock.stop = MagicMock(return_value=executor_mock)
        executor_mock.clean_directory = MagicMock()
        _running_until_stop(executor_mock)
        executor_mock.logfile = str(tmp_path / "postgresql.log")
        executor_mock.datadir = str(tmp_path / "data")
        executor_mock.user = "postgres"
        executor_mock.host = "127.0.0.1"
        executor_mock.port = pg_port
        executor_mock.template_dbname = "template_tests"
        executor_mock.maintenance_dbname = "postgres"
        executor_mock.password = None
        executor_mock.wait_for_postgres = MagicMock()

        janitor_mock = MagicMock()
        events: list[str] = []
        janitor_mock.drop.side_effect = lambda: events.append("drop")
        janitor_mock.init.side_effect = lambda: events.append("init")
        janitor_mock.load.side_effect = lambda *_args, **_kwargs: events.append("load")
        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.PostgreSQLExecutor", return_value=executor_mock),
            patch("pytest_postgresql.factories.process.DatabaseJanitor", return_value=janitor_mock) as janitor_cls,
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = True
            config_mock.port_search_count = 5
            config_mock.load_autocommit = False
            get_config_mock.return_value = config_mock

            generator = raw_func(request, tmp_path_factory)
            next(generator)
            assert events == ["drop", "init", "load"]
            next(generator, None)

    assert janitor_cls.call_args.kwargs["autocommit"] is True
    janitor_mock.load.assert_called_once_with(Path("seed.sql"))
    assert events == ["drop", "init", "load", "drop"]


def test_xdistify_dbname_appends_worker_id(monkeypatch: pytest.MonkeyPatch) -> None:
    """Workers under xdist get a database name suffix so templates do not collide."""
    monkeypatch.setenv("PYTEST_XDIST_WORKER", "gw3")
    assert xdistify_dbname("tests") == "testsgw3"


def test_postgresql_proc_fails_when_temporary_directory_is_missing(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Fixture setup fails loudly when pytest does not create the temporary directory."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)
    missing_dir = tmp_path / "missing-tmpdir"

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path):
        pg_port = get_port(None)
        assert pg_port is not None
        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch("pytest_postgresql.factories.process._pg_port", return_value=pg_port),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
            patch.object(tmp_path_factory, "mktemp", return_value=missing_dir),
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            with pytest.raises(RuntimeError, match="temporary directory was not created"):
                next(raw_func(request, tmp_path_factory))


def test_postgresql_proc_port_lock_safe_on_pg_port_failure(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Port lock cleanup must not raise UnboundLocalError when _pg_port fails early."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        existing_ports = set(port_path.glob("postgresql-*.port"))

        with (
            patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
            patch(
                "pytest_postgresql.factories.process._pg_port",
                side_effect=PortForException("no free ports"),
            ),
            patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
        ):
            config_mock = MagicMock()
            config_mock.dbname = "tests"
            config_mock.load = []
            config_mock.drop_test_database = False
            config_mock.port_search_count = 5
            get_config_mock.return_value = config_mock

            with pytest.raises(PortForException, match="no free ports"):
                next(raw_func(request, tmp_path_factory))

        assert set(port_path.glob("postgresql-*.port")) == existing_ports


def test_postgresql_proc_preserves_foreign_port_lock_on_exhausted_retries(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    tmp_path: Path,
) -> None:
    """Exhausted port retries must not delete another worker's port lock file."""
    fixture_func = postgresql_proc(port=None)
    raw_func = getattr(fixture_func, "__wrapped__", fixture_func)

    with _isolated_port_basetemp(tmp_path_factory, request, tmp_path) as port_path:
        excluded_ports: set[int] = set()
        pg_ports: list[int] = []
        for _ in range(3):
            pg_port = get_port(None, excluded_ports)
            assert pg_port is not None
            excluded_ports.add(pg_port)
            pg_ports.append(pg_port)

        foreign_locks = []
        for pg_port in pg_ports:
            foreign_lock = port_path / f"postgresql-{pg_port}.port"
            foreign_lock.write_text(f"pg_port {pg_port}\n", encoding="utf-8")
            foreign_locks.append(foreign_lock)

        try:
            with (
                patch("pytest_postgresql.factories.process._pg_exe", return_value="/usr/bin/pg_ctl"),
                patch("pytest_postgresql.factories.process._pg_port", side_effect=pg_ports),
                patch("pytest_postgresql.factories.process.get_config") as get_config_mock,
            ):
                config_mock = MagicMock()
                config_mock.dbname = "tests"
                config_mock.load = []
                config_mock.drop_test_database = False
                config_mock.port_search_count = 2
                get_config_mock.return_value = config_mock

                with pytest.raises(PortForException, match="Attempted"):
                    next(raw_func(request, tmp_path_factory))

            for pg_port, foreign_lock in zip(pg_ports, foreign_locks, strict=True):
                assert foreign_lock.exists()
                assert foreign_lock.read_text(encoding="utf-8") == f"pg_port {pg_port}\n"
        finally:
            for foreign_lock in foreign_locks:
                foreign_lock.unlink(missing_ok=True)


@pytest.mark.skipif(platform.system() != "Windows", reason="Windows-specific test")
def test_actual_postgresql_start_windows(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """Test that PostgreSQL actually starts on Windows with the new template.

    This integration test verifies that the Windows-specific command template
    correctly starts PostgreSQL on actual Windows systems.
    """
    config = get_config(request)
    pg_exe = _pg._pg_exe(None, config)
    port = process._pg_port(None, config, [])
    tmpdir = tmp_path_factory.mktemp(f"pytest-postgresql-{request.node.name}")
    datadir, logfile_path = process._prepare_dir(tmpdir, port, "test")

    executor = PostgreSQLExecutor(
        executable=pg_exe,
        host=config.host,
        port=port,
        datadir=str(datadir),
        unixsocketdir=config.unixsocketdir,
        logfile=str(logfile_path),
        startparams=config.startparams,
        password="testpass",
        dbname="test",
    )

    # Verify Windows template is used
    assert "unix_socket_directories" not in executor.command
    assert "log_destination=stderr" in executor.command

    # Start and stop PostgreSQL to verify it works
    assert_executor_start_stop(executor)


@pytest.mark.skipif(
    platform.system() not in ("Linux", "FreeBSD"),
    reason="Unix/Linux-specific test",
)
def test_actual_postgresql_start_unix(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """Test that PostgreSQL actually starts on Unix/Linux with the new template.

    This integration test verifies that the Unix-specific command template
    correctly starts PostgreSQL on actual Unix/Linux systems.
    """
    config = get_config(request)
    pg_exe = _pg._pg_exe(None, config)
    port = process._pg_port(None, config, [])
    tmpdir = tmp_path_factory.mktemp(f"pytest-postgresql-{request.node.name}")
    datadir, logfile_path = process._prepare_dir(tmpdir, port, "test")

    executor = PostgreSQLExecutor(
        executable=pg_exe,
        host=config.host,
        port=port,
        datadir=str(datadir),
        unixsocketdir=config.unixsocketdir,
        logfile=str(logfile_path),
        startparams=config.startparams,
        password="testpass",
        dbname="test",
    )

    # Verify Unix template is used
    assert "unix_socket_directories='" in executor.command
    assert "log_destination='stderr'" in executor.command

    # Start and stop PostgreSQL to verify it works
    assert_executor_start_stop(executor)


@pytest.mark.skipif(platform.system() != "Darwin", reason="Darwin/macOS-specific test")
def test_actual_postgresql_start_darwin(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """Test that PostgreSQL actually starts on Darwin/macOS with the new template.

    This integration test verifies that the Unix template correctly starts
    PostgreSQL on actual Darwin/macOS systems and uses the correct locale.
    """
    config = get_config(request)
    pg_exe = _pg._pg_exe(None, config)
    port = process._pg_port(None, config, [])
    tmpdir = tmp_path_factory.mktemp(f"pytest-postgresql-{request.node.name}")
    datadir, logfile_path = process._prepare_dir(tmpdir, port, "test")

    executor = PostgreSQLExecutor(
        executable=pg_exe,
        host=config.host,
        port=port,
        datadir=str(datadir),
        unixsocketdir=config.unixsocketdir,
        logfile=str(logfile_path),
        startparams=config.startparams,
        password="testpass",
        dbname="test",
    )

    # Verify Unix template is used
    assert "unix_socket_directories='" in executor.command
    assert "log_destination='stderr'" in executor.command

    # Verify Darwin-specific locale is set
    assert executor.envvars["LC_ALL"] == "en_US.UTF-8"
    assert executor.envvars["LC_CTYPE"] == "en_US.UTF-8"
    assert executor.envvars["LANG"] == "en_US.UTF-8"

    # Start and stop PostgreSQL to verify it works
    assert_executor_start_stop(executor)


@pytest.mark.parametrize("platform_name", ["Linux", "Darwin", "FreeBSD"])
def test_prepare_dir_does_not_create_datadir_on_unix(tmp_path: Path, platform_name: str) -> None:
    """Unix platforms defer data directory creation to initdb."""
    with patch("pytest_postgresql.factories.process.platform.system", return_value=platform_name):
        datadir, logfile_path = process._prepare_dir(tmp_path, 5432, "test")

    assert datadir == tmp_path / "data-5432"
    assert logfile_path == tmp_path / "postgresql.5432.log"
    assert not datadir.exists()


def test_prepare_dir_uses_flat_temp_datadir_on_windows(tmp_path: Path) -> None:
    """Windows keeps pgdata outside pytest temp parents for initdb compatibility."""
    session_token = "12345"
    with patch("pytest_postgresql.factories.process.platform.system", return_value="Windows"):
        datadir, logfile_path = process._prepare_dir(tmp_path, 5432, session_token)

    assert datadir == Path(tempfile.gettempdir()) / f"pytest-postgresql-data-{session_token}-5432"
    assert logfile_path == Path(tempfile.gettempdir()) / f"pytest-postgresql-{session_token}-5432.log"
    assert not datadir.exists()


@pytest.mark.parametrize("platform_name", ["Linux", "FreeBSD"])
def test_init_directory_keeps_initdb_pg_hba(tmp_path: Path, platform_name: str) -> None:
    """Initialisation keeps the pg_hba.conf written by initdb, including on FreeBSD."""
    datadir = tmp_path / "data"
    executor = _minimal_executor(str(datadir))

    def _fake_initdb(*_args: object, **_kwargs: object) -> None:
        datadir.mkdir()
        (datadir / "pg_hba.conf").write_text("# default\n", encoding="utf-8")

    with (
        patch.object(executor, "clean_directory"),
        patch.object(executor, "_run_initdb", side_effect=_fake_initdb),
        patch("pytest_postgresql.executors.proc.platform.system", return_value=platform_name),
    ):
        executor.init_directory()

    assert (datadir / "pg_hba.conf").read_text(encoding="utf-8") == "# default\n"
    assert executor._directory_initialised is True
