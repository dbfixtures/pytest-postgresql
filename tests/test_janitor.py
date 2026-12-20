"""Database Janitor tests."""

import logging
import sys
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

import psycopg
import pytest
from packaging.version import parse
from psycopg import AsyncCursor

from pytest_postgresql.executors import PostgreSQLExecutor
from pytest_postgresql.factories.noprocess import xdistify_dbname
from pytest_postgresql.janitor import AsyncDatabaseJanitor, DatabaseJanitor
from pytest_postgresql.loader import sql, sql_async

TEST_SQL_FILE = Path(__file__).resolve().parent / "test_sql" / "test.sql"

VERSION = parse("10")
TEST_PASSWORD = "some_password"  # noqa: S105


@pytest.mark.parametrize("version", [VERSION, 10, "10"])
def test_version_is_deprecated(version: Any) -> None:
    """Test that version is cast to Version object with a deprecation warning."""
    with pytest.warns(DeprecationWarning, match="version argument is deprecated"):
        janitor = DatabaseJanitor(user="user", host="host", port="1234", dbname="database_name", version=version)
    assert janitor.version == VERSION


def test_version_is_optional() -> None:
    """Test that janitors no longer require a PostgreSQL version."""
    janitor = DatabaseJanitor(user="user", host="host", port="1234", dbname="database_name")
    assert janitor.version is None


@pytest.mark.parametrize("version", [VERSION, 10, "10"])
@pytest.mark.asyncio
async def test_version_is_deprecated_async(version: Any) -> None:
    """Async test that version is cast to Version object with a deprecation warning."""
    with pytest.warns(DeprecationWarning, match="version argument is deprecated"):
        janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="database_name", version=version)
    assert janitor.version == VERSION


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_cursor_passes_hostaddr_when_configured(connect_mock: MagicMock) -> None:
    """A configured hostaddr is forwarded to the janitor connection."""
    janitor = DatabaseJanitor(
        user="user",
        host="database.invalid",
        port="1234",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    with janitor.cursor():
        connect_mock.assert_called_once_with(
            dbname="postgres",
            user="user",
            password=None,
            host="database.invalid",
            port="1234",
            hostaddr="127.0.0.1",
        )


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_cursor_records_connected_hostaddr_when_unset(connect_mock: MagicMock) -> None:
    """A janitor without hostaddr records the address libpq used."""
    conn_mock = MagicMock()
    conn_mock.info.get_parameters.return_value = {"hostaddr": "127.0.0.1"}
    connect_mock.return_value = conn_mock
    janitor = DatabaseJanitor(user="user", host="database.invalid", port="1234", dbname="database_name")
    with janitor.cursor():
        assert janitor.connected_hostaddr == "127.0.0.1"


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_cursor_records_connected_host_and_port(connect_mock: MagicMock) -> None:
    """A successful janitor connection records the host and port libpq selected."""
    conn_mock = MagicMock()
    conn_mock.info.host = "127.0.0.1"
    conn_mock.info.port = 5432
    conn_mock.info.hostaddr = "127.0.0.1"
    conn_mock.info.get_parameters.return_value = {"host": "127.0.0.1,127.0.0.2"}
    connect_mock.return_value = conn_mock
    janitor = DatabaseJanitor(user="user", host="127.0.0.1,127.0.0.2", port="5432", dbname="database_name")
    with janitor.cursor():
        assert janitor.connected_host == "127.0.0.1"
        assert janitor.connected_port == 5432
        assert janitor.connected_hostaddr == "127.0.0.1"


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_cursor_survives_unsupported_hostaddr_inspection(connect_mock: MagicMock) -> None:
    """Optional hostaddr inspection must not abort a working janitor connection."""
    conn_mock = MagicMock()
    conn_mock.info.get_parameters.return_value = {"host": "/tmp"}
    type(conn_mock.info).hostaddr = PropertyMock(side_effect=psycopg.NotSupportedError("PQhostaddr requires libpq 12"))
    connect_mock.return_value = conn_mock
    janitor = DatabaseJanitor(user="user", host="/tmp", port="5432", dbname="database_name")
    with janitor.cursor() as cur:
        assert cur is conn_mock.cursor.return_value
    conn_mock.close.assert_called_once()
    assert janitor.connected_hostaddr is None


@pytest.mark.asyncio
async def test_async_cursor_survives_unsupported_hostaddr_inspection() -> None:
    """Async janitor connections also ignore unsupported hostaddr inspection."""
    conn_mock = _make_async_conn_mock()
    conn_mock.info.get_parameters.return_value = {"host": "/tmp"}
    type(conn_mock.info).hostaddr = PropertyMock(side_effect=psycopg.NotSupportedError("PQhostaddr requires libpq 12"))
    connect_mock = AsyncMock(return_value=conn_mock)
    with patch("pytest_postgresql.janitor.psycopg.AsyncConnection.connect", connect_mock):
        janitor = AsyncDatabaseJanitor(user="user", host="/tmp", port="5432", dbname="database_name")
        async with janitor.cursor():
            assert janitor.connected_hostaddr is None
    conn_mock.close.assert_awaited_once()


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_cursor_selects_postgres_database(connect_mock: MagicMock) -> None:
    """Test that the cursor requests the postgres database."""
    janitor = DatabaseJanitor(user="user", host="host", port="1234", dbname="database_name")
    with janitor.cursor():
        connect_mock.assert_called_once_with(dbname="postgres", user="user", password=None, host="host", port="1234")


def test_cursor_uses_replaced_psycopg_module() -> None:
    """Replacing ``janitor.psycopg`` still reaches the cursor connection call."""
    janitor = DatabaseJanitor(user="user", host="host", port="1234", dbname="database_name")
    conn_mock = MagicMock()
    fake_psycopg = MagicMock()
    fake_psycopg.connect.return_value = conn_mock
    fake_psycopg.OperationalError = psycopg.OperationalError

    with patch("pytest_postgresql.janitor.psycopg", fake_psycopg):
        with janitor.cursor():
            fake_psycopg.connect.assert_called_once_with(
                dbname="postgres", user="user", password=None, host="host", port="1234"
            )

    conn_mock.close.assert_called_once()


@pytest.mark.asyncio
async def test_cursor_selects_postgres_database_async() -> None:
    """Async test that the cursor requests the postgres database."""
    conn_mock = _make_async_conn_mock()
    connect_mock = AsyncMock(return_value=conn_mock)
    with patch("pytest_postgresql.janitor.psycopg.AsyncConnection.connect", connect_mock):
        janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="database_name")
        async with janitor.cursor():
            connect_mock.assert_called_once_with(
                dbname="postgres", user="user", password=None, host="host", port="1234"
            )


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_cursor_connects_with_password(connect_mock: MagicMock) -> None:
    """Test that the cursor requests the postgres database."""
    janitor = DatabaseJanitor(
        user="user",
        host="host",
        port="1234",
        dbname="database_name",
        password=TEST_PASSWORD,
    )
    with janitor.cursor():
        connect_mock.assert_called_once_with(
            dbname="postgres", user="user", password=TEST_PASSWORD, host="host", port="1234"
        )


@pytest.mark.asyncio
async def test_cursor_connects_with_password_async() -> None:
    """Async test that the cursor requests the postgres database with password."""
    conn_mock = _make_async_conn_mock()
    connect_mock = AsyncMock(return_value=conn_mock)
    with patch("pytest_postgresql.janitor.psycopg.AsyncConnection.connect", connect_mock):
        janitor = AsyncDatabaseJanitor(
            user="user",
            host="host",
            port="1234",
            dbname="database_name",
            password=TEST_PASSWORD,
        )
        async with janitor.cursor():
            connect_mock.assert_called_once_with(
                dbname="postgres", user="user", password=TEST_PASSWORD, host="host", port="1234"
            )


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_cursor_selects_maintenance_database(connect_mock: MagicMock) -> None:
    """Test that the cursor connects to the configured maintenance database."""
    janitor = DatabaseJanitor(
        user="user",
        host="host",
        port="1234",
        dbname="database_name",
        maintenance_dbname="maintenance_db",
    )
    with janitor.cursor():
        connect_mock.assert_called_once_with(
            dbname="maintenance_db", user="user", password=None, host="host", port="1234"
        )


@pytest.mark.asyncio
async def test_cursor_selects_maintenance_database_async() -> None:
    """Async test that the cursor connects to the configured maintenance database."""
    conn_mock = _make_async_conn_mock()
    connect_mock = AsyncMock(return_value=conn_mock)
    with patch("pytest_postgresql.janitor.psycopg.AsyncConnection.connect", connect_mock):
        janitor = AsyncDatabaseJanitor(
            user="user",
            host="host",
            port="1234",
            dbname="database_name",
            maintenance_dbname="maintenance_db",
        )
        async with janitor.cursor():
            connect_mock.assert_called_once_with(
                dbname="maintenance_db", user="user", password=None, host="host", port="1234"
            )


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_cursor_dbname_overrides_maintenance_database(connect_mock: MagicMock) -> None:
    """An explicit cursor dbname still wins over the maintenance database."""
    janitor = DatabaseJanitor(
        user="user",
        host="host",
        port="1234",
        dbname="database_name",
        maintenance_dbname="maintenance_db",
    )
    with janitor.cursor(dbname="custom_db"):
        connect_mock.assert_called_once_with(dbname="custom_db", user="user", password=None, host="host", port="1234")


@pytest.mark.asyncio
async def test_cursor_custom_dbname_async() -> None:
    """Test that a custom dbname is forwarded to the connection in AsyncDatabaseJanitor.cursor."""
    conn_mock = _make_async_conn_mock()
    connect_mock = AsyncMock(return_value=conn_mock)
    with patch("pytest_postgresql.janitor.psycopg.AsyncConnection.connect", connect_mock):
        janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="database_name")
        async with janitor.cursor(dbname="custom_db"):
            connect_mock.assert_called_once_with(
                dbname="custom_db", user="user", password=None, host="host", port="1234"
            )


@pytest.mark.asyncio
async def test_cursor_skips_isolation_level_when_none_async() -> None:
    """Async cursor must not call set_isolation_level when isolation_level is None."""
    conn_mock = _make_async_conn_mock()
    connect_mock = AsyncMock(return_value=conn_mock)
    with patch("pytest_postgresql.janitor.psycopg.AsyncConnection.connect", connect_mock):
        janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="database_name")
        async with janitor.cursor():
            pass

    conn_mock.set_isolation_level.assert_not_called()
    conn_mock.set_autocommit.assert_called_once_with(value=True)


@pytest.mark.skipif(sys.version_info < (3, 8), reason="Unittest call_args.kwargs was introduced since python 3.8")
@pytest.mark.parametrize("load_database", ["tests.loader.load_database", "tests.loader:load_database"])
@patch("pytest_postgresql.janitor.psycopg.connect")
def test_janitor_populate(connect_mock: MagicMock, load_database: str) -> None:
    """Test that the cursor requests the postgres database.

    load_database tries to connect to database, which triggers mocks.
    """
    call_kwargs = {
        "host": "host",
        "port": "1234",
        "user": "user",
        "dbname": "database_name",
        "password": TEST_PASSWORD,
        "autocommit": False,
    }
    janitor = DatabaseJanitor(**call_kwargs)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    janitor.load(load_database)
    assert connect_mock.called
    assert connect_mock.call_args.kwargs == call_kwargs


@pytest.mark.skipif(sys.version_info < (3, 8), reason="Unittest call_args.kwargs was introduced since python 3.8")
@pytest.mark.parametrize("load_database", ["tests.loader.load_database", "tests.loader:load_database"])
@patch("tests.loader.psycopg.connect")
@pytest.mark.asyncio
async def test_janitor_populate_async(connect_mock: MagicMock, load_database: str) -> None:
    """Async test that the cursor requests the postgres database and populates.

    load_database (synchronous) uses psycopg.connect, so we mock that.
    """
    call_kwargs = {
        "host": "host",
        "port": "1234",
        "user": "user",
        "dbname": "database_name",
        "password": TEST_PASSWORD,
        "autocommit": False,
    }
    janitor = AsyncDatabaseJanitor(**call_kwargs)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    await janitor.load(load_database)
    assert connect_mock.called
    assert connect_mock.call_args.kwargs == call_kwargs


@patch("psycopg.connect")
def test_janitor_sql_load_passes_hostaddr(connect_mock: MagicMock, tmp_path: Path) -> None:
    """Built-in SQL loaders receive the janitor hostaddr."""
    sql_file = tmp_path / "seed.sql"
    sql_file.write_text("SELECT 1;", encoding="utf-8")
    conn_mock = MagicMock()
    connect_mock.return_value.__enter__.return_value = conn_mock
    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    janitor.load(sql_file)
    connect_mock.assert_called_once_with(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        password=None,
        autocommit=False,
        hostaddr="127.0.0.1",
    )


@patch("psycopg.connect")
def test_janitor_partial_sql_load_passes_hostaddr(connect_mock: MagicMock, tmp_path: Path) -> None:
    """A partial around the built-in SQL loader still receives the janitor hostaddr."""
    sql_file = tmp_path / "seed.sql"
    sql_file.write_text("SELECT 1;", encoding="utf-8")
    conn_mock = MagicMock()
    connect_mock.return_value.__enter__.return_value = conn_mock
    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    janitor.load(partial(sql, sql_file))
    connect_mock.assert_called_once_with(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        password=None,
        autocommit=False,
        hostaddr="127.0.0.1",
    )


@patch("psycopg.connect")
def test_janitor_partial_sql_load_keeps_bound_hostaddr(connect_mock: MagicMock, tmp_path: Path) -> None:
    """A partial that already binds hostaddr keeps that address during SQL load."""
    sql_file = tmp_path / "seed.sql"
    sql_file.write_text("SELECT 1;", encoding="utf-8")
    conn_mock = MagicMock()
    connect_mock.return_value.__enter__.return_value = conn_mock
    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    janitor.load(partial(sql, sql_file, hostaddr="10.0.0.9"))
    connect_mock.assert_called_once_with(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        password=None,
        autocommit=False,
        hostaddr="10.0.0.9",
    )


def test_janitor_load_accepts_unhashable_callable() -> None:
    """Custom callable loaders do not need to be hashable when hostaddr is set."""

    @dataclass
    class Loader:
        kwargs: dict[str, object] | None = None

        def __call__(self, **kwargs: object) -> None:
            self.kwargs = dict(kwargs)

    loader = Loader()
    janitor = DatabaseJanitor(
        host="host",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="",
    )
    janitor.load(loader)
    assert loader.kwargs == {
        "host": "host",
        "port": "1234",
        "user": "user",
        "dbname": "database_name",
        "password": None,
        "autocommit": False,
        "hostaddr": "",
    }


@pytest.mark.asyncio
async def test_async_janitor_load_accepts_unhashable_callable() -> None:
    """Async custom callable loaders do not need to be hashable when hostaddr is set."""

    @dataclass
    class Loader:
        kwargs: dict[str, object] | None = None

        def __call__(self, **kwargs: object) -> None:
            self.kwargs = dict(kwargs)

    loader = Loader()
    janitor = AsyncDatabaseJanitor(
        host="host",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="",
    )
    await janitor.load(loader)
    assert loader.kwargs == {
        "host": "host",
        "port": "1234",
        "user": "user",
        "dbname": "database_name",
        "password": None,
        "autocommit": False,
        "hostaddr": "",
    }


def test_janitor_kwargs_loader_receives_captured_hostaddr() -> None:
    """A custom loader that accepts **kwargs receives the janitor hostaddr."""
    received: dict[str, object] = {}

    def loader(**kwargs: object) -> None:
        received.update(kwargs)

    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    janitor.load(loader)
    assert received["hostaddr"] == "127.0.0.1"


def test_janitor_strict_loader_does_not_receive_hostaddr() -> None:
    """A custom loader with a fixed signature is not given an unexpected hostaddr keyword."""
    received: dict[str, object] = {}

    def loader(
        host: str,
        port: str,
        user: str,
        dbname: str,
        password: str | None,
        *,
        autocommit: bool,
    ) -> None:
        received.update(
            {
                "host": host,
                "port": port,
                "user": user,
                "dbname": dbname,
                "password": password,
                "autocommit": autocommit,
            }
        )

    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    janitor.load(loader)
    assert "hostaddr" not in received
    assert received["host"] == "database.invalid"


def test_janitor_callable_with_func_attribute_does_not_receive_hostaddr() -> None:
    """A custom callable that stores sql_loader on .func still uses its own signature."""
    received: dict[str, object] = {}

    class Loader:
        def __init__(self) -> None:
            self.func = sql

        def __call__(
            self,
            host: str,
            port: str,
            user: str,
            dbname: str,
            password: str | None,
            *,
            autocommit: bool,
        ) -> None:
            received.update(
                {
                    "host": host,
                    "port": port,
                    "user": user,
                    "dbname": dbname,
                    "password": password,
                    "autocommit": autocommit,
                }
            )

    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="",
    )
    janitor.load(Loader())
    assert "hostaddr" not in received
    assert received["host"] == "database.invalid"


def test_janitor_partial_custom_loader_keeps_bound_hostaddr() -> None:
    """A partial custom loader keeps an explicitly bound hostaddr."""
    received: dict[str, object] = {}

    def loader(**kwargs: object) -> None:
        received.update(kwargs)

    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    janitor.load(partial(loader, hostaddr="10.0.0.9"))
    assert received["hostaddr"] == "10.0.0.9"


def test_janitor_partial_custom_loader_keeps_positional_hostaddr() -> None:
    """A partial that binds hostaddr positionally is not given a second hostaddr."""
    received: dict[str, object] = {}
    nested_received: dict[str, object] = {}

    def loader(hostaddr: object, **kwargs: object) -> None:
        received["hostaddr"] = hostaddr
        received.update(kwargs)

    def nested_loader(hostaddr: object, **kwargs: object) -> None:
        nested_received["hostaddr"] = hostaddr
        nested_received.update(kwargs)

    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    janitor.load(partial(loader, "10.0.0.9"))
    assert received["hostaddr"] == "10.0.0.9"
    janitor.load(partial(partial(nested_loader, "10.0.0.8")))
    assert nested_received["hostaddr"] == "10.0.0.8"


@pytest.mark.asyncio
async def test_async_janitor_partial_custom_loader_keeps_positional_hostaddr() -> None:
    """An async partial that binds hostaddr positionally keeps that address."""
    received: dict[str, object] = {}

    def loader(hostaddr: object, **kwargs: object) -> None:
        received["hostaddr"] = hostaddr
        received.update(kwargs)

    janitor = AsyncDatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    await janitor.load(partial(loader, "10.0.0.9"))
    assert received["hostaddr"] == "10.0.0.9"


def test_janitor_partial_loader_still_receives_hostaddr_when_other_arg_bound() -> None:
    """A partial that binds a different first argument still receives the janitor hostaddr."""
    received: dict[str, object] = {}

    def loader(name: object, **kwargs: object) -> None:
        received["name"] = name
        received.update(kwargs)

    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    janitor.load(partial(loader, "seed"))
    assert received["name"] == "seed"
    assert received["hostaddr"] == "127.0.0.1"


def test_loader_debug_logs_omit_bound_partial_values(caplog: pytest.LogCaptureFixture) -> None:
    """Loader diagnostics name bound keywords without writing their values."""
    secret = "postgresql://user:s3cret@source/db"

    def loader(**kwargs: object) -> None:
        return None

    janitor = DatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    with caplog.at_level(logging.DEBUG, logger="pytest_postgresql.janitor"):
        janitor.load(partial(loader, source_dsn=secret))
    assert secret not in caplog.text
    assert "source_dsn" in caplog.text


@pytest.mark.asyncio
async def test_async_janitor_kwargs_loader_receives_captured_hostaddr() -> None:
    """An async custom loader that accepts **kwargs receives the janitor hostaddr."""
    received: dict[str, object] = {}

    def loader(**kwargs: object) -> None:
        received.update(kwargs)

    janitor = AsyncDatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="127.0.0.1",
    )
    await janitor.load(loader)
    assert received["hostaddr"] == "127.0.0.1"


@pytest.mark.asyncio
async def test_async_janitor_callable_with_func_attribute_does_not_receive_hostaddr() -> None:
    """An async custom callable that stores sql_async on .func still uses its own signature."""
    received: dict[str, object] = {}

    class Loader:
        def __init__(self) -> None:
            self.func = sql_async

        def __call__(
            self,
            host: str,
            port: str,
            user: str,
            dbname: str,
            password: str | None,
            *,
            autocommit: bool,
        ) -> None:
            received.update(
                {
                    "host": host,
                    "port": port,
                    "user": user,
                    "dbname": dbname,
                    "password": password,
                    "autocommit": autocommit,
                }
            )

    janitor = AsyncDatabaseJanitor(
        host="database.invalid",
        port="1234",
        user="user",
        dbname="database_name",
        hostaddr="",
    )
    await janitor.load(Loader())
    assert "hostaddr" not in received
    assert received["host"] == "database.invalid"


@patch("pytest_postgresql.janitor.psycopg.connect")
def test_janitor_load_forwards_autocommit(connect_mock: MagicMock) -> None:
    """DatabaseJanitor.load forwards the autocommit flag to the loader connection."""
    janitor = DatabaseJanitor(
        host="host",
        port="1234",
        user="user",
        dbname="database_name",
        password=TEST_PASSWORD,
        autocommit=True,
    )
    janitor.load("tests.loader.load_database")
    assert connect_mock.call_args.kwargs["autocommit"] is True


@pytest.mark.asyncio
@patch("tests.loader.psycopg.connect")
async def test_janitor_load_forwards_autocommit_async(connect_mock: MagicMock) -> None:
    """AsyncDatabaseJanitor.load forwards the autocommit flag to the loader connection."""
    janitor = AsyncDatabaseJanitor(
        host="host",
        port="1234",
        user="user",
        dbname="database_name",
        password=TEST_PASSWORD,
        autocommit=True,
    )
    await janitor.load("tests.loader.load_database")
    assert connect_mock.call_args.kwargs["autocommit"] is True


@pytest.mark.asyncio
async def test_janitor_populate_async_awaitable_loader() -> None:
    """AsyncDatabaseJanitor.load awaits async loader callables."""
    call_kwargs = {
        "host": "host",
        "port": "1234",
        "user": "user",
        "dbname": "database_name",
        "password": TEST_PASSWORD,
        "autocommit": False,
    }
    loader_mock = AsyncMock()

    async def async_loader(**kwargs: object) -> None:
        await loader_mock(**kwargs)

    janitor = AsyncDatabaseJanitor(**call_kwargs)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    await janitor.load(async_loader)
    loader_mock.assert_awaited_once_with(**call_kwargs)


@pytest.mark.asyncio
async def test_janitor_populate_async_sync_loader_returns_awaitable() -> None:
    """AsyncDatabaseJanitor.load awaits awaitables returned by sync loaders."""
    call_kwargs = {
        "host": "host",
        "port": "1234",
        "user": "user",
        "dbname": "database_name",
        "password": TEST_PASSWORD,
        "autocommit": False,
    }
    loader_mock = AsyncMock()

    def sync_loader(**kwargs: object) -> object:
        return loader_mock(**kwargs)

    janitor = AsyncDatabaseJanitor(**call_kwargs)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    await janitor.load(sync_loader)
    loader_mock.assert_awaited_once_with(**call_kwargs)


@pytest.mark.asyncio
async def test_janitor_populate_async_sql_path(postgresql_proc: PostgreSQLExecutor) -> None:
    """AsyncDatabaseJanitor.load executes SQL from a Path via sql_async against live PostgreSQL."""
    dbname = xdistify_dbname("sql_async_load")
    janitor = AsyncDatabaseJanitor(
        user=postgresql_proc.user,
        host=postgresql_proc.host,
        port=postgresql_proc.port,
        dbname=dbname,
        password=postgresql_proc.password,
        connection_timeout=5,
    )
    async with janitor:
        await janitor.load(TEST_SQL_FILE)
        async with await psycopg.AsyncConnection.connect(
            dbname=dbname,
            user=postgresql_proc.user,
            password=postgresql_proc.password,
            host=postgresql_proc.host,
            port=postgresql_proc.port,
        ) as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT * FROM test_load")
                rows = await cur.fetchall()
                assert len(rows) == 1


# ---------------------------------------------------------------------------
# AsyncDatabaseJanitor -- init() / drop() integration tests
# ---------------------------------------------------------------------------


async def _database_exists(proc: PostgreSQLExecutor, dbname: str) -> bool:
    async with await psycopg.AsyncConnection.connect(
        dbname="postgres",
        user=proc.user,
        password=proc.password,
        host=proc.host,
        port=proc.port,
    ) as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (dbname,))
            return await cur.fetchone() is not None


async def _database_is_template(proc: PostgreSQLExecutor, dbname: str) -> bool:
    async with await psycopg.AsyncConnection.connect(
        dbname="postgres",
        user=proc.user,
        password=proc.password,
        host=proc.host,
        port=proc.port,
    ) as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT datistemplate FROM pg_database WHERE datname = %s", (dbname,))
            row = await cur.fetchone()
            return bool(row and row[0])


@pytest.mark.asyncio
async def test_async_janitor_init_and_drop(postgresql_proc: PostgreSQLExecutor) -> None:
    """init() creates a database and drop() removes it against live PostgreSQL."""
    dbname = xdistify_dbname("async_janitor_lifecycle")
    janitor = AsyncDatabaseJanitor(
        user=postgresql_proc.user,
        host=postgresql_proc.host,
        port=postgresql_proc.port,
        dbname=dbname,
        password=postgresql_proc.password,
        connection_timeout=5,
    )
    try:
        await janitor.init()
        assert await _database_exists(postgresql_proc, dbname)
        await janitor.drop()
        assert not await _database_exists(postgresql_proc, dbname)
    finally:
        await janitor.drop()


@pytest.mark.asyncio
async def test_async_janitor_template_flag_and_context_manager(postgresql_proc: PostgreSQLExecutor) -> None:
    """as_template marks the database as a template and async with drops it cleanly."""
    dbname = xdistify_dbname("async_janitor_tmpl")
    janitor = AsyncDatabaseJanitor(
        user=postgresql_proc.user,
        host=postgresql_proc.host,
        port=postgresql_proc.port,
        dbname=dbname,
        password=postgresql_proc.password,
        as_template=True,
        connection_timeout=5,
    )
    async with janitor:
        assert await _database_is_template(postgresql_proc, dbname)
    assert not await _database_exists(postgresql_proc, dbname)


@pytest.mark.asyncio
async def test_async_janitor_creates_database_from_template(postgresql_proc: PostgreSQLExecutor) -> None:
    """init() clones schema and data from a template database."""
    base_dbname = xdistify_dbname("async_janitor_tmpl_base")
    clone_dbname = xdistify_dbname("async_janitor_tmpl_clone")
    base_janitor = AsyncDatabaseJanitor(
        user=postgresql_proc.user,
        host=postgresql_proc.host,
        port=postgresql_proc.port,
        dbname=base_dbname,
        password=postgresql_proc.password,
        as_template=True,
        connection_timeout=5,
    )
    clone_janitor = AsyncDatabaseJanitor(
        user=postgresql_proc.user,
        host=postgresql_proc.host,
        port=postgresql_proc.port,
        dbname=clone_dbname,
        template_dbname=base_dbname,
        password=postgresql_proc.password,
        connection_timeout=5,
    )
    try:
        await base_janitor.init()
        await base_janitor.load(TEST_SQL_FILE)
        await clone_janitor.init()
        async with await psycopg.AsyncConnection.connect(
            dbname=clone_dbname,
            user=postgresql_proc.user,
            password=postgresql_proc.password,
            host=postgresql_proc.host,
            port=postgresql_proc.port,
        ) as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT * FROM test_load")
                rows = await cur.fetchall()
                assert len(rows) == 1
    finally:
        try:
            await clone_janitor.drop()
        finally:
            await base_janitor.drop()

    assert not await _database_exists(postgresql_proc, clone_dbname)
    assert not await _database_exists(postgresql_proc, base_dbname)


# ---------------------------------------------------------------------------
# AsyncDatabaseJanitor -- lightweight unit tests
# ---------------------------------------------------------------------------


def test_async_janitor_is_template_false() -> None:
    """is_template() returns False when as_template is not set."""
    janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="mydb")
    assert janitor.is_template() is False


def test_async_janitor_is_template_true() -> None:
    """is_template() returns True when as_template=True."""
    janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="mydb", as_template=True)
    assert janitor.is_template() is True


@pytest.mark.asyncio
async def test_async_janitor_context_manager_calls_init_and_drop() -> None:
    """__aenter__ calls init() and __aexit__ calls drop()."""
    janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="mydb")
    init_mock = AsyncMock()
    drop_mock = AsyncMock()
    with patch.object(AsyncDatabaseJanitor, "init", init_mock), patch.object(AsyncDatabaseJanitor, "drop", drop_mock):
        async with janitor:
            init_mock.assert_called_once()
            drop_mock.assert_not_called()
        drop_mock.assert_called_once()


@pytest.mark.asyncio
async def test_async_janitor_terminate_connection_sql() -> None:
    """_terminate_connection() executes pg_terminate_backend query with correct dbname."""
    cur = AsyncMock(spec=AsyncCursor)
    await AsyncDatabaseJanitor._terminate_connection(cur, "target_db")

    cur.execute.assert_called_once()
    sql_str, params = cur.execute.call_args.args
    assert "pg_terminate_backend" in sql_str
    assert params == ("target_db",)


@pytest.mark.asyncio
async def test_async_janitor_drop_noop_when_database_missing() -> None:
    """drop() is a no-op when the target database does not exist."""
    janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="missing_db")
    cur = AsyncMock(spec=AsyncCursor)
    cur.fetchone.return_value = None
    with patch.object(janitor, "cursor") as cursor_ctx:
        cursor_ctx.return_value.__aenter__.return_value = cur
        await janitor.drop()
    cur.execute.assert_called_once()
    assert cur.execute.call_args.args[0] == "SELECT 1 FROM pg_database WHERE datname = %s"


def test_janitor_drop_noop_when_database_missing() -> None:
    """drop() is a no-op when the target database does not exist."""
    janitor = DatabaseJanitor(user="user", host="host", port="1234", dbname="missing_db")
    cur = MagicMock()
    cur.fetchone.return_value = None
    with patch.object(janitor, "cursor") as cursor_ctx:
        cursor_ctx.return_value.__enter__.return_value = cur
        janitor.drop()
    cur.execute.assert_called_once()
    assert cur.execute.call_args.args[0] == "SELECT 1 FROM pg_database WHERE datname = %s"


@pytest.mark.asyncio
async def test_async_janitor_load_sql_path_raises_without_aiofiles() -> None:
    """AsyncDatabaseJanitor.load() surfaces aiofiles ImportError for SQL file paths."""
    janitor = AsyncDatabaseJanitor(user="user", host="host", port="1234", dbname="mydb")
    with patch("pytest_postgresql.loader.aiofiles", None):
        with pytest.raises(ImportError, match="aiofiles"):
            await janitor.load(Path("dummy.sql"))


def _make_async_conn_mock() -> MagicMock:
    """Create a MagicMock that behaves like a psycopg3 AsyncConnection."""
    conn = MagicMock()
    conn.close = AsyncMock()
    conn.set_isolation_level = AsyncMock()
    conn.set_autocommit = AsyncMock()
    cursor_mock = MagicMock()
    cursor_mock.__aenter__ = AsyncMock(return_value=MagicMock())
    cursor_mock.__aexit__ = AsyncMock(return_value=False)
    conn.cursor = MagicMock(return_value=cursor_mock)
    return conn
