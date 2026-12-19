# Copyright (C) 2013-2021 by Clearcode <http://clearcode.cc>
# and associates (see AUTHORS).

# This file is part of pytest-postgresql.

# pytest-postgresql is free software: you can redistribute it and/or modify
# it under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.

# pytest-postgresql is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Lesser General Public License for more details.

# You should have received a copy of the GNU Lesser General Public License
# along with pytest-postgresql.  If not, see <http://www.gnu.org/licenses/>.
"""Fixture factory for postgresql client.

psycopg is imported when a client fixture runs. Importing it here would load
libpq while pytest loads the plugin and abort unrelated runs when libpq is missing.
"""

from __future__ import annotations

import importlib
import logging
import sys
from collections.abc import AsyncIterator, Callable, Iterator
from typing import TYPE_CHECKING, Any, cast

import pytest

from pytest_postgresql._asyncio_compat import mark_postgresql_async_fixture, supports_loop_factories
from pytest_postgresql._psycopg import bind_client_driver_attrs, require_psycopg
from pytest_postgresql.config import get_config
from pytest_postgresql.executors import NoopExecutor, PostgreSQLExecutor
from pytest_postgresql.janitor import AsyncDatabaseJanitor, DatabaseCreationStrategy, DatabaseJanitor, FileCopyMethod

if TYPE_CHECKING:
    import psycopg
    from psycopg import AsyncConnection, Connection
else:
    bind_client_driver_attrs(sys.modules[__name__])

_CREATE_STRATEGY_OPTIONS: dict[str | None, tuple[DatabaseCreationStrategy | None, FileCopyMethod | None]] = {
    None: (None, None),
    "wal_log": ("WAL_LOG", None),
    "file_copy": ("FILE_COPY", "copy"),
    "clone": ("FILE_COPY", "clone"),
}

try:
    import pytest_asyncio as _pytest_asyncio
except ImportError:
    _pytest_asyncio = None  # type: ignore[assignment]

pytest_asyncio = _pytest_asyncio
logger = logging.getLogger(__name__)


def _executor_hostaddr(proc_fixture: PostgreSQLExecutor | NoopExecutor) -> str | None:
    """Return a captured hostaddr when the process fixture recorded one."""
    hostaddr = getattr(proc_fixture, "hostaddr", None)
    if isinstance(hostaddr, str):
        logger.debug("Using captured hostaddr %r from process fixture", hostaddr)
        return hostaddr
    return None


def _client_connect_kwargs(
    *,
    dbname: str,
    user: str,
    password: str | None,
    host: str,
    port: str | int,
    options: str,
    hostaddr: str | None,
) -> dict[str, Any]:
    """Return libpq connection parameters for a client fixture."""
    connect_kwargs: dict[str, Any] = {
        "dbname": dbname,
        "user": user,
        "password": password,
        "host": host,
        "port": port,
        "options": options,
    }
    if hostaddr is not None:
        connect_kwargs["hostaddr"] = hostaddr
    return connect_kwargs


def _postgresql_async_unavailable_stub() -> Callable[[pytest.FixtureRequest], AsyncIterator[psycopg.AsyncConnection]]:
    """Return a sync fixture stub that raises when pytest-asyncio is missing or too old."""

    @pytest.fixture
    def postgresql_async_stub(request: pytest.FixtureRequest) -> AsyncIterator[psycopg.AsyncConnection]:
        """Sync stub that raises ImportError when pytest-asyncio is absent or too old."""
        raise ImportError(
            "pytest-asyncio >= 1.4 is required for async fixtures. "
            "Install it with: pip install pytest-postgresql[async]"
        )

    mark_postgresql_async_fixture(postgresql_async_stub)
    return cast(
        "Callable[[pytest.FixtureRequest], AsyncIterator[psycopg.AsyncConnection]]",
        postgresql_async_stub,
    )


def postgresql(
    process_fixture_name: str,
    dbname: str | None = None,
    isolation_level: psycopg.IsolationLevel | None = None,
) -> Callable[[pytest.FixtureRequest], Iterator[psycopg.Connection]]:
    """Return connection fixture factory for PostgreSQL.

    :param process_fixture_name: name of the process fixture
    :param dbname: database name
    :param isolation_level: optional postgresql isolation level
                            defaults to server's default
    :returns: function which makes a connection to postgresql
    """

    @pytest.fixture
    def postgresql_factory(request: pytest.FixtureRequest) -> Iterator[psycopg.Connection]:
        """Fixture connection factory for PostgreSQL.

        :param request: fixture request object
        :returns: postgresql client
        """
        require_psycopg()
        # Look up through the module so replacements of ``client.psycopg`` still apply.
        psycopg = importlib.import_module(__name__).psycopg

        proc_fixture: PostgreSQLExecutor | NoopExecutor = request.getfixturevalue(process_fixture_name)
        config = get_config(request)

        pg_host = proc_fixture.host
        pg_port = proc_fixture.port
        pg_user = proc_fixture.user
        pg_password = proc_fixture.password
        pg_options = proc_fixture.options
        pg_db = dbname or proc_fixture.dbname
        strategy, copy_method = _CREATE_STRATEGY_OPTIONS[proc_fixture.create_strategy]
        pg_hostaddr = _executor_hostaddr(proc_fixture)
        janitor = DatabaseJanitor(
            user=pg_user,
            host=pg_host,
            port=pg_port,
            dbname=pg_db,
            template_dbname=proc_fixture.template_dbname,
            maintenance_dbname=proc_fixture.maintenance_dbname,
            password=pg_password,
            isolation_level=isolation_level,
            strategy=strategy,
            copy_method=copy_method,
            hostaddr=pg_hostaddr,
        )
        if config.drop_test_database:
            janitor.drop()
        with janitor:
            db_connection: Connection = psycopg.connect(
                **_client_connect_kwargs(
                    dbname=pg_db,
                    user=pg_user,
                    password=pg_password,
                    host=pg_host,
                    port=pg_port,
                    options=pg_options,
                    hostaddr=pg_hostaddr,
                )
            )
            try:
                if isolation_level is not None:
                    db_connection.isolation_level = isolation_level
                yield db_connection
            finally:
                db_connection.close()

    return postgresql_factory


def postgresql_async(
    process_fixture_name: str,
    dbname: str | None = None,
    isolation_level: psycopg.IsolationLevel | None = None,
) -> Callable[[pytest.FixtureRequest], AsyncIterator[psycopg.AsyncConnection]]:
    """Return async connection fixture factory for PostgreSQL.

    Requires ``pytest-asyncio`` >= 1.4 (install via ``pip install pytest-postgresql[async]``).

    :param process_fixture_name: name of the process fixture
    :param dbname: database name
    :param isolation_level: optional postgresql isolation level
                            defaults to server's default
    :returns: function which makes an async connection to postgresql
    """
    if not supports_loop_factories(pytest_asyncio):
        return _postgresql_async_unavailable_stub()

    @pytest_asyncio.fixture
    async def postgresql_async_factory(request: pytest.FixtureRequest) -> AsyncIterator[psycopg.AsyncConnection]:
        """Async connection fixture factory for PostgreSQL.

        :param request: fixture request object
        :returns: postgresql async client
        """
        require_psycopg()
        # Look up through the module so replacements of ``client.AsyncConnection`` still apply.
        async_connection_cls = importlib.import_module(__name__).AsyncConnection

        proc_fixture: PostgreSQLExecutor | NoopExecutor = request.getfixturevalue(process_fixture_name)
        config = get_config(request)

        pg_host = proc_fixture.host
        pg_port = proc_fixture.port
        pg_user = proc_fixture.user
        pg_password = proc_fixture.password
        pg_options = proc_fixture.options
        pg_db = dbname or proc_fixture.dbname
        strategy, copy_method = _CREATE_STRATEGY_OPTIONS[proc_fixture.create_strategy]
        pg_hostaddr = _executor_hostaddr(proc_fixture)
        janitor = AsyncDatabaseJanitor(
            user=pg_user,
            host=pg_host,
            port=pg_port,
            dbname=pg_db,
            template_dbname=proc_fixture.template_dbname,
            maintenance_dbname=proc_fixture.maintenance_dbname,
            password=pg_password,
            isolation_level=isolation_level,
            strategy=strategy,
            copy_method=copy_method,
            hostaddr=pg_hostaddr,
        )
        if config.drop_test_database:
            await janitor.drop()
        async with janitor:
            db_connection: AsyncConnection = await async_connection_cls.connect(
                **_client_connect_kwargs(
                    dbname=pg_db,
                    user=pg_user,
                    password=pg_password,
                    host=pg_host,
                    port=pg_port,
                    options=pg_options,
                    hostaddr=pg_hostaddr,
                )
            )
            try:
                if isolation_level is not None:
                    await db_connection.set_isolation_level(isolation_level)
                yield db_connection
            finally:
                await db_connection.close()

    mark_postgresql_async_fixture(postgresql_async_factory)
    return cast(
        "Callable[[pytest.FixtureRequest], AsyncIterator[psycopg.AsyncConnection]]",
        postgresql_async_factory,
    )


def __getattr__(name: str) -> Any:
    """Resolve psycopg names on first access so existing patches keep working.

    The names are not bound at import time. Binding them then would load libpq
    while pytest loads the plugin.
    """
    if name == "psycopg":
        return importlib.import_module("psycopg")
    if name in {"AsyncConnection", "Connection"}:
        return getattr(importlib.import_module("psycopg"), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
