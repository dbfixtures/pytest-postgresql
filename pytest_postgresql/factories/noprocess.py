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
"""Fixture factory for existing postgresql server."""

import logging
import os
import socket
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from pytest_postgresql._psycopg import require_psycopg
from pytest_postgresql.config import PostgreSQLConfig, get_config, validate_create_strategy
from pytest_postgresql.executors import NoopExecutor
from pytest_postgresql.janitor import DatabaseJanitor

logger = logging.getLogger(__name__)


def xdistify_dbname(dbname: str) -> str:
    """Modify the database name depending on the presence and usage of xdist."""
    xdist_worker = os.getenv("PYTEST_XDIST_WORKER")
    if xdist_worker:
        return f"{dbname}{xdist_worker}"
    return dbname


def _is_unix_socket_host(host: str) -> bool:
    """PostgreSQL treats absolute paths as unix-socket directories."""
    return host.startswith("/")


def _unix_socket_available(host: str, port: int) -> bool:
    """Return whether a PostgreSQL unix socket accepts connections."""
    unix_family = getattr(socket, "AF_UNIX", None)
    if unix_family is None:
        return False
    address = f"{host.rstrip('/')}/.s.PGSQL.{port}"
    try:
        with socket.socket(unix_family, socket.SOCK_STREAM) as unix_socket:
            unix_socket.settimeout(1)
            unix_socket.connect(address)
            return True
    except OSError:
        return False


def _tcp_available(host: str, port: int) -> bool:
    """Return whether a TCP listener accepts connections."""
    try:
        with socket.create_connection((host, port), timeout=1):
            return True
    except OSError:
        return False


def _libpq_hosts(host: str) -> list[str]:
    """Return individual hosts from a libpq comma-separated host list."""
    return [entry.strip() for entry in host.split(",") if entry.strip()]


def _host_entry_available(host: str, port: int) -> bool:
    """Probe one host entry as a unix-socket directory or TCP address."""
    if _is_unix_socket_host(host):
        logger.debug("Probing PostgreSQL unix-socket host %s on port %s", host, port)
        return _unix_socket_available(host, port)
    logger.debug("Probing PostgreSQL TCP host %s on port %s", host, port)
    return _tcp_available(host, port)


def _postgres_available(host: str, port: str | int, executor: object | None = None) -> bool:
    """Return whether the session server can still accept a janitor connection."""
    running = getattr(executor, "running", None)
    if callable(running):
        return bool(running())
    port_number = int(port)
    hosts = _libpq_hosts(host)
    logger.debug("Probing PostgreSQL availability for hosts %s on port %s", hosts, port_number)
    available = any(_host_entry_available(entry, port_number) for entry in hosts)
    logger.debug(
        "PostgreSQL availability probe result for %s:%s is %s",
        host,
        port_number,
        available,
    )
    return available


@dataclass(frozen=True)
class _NoprocConnection:
    """Resolved noproc connection settings for one fixture invocation."""

    host: str
    port: str | int
    user: str
    password: str | None
    options: str
    maintenance_dbname: str
    template_dbname: str | None
    base: Any


def _resolve_noproc_connection(
    request: pytest.FixtureRequest,
    config: PostgreSQLConfig,
    *,
    depends_on: str | None,
    host: str | None,
    port: str | int | None,
    user: str | None,
    password: str | None,
    options: str,
    maintenance_dbname: str | None,
) -> _NoprocConnection:
    """Resolve host, port, and credentials from depends_on or plugin config."""
    if depends_on:
        base = request.getfixturevalue(depends_on)
        return _NoprocConnection(
            host=host or base.host,
            port=port or base.port,
            user=user or base.user,
            password=password or base.password,
            options=options or base.options,
            maintenance_dbname=maintenance_dbname or base.maintenance_dbname,
            template_dbname=base.template_dbname,
            base=base,
        )
    return _NoprocConnection(
        host=host or config.host,
        port=port or config.port or 5432,
        user=user or config.user,
        password=password or config.password,
        options=options or config.options,
        maintenance_dbname=maintenance_dbname or config.maintenance_dbname,
        template_dbname=None,
        base=None,
    )


def _drop_template_if_available(
    janitor: DatabaseJanitor,
    noop_exec: NoopExecutor,
    executor: object | None,
) -> None:
    """Drop the template database when the session server is still reachable."""
    host = str(noop_exec.host)
    if not _postgres_available(host, noop_exec.port, executor):
        logger.warning(
            "Skipping template database drop because PostgreSQL is not available (%s:%s)",
            noop_exec.host,
            noop_exec.port,
        )
        return
    try:
        janitor.drop()
    except TimeoutError:
        if _postgres_available(host, noop_exec.port, executor):
            raise
        logger.warning(
            "Skipping template database drop because PostgreSQL exited during teardown (%s:%s)",
            noop_exec.host,
            noop_exec.port,
        )


def _noproc_dbname(dbname: str | None, config_dbname: str, depends_on: str | None) -> str:
    """Return the noproc database name, suffixing depended-on fixtures when needed."""
    pg_dbname = xdistify_dbname(dbname or config_dbname)
    if depends_on and not dbname:
        return f"{pg_dbname}_{depends_on}"
    return pg_dbname


def _postgresql_noproc_session(
    request: pytest.FixtureRequest,
    *,
    host: str | None,
    port: str | int | None,
    user: str | None,
    password: str | None,
    dbname: str | None,
    maintenance_dbname: str | None,
    options: str,
    load: list[Callable | str | Path] | None,
    load_autocommit: bool | None,
    depends_on: str | None,
    create_strategy: str | None,
) -> Iterator[NoopExecutor]:
    """Create the noproc template database and drop it during session teardown."""
    require_psycopg()
    config = get_config(request)
    connection = _resolve_noproc_connection(
        request,
        config,
        depends_on=depends_on,
        host=host,
        port=port,
        user=user,
        password=password,
        options=options,
        maintenance_dbname=maintenance_dbname,
    )
    pg_load = load or config.load
    janitor_load_autocommit = config.load_autocommit if load_autocommit is None else load_autocommit
    noop_exec = NoopExecutor(
        host=connection.host,
        port=connection.port,
        user=connection.user,
        password=connection.password,
        dbname=_noproc_dbname(dbname, config.dbname, depends_on),
        options=connection.options,
        maintenance_dbname=connection.maintenance_dbname,
        create_strategy=create_strategy if create_strategy is not None else config.create_strategy,
    )
    janitor = DatabaseJanitor(
        user=noop_exec.user,
        host=noop_exec.host,
        port=noop_exec.port,
        dbname=noop_exec.template_dbname,
        template_dbname=connection.template_dbname,
        maintenance_dbname=noop_exec.maintenance_dbname,
        as_template=True,
        password=noop_exec.password,
        autocommit=janitor_load_autocommit,
    )
    if config.drop_test_database:
        janitor.drop()
    janitor.init()
    try:
        for load_element in pg_load:
            janitor.load(load_element)
        yield noop_exec
    finally:
        # Session teardown can run after the depended-on postmaster has
        # already exited. drop() would then retry connection failures for
        # the full connection timeout and fail the last test.
        teardown_executor = connection.base if depends_on else noop_exec
        _drop_template_if_available(janitor, noop_exec, teardown_executor)


def postgresql_noproc(
    host: str | None = None,
    port: str | int | None = None,
    user: str | None = None,
    password: str | None = None,
    dbname: str | None = None,
    *,
    maintenance_dbname: str | None = None,
    options: str = "",
    load: list[Callable | str | Path] | None = None,
    load_autocommit: bool | None = None,
    depends_on: str | None = None,
    create_strategy: str | None = None,
) -> Callable[[pytest.FixtureRequest], Iterator[NoopExecutor]]:
    """Postgresql noprocess factory.

    :param host: hostname
    :param port: exact port (e.g. '8000', 8000)
    :param user: postgresql username
    :param password: postgresql password
    :param dbname: postgresql database name
    :param maintenance_dbname: database to connect to in order to read the server
        version and to create/drop the test databases. Defaults to the
        ``postgresql_maintenance_dbname`` setting, which itself defaults to
        ``postgres``. Set it when ``postgres`` is unreachable, e.g. behind a
        connection pooler with a fixed database list.
    :param options: Postgresql connection options
    :param load: List of functions used to initialize database's template.
    :param load_autocommit: run the SQL loader connection with autocommit on.
        Required for statements that cannot run inside a transaction block,
        e.g. ``CREATE DATABASE`` in a loaded ``.sql`` file.
    :param depends_on: Optional name of the fixture to depend on.
    :param create_strategy: strategy used by client fixtures to clone the template:
        ``wal_log``, ``file_copy``, or ``clone``. Defaults to configuration.
    :returns: function which makes a postgresql process
    """
    validate_create_strategy(create_strategy)

    @pytest.fixture(scope="session")
    def postgresql_noproc_fixture(request: pytest.FixtureRequest) -> Iterator[NoopExecutor]:
        """Noop Process fixture for PostgreSQL.

        :param request: fixture request object
        :returns: tcp executor-like object
        """
        yield from _postgresql_noproc_session(
            request,
            host=host,
            port=port,
            user=user,
            password=password,
            dbname=dbname,
            maintenance_dbname=maintenance_dbname,
            options=options,
            load=load,
            load_autocommit=load_autocommit,
            depends_on=depends_on,
            create_strategy=create_strategy,
        )

    return postgresql_noproc_fixture
