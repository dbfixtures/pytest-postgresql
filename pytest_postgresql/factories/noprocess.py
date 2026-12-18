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

import os
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from pytest_postgresql._psycopg import require_psycopg
from pytest_postgresql.config import get_config, validate_create_strategy
from pytest_postgresql.executors import NoopExecutor
from pytest_postgresql.janitor import DatabaseJanitor


def xdistify_dbname(dbname: str) -> str:
    """Modify the database name depending on the presence and usage of xdist."""
    xdist_worker = os.getenv("PYTEST_XDIST_WORKER")
    if xdist_worker:
        return f"{dbname}{xdist_worker}"
    return dbname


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
        require_psycopg()
        config = get_config(request)

        if depends_on:
            base = request.getfixturevalue(depends_on)
            pg_host = host or base.host
            pg_port = port or base.port
            pg_user = user or base.user
            pg_password = password or base.password
            pg_options = options or base.options
            pg_maintenance_dbname = maintenance_dbname or base.maintenance_dbname
            base_template_dbname = base.template_dbname
        else:
            pg_host = host or config.host
            pg_port = port or config.port or 5432
            pg_user = user or config.user
            pg_password = password or config.password
            pg_options = options or config.options
            pg_maintenance_dbname = maintenance_dbname or config.maintenance_dbname
            base_template_dbname = None

        pg_dbname = xdistify_dbname(dbname or config.dbname)
        pg_load = load or config.load
        drop_test_database = config.drop_test_database

        # In this case there's a risk that both seeded and depends_on fixture
        # might end up with the same configured dbname.
        if depends_on and not dbname:
            noop_exec_dbname = f"{pg_dbname}_{depends_on}"
        else:
            noop_exec_dbname = pg_dbname

        janitor_load_autocommit = config.load_autocommit
        if load_autocommit is not None:
            janitor_load_autocommit = load_autocommit

        noop_exec = NoopExecutor(
            host=pg_host,
            port=pg_port,
            user=pg_user,
            password=pg_password,
            dbname=noop_exec_dbname,
            options=pg_options,
            maintenance_dbname=pg_maintenance_dbname,
            create_strategy=create_strategy if create_strategy is not None else config.create_strategy,
        )
        janitor = DatabaseJanitor(
            user=noop_exec.user,
            host=noop_exec.host,
            port=noop_exec.port,
            dbname=noop_exec.template_dbname,
            template_dbname=base_template_dbname,
            maintenance_dbname=noop_exec.maintenance_dbname,
            as_template=True,
            password=noop_exec.password,
            autocommit=janitor_load_autocommit,
        )
        if drop_test_database:
            janitor.drop()
        with janitor:
            for load_element in pg_load:
                janitor.load(load_element)
            yield noop_exec

    return postgresql_noproc_fixture
