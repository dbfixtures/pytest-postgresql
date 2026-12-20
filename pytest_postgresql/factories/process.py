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
"""Fixture factory for postgresql process."""

import logging
import os
import os.path
import platform
import tempfile
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path

import port_for
import pytest
from port_for import PortForException, get_port

from pytest_postgresql._psycopg import require_psycopg
from pytest_postgresql.config import PostgreSQLConfig, get_config, validate_create_strategy
from pytest_postgresql.executors import PostgreSQLExecutor
from pytest_postgresql.factories._pg import _pg_exe
from pytest_postgresql.janitor import DatabaseJanitor

logger = logging.getLogger(__name__)

PortType = port_for.PortType  # mypy requires explicit export


def _executor_running_state(postgresql_executor: PostgreSQLExecutor) -> bool | None:
    """Return whether PostgreSQL is running, or None if the status check cannot run."""
    state_method = getattr(type(postgresql_executor), "running_state", None)
    try:
        if callable(state_method):
            state = state_method(postgresql_executor)
            logger.debug(
                "PostgreSQL running_state() for datadir %s is %s",
                postgresql_executor.datadir,
                state,
            )
            if state is True or state is False or state is None:
                return state
            logger.debug("Ignoring unexpected running_state() result %r", state)
            return None
        running = postgresql_executor.running()
    except OSError:
        logger.exception(
            "Could not determine whether PostgreSQL is still running (datadir %s)",
            postgresql_executor.datadir,
        )
        return None
    logger.debug("PostgreSQL running() for datadir %s is %s", postgresql_executor.datadir, running)
    return running


def _executor_stopped(postgresql_executor: PostgreSQLExecutor) -> bool:
    """Return True only when PostgreSQL is known to have stopped."""
    return _executor_running_state(postgresql_executor) is False


def _drop_template_if_running(postgresql_executor: PostgreSQLExecutor, janitor: DatabaseJanitor) -> None:
    """Drop the template database when the postmaster is still running."""
    if _executor_stopped(postgresql_executor):
        logger.warning(
            "Skipping template database drop because PostgreSQL is not running (datadir %s)",
            postgresql_executor.datadir,
        )
        return
    try:
        janitor.drop()
    except TimeoutError:
        if not _executor_stopped(postgresql_executor):
            raise
        logger.warning(
            "Skipping template database drop because PostgreSQL exited during teardown (datadir %s)",
            postgresql_executor.datadir,
        )


def _pg_port(port: PortType | None, config: PostgreSQLConfig, excluded_ports: Iterable[int]) -> int:
    """User specified port, otherwise find an unused port from config."""
    pg_port = get_port(port, excluded_ports) or get_port(config.port, excluded_ports)
    if pg_port is None:
        raise PortForException("Unable to find a free TCP port for PostgreSQL.")
    return pg_port


def _port_directory(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Return the directory that holds per-port lock files."""
    port_path = tmp_path_factory.getbasetemp()
    if hasattr(request.config, "workerinput"):
        return tmp_path_factory.getbasetemp().parent
    return port_path


def _remove_incomplete_port_sentinel(candidate_port_file: Path) -> None:
    """Delete a lock file created by this attempt after a later write failure."""
    try:
        candidate_port_file.unlink(missing_ok=True)
    except OSError:
        logger.exception("Failed to remove incomplete PostgreSQL port lock %s", candidate_port_file)


def _write_port_sentinel(candidate_port_file: Path, pg_port: int) -> None:
    """Create an exclusive port lock file and remove it if writing fails."""
    created_sentinel = False
    try:
        with candidate_port_file.open("x") as port_file:
            created_sentinel = True
            port_file.write(f"pg_port {pg_port}\n")
    except FileExistsError:
        raise
    except OSError:
        if created_sentinel:
            logger.exception("Failed to write PostgreSQL port lock %s", candidate_port_file)
            _remove_incomplete_port_sentinel(candidate_port_file)
        raise
    logger.debug("Created PostgreSQL port lock %s", candidate_port_file)


def _acquire_port_lock(
    port: PortType | None,
    config: PostgreSQLConfig,
    port_path: Path,
) -> tuple[int, Path]:
    """Reserve an unused PostgreSQL port and create its lock file."""
    used_ports: set[int] = set()
    attempts = 0
    while True:
        try:
            pg_port = _pg_port(port, config, used_ports)
            candidate_port_file = port_path / f"postgresql-{pg_port}.port"
            if pg_port in used_ports:
                raise PortForException(
                    f"Port {pg_port} already in use, probably by other instances of the test. "
                    f"{candidate_port_file} is already used."
                )
            used_ports.add(pg_port)
            _write_port_sentinel(candidate_port_file, pg_port)
            return pg_port, candidate_port_file
        except FileExistsError:
            if attempts >= config.port_search_count:
                raise PortForException(
                    f"Attempted {attempts} times to select ports. "
                    f"All attempted ports: {', '.join(map(str, used_ports))} are already "
                    f"in use, probably by other instances of the test."
                ) from None
            attempts += 1


def _unlink_port_sentinel(port_filename_path: Path | None) -> None:
    """Remove the port lock file if it was created."""
    if port_filename_path is not None:
        port_filename_path.unlink(missing_ok=True)


def _stop_executor_best_effort(postgresql_executor: PostgreSQLExecutor | None) -> Exception | None:
    """Stop the executor and return any shutdown error after logging it."""
    if postgresql_executor is None:
        return None
    try:
        postgresql_executor.stop()
    except Exception as exc:
        logger.exception("Failed to stop PostgreSQL executor during cleanup")
        return exc
    return None


def _remove_executor_logfile(postgresql_executor: PostgreSQLExecutor) -> None:
    """Delete the executor log file when it is still present."""
    try:
        logfile = Path(postgresql_executor.logfile)
        if logfile.is_file():
            logfile.unlink(missing_ok=True)
    except OSError:
        logger.exception("Failed to remove PostgreSQL log file during cleanup")


def _clean_executor_directory(postgresql_executor: PostgreSQLExecutor) -> None:
    """Remove the executor data directory without aborting the rest of cleanup."""
    try:
        postgresql_executor.clean_directory()
    except Exception:
        logger.exception("Failed to clean PostgreSQL data directory during cleanup")


def _cleanup_executor_resources(
    postgresql_executor: PostgreSQLExecutor | None,
    port_filename_path: Path | None,
) -> None:
    """Stop PostgreSQL and remove leftover files after fixture teardown."""
    stop_error: Exception | None = None
    try:
        stop_error = _stop_executor_best_effort(postgresql_executor)
    finally:
        still_running = postgresql_executor is not None and not _executor_stopped(postgresql_executor)
        if postgresql_executor is not None:
            _clean_executor_directory(postgresql_executor)
            still_running = not _executor_stopped(postgresql_executor)
            if still_running:
                logger.warning(
                    "Keeping PostgreSQL log and port reservation because the postmaster status is running or unknown"
                )
            else:
                _remove_executor_logfile(postgresql_executor)
        if not still_running:
            _unlink_port_sentinel(port_filename_path)
    if stop_error is not None and postgresql_executor is not None and not _executor_stopped(postgresql_executor):
        raise stop_error


def _prepare_dir(tmpdir: Path, pg_port: PortType, session_token: str) -> tuple[Path, Path]:
    """Prepare a directory for the executor."""
    if platform.system() == "Windows":
        # initdb on Windows cannot mkdir through existing pytest temp parents.
        temp_dir = Path(tempfile.gettempdir())
        datadir = temp_dir / f"pytest-postgresql-data-{session_token}-{pg_port}"
        # Keep the logfile on the same drive as pgdata; pytest basetemp can be
        # on a different volume and pg_ctl rejects the -l path with Access denied.
        logfile_path = temp_dir / f"pytest-postgresql-{session_token}-{pg_port}.log"
    else:
        datadir = tmpdir / f"data-{pg_port}"
        logfile_path = tmpdir / f"postgresql.{pg_port}.log"

    logger.debug("Prepared PostgreSQL datadir %s and logfile %s", datadir, logfile_path)
    return datadir, logfile_path


def _build_proc_executor(
    *,
    postgresql_ctl: str,
    host: str | None,
    user: str | None,
    password: str | None,
    dbname: str,
    options: str,
    unixsocketdir: str | None,
    startparams: str | None,
    postgres_options: str | None,
    create_strategy: str | None,
    config: PostgreSQLConfig,
    pg_port: int,
    datadir: Path,
    logfile_path: Path,
) -> PostgreSQLExecutor:
    """Create a PostgreSQL executor from factory arguments and plugin config."""
    return PostgreSQLExecutor(
        executable=postgresql_ctl,
        host=host or config.host,
        port=pg_port,
        user=user or config.user,
        password=password or config.password,
        dbname=dbname,
        options=options or config.options,
        datadir=str(datadir.resolve()),
        unixsocketdir=unixsocketdir or config.unixsocketdir,
        logfile=str(logfile_path.resolve()),
        startparams=startparams or config.startparams,
        postgres_options=postgres_options or config.postgres_options,
        create_strategy=create_strategy if create_strategy is not None else config.create_strategy,
    )


def _postgresql_proc_session(
    request: pytest.FixtureRequest,
    tmp_path_factory: pytest.TempPathFactory,
    *,
    executable: str | None,
    host: str | None,
    port: PortType | None,
    user: str | None,
    password: str | None,
    dbname: str | None,
    options: str,
    startparams: str | None,
    unixsocketdir: str | None,
    postgres_options: str | None,
    load: list[Callable | str | Path] | None,
    load_autocommit: bool | None,
    create_strategy: str | None,
) -> Iterator[PostgreSQLExecutor]:
    """Start PostgreSQL for a session fixture and tear it down afterwards."""
    require_psycopg()
    config = get_config(request)
    pg_dbname = dbname or config.dbname
    pg_load = load or config.load
    postgresql_ctl = _pg_exe(executable, config)
    port_path = _port_directory(request, tmp_path_factory)

    port_filename_path: Path | None = None
    postgresql_executor: PostgreSQLExecutor | None = None
    session_token = str(os.getpid())
    session_failed = False

    try:
        pg_port, port_filename_path = _acquire_port_lock(port, config, port_path)

        tmpdir = tmp_path_factory.mktemp(f"pytest-postgresql-{request.fixturename}")
        if not tmpdir.is_dir():
            raise RuntimeError(f"pytest temporary directory was not created: {tmpdir}")
        datadir, logfile_path = _prepare_dir(tmpdir, str(pg_port), session_token)

        postgresql_executor = _build_proc_executor(
            postgresql_ctl=postgresql_ctl,
            host=host,
            user=user,
            password=password,
            dbname=pg_dbname,
            options=options,
            unixsocketdir=unixsocketdir,
            startparams=startparams,
            postgres_options=postgres_options,
            create_strategy=create_strategy,
            config=config,
            pg_port=pg_port,
            datadir=datadir,
            logfile_path=logfile_path,
        )
        postgresql_executor.start()
        postgresql_executor.wait_for_postgres()
        janitor_load_autocommit = config.load_autocommit if load_autocommit is None else load_autocommit
        janitor = DatabaseJanitor(
            user=postgresql_executor.user,
            host=postgresql_executor.host,
            port=postgresql_executor.port,
            dbname=postgresql_executor.template_dbname,
            maintenance_dbname=postgresql_executor.maintenance_dbname,
            as_template=True,
            password=postgresql_executor.password,
            autocommit=janitor_load_autocommit,
        )
        if config.drop_test_database:
            janitor.drop()
        janitor.init()
        for load_element in pg_load:
            janitor.load(load_element)

        yield postgresql_executor
        # The postmaster can already be gone by session teardown (it exited
        # or was killed). drop() retries connection failures for the full
        # connection timeout, which fails the last test in the session.
        _drop_template_if_running(postgresql_executor, janitor)
    except BaseException:
        session_failed = True
        raise
    finally:
        try:
            _cleanup_executor_resources(postgresql_executor, port_filename_path)
        except Exception:
            if not session_failed:
                raise
            logger.exception("PostgreSQL shutdown failed while another error was already propagating")


def postgresql_proc(
    executable: str | None = None,
    host: str | None = None,
    port: PortType | None = -1,
    user: str | None = None,
    password: str | None = None,
    dbname: str | None = None,
    *,
    options: str = "",
    startparams: str | None = None,
    unixsocketdir: str | None = None,
    postgres_options: str | None = None,
    load: list[Callable | str | Path] | None = None,
    load_autocommit: bool | None = None,
    create_strategy: str | None = None,
) -> Callable[[pytest.FixtureRequest, pytest.TempPathFactory], Iterator[PostgreSQLExecutor]]:
    """Postgresql process factory.

    :param executable: path to postgresql_ctl
    :param host: hostname
    :param port:
        exact port (e.g. '8000', 8000)
        randomly selected port (None) - any random available port
        -1 - command line or pytest.ini configured port
        [(2000,3000)] or (2000,3000) - random available port from a given range
        [{4002,4003}] or {4002,4003} - random of 4002 or 4003 ports
        [(2000,3000), {4002,4003}] - random of given range and set
    :param user: postgresql username
    :param password: postgresql password
    :param dbname: postgresql database name
    :param options: Postgresql connection options
    :param startparams: postgresql starting parameters
    :param unixsocketdir: directory to create postgresql's unixsockets
    :param postgres_options: Postgres executable options for use by pg_ctl
    :param load: List of functions used to initialize database's template.
    :param load_autocommit: run the SQL loader connection with autocommit on.
        Required for statements that cannot run inside a transaction block,
        e.g. ``CREATE DATABASE`` in a loaded ``.sql`` file.
    :param create_strategy: strategy used by client fixtures to clone the template:
        ``wal_log``, ``file_copy``, or ``clone``. Defaults to configuration.
    :returns: function which makes a postgresql process
    """
    validate_create_strategy(create_strategy)

    @pytest.fixture(scope="session")
    def postgresql_proc_fixture(
        request: pytest.FixtureRequest,
        tmp_path_factory: pytest.TempPathFactory,
    ) -> Iterator[PostgreSQLExecutor]:
        """Process fixture for PostgreSQL.

        :param request: fixture request object
        :param tmp_path_factory: temporary path object (fixture)
        :returns: tcp executor
        """
        yield from _postgresql_proc_session(
            request,
            tmp_path_factory,
            executable=executable,
            host=host,
            port=port,
            user=user,
            password=password,
            dbname=dbname,
            options=options,
            startparams=startparams,
            unixsocketdir=unixsocketdir,
            postgres_options=postgres_options,
            load=load,
            load_autocommit=load_autocommit,
            create_strategy=create_strategy,
        )

    return postgresql_proc_fixture
