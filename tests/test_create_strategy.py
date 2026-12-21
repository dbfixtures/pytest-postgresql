"""Database cloning strategy configuration and real-server contracts."""

import importlib.util
import json
import re
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import psycopg
import pytest
from packaging.version import Version

from pytest_postgresql.executors import PostgreSQLExecutor
from pytest_postgresql.factories import postgresql_noproc, postgresql_proc
from pytest_postgresql.janitor import AsyncDatabaseJanitor, DatabaseCreationStrategy, DatabaseJanitor, FileCopyMethod
from tests.loader import load_database


@pytest.mark.parametrize(
    ("ini_strategy", "cli_strategy", "expected"),
    [
        (None, None, None),
        ("clone", None, "clone"),
        (None, "file_copy", "file_copy"),
        ("clone", "wal_log", "wal_log"),
    ],
)
def test_create_strategy_configuration(
    pytester: pytest.Pytester, ini_strategy: str | None, cli_strategy: str | None, expected: str | None
) -> None:
    """The CLI overrides ini configuration, and the unset default is None."""
    if ini_strategy:
        pytester.makeini(f"[pytest]\npostgresql_create_strategy = {ini_strategy}\n")
    pytester.copy_example("test_create_strategy_configuration.py")
    pytester.makefile(".json", expected_strategy=json.dumps(expected))
    args = [f"--postgresql-create-strategy={cli_strategy}"] if cli_strategy else []
    pytester.runpytest(*args).assert_outcomes(passed=1)


@pytest.mark.parametrize("source", ["cli", "ini"])
def test_invalid_create_strategy_configuration(pytester: pytest.Pytester, source: str) -> None:
    """Invalid CLI and ini values produce a clear configuration error."""
    pytester.copy_example("test_create_strategy_configuration.py")
    pytester.makefile(".json", expected_strategy=json.dumps(None))
    if source == "cli":
        result = pytester.runpytest("--postgresql-create-strategy=invalid")
        assert result.ret == pytest.ExitCode.USAGE_ERROR
        result.stderr.fnmatch_lines(["*invalid choice: 'invalid'*"])
    else:
        pytester.makeini("[pytest]\npostgresql_create_strategy = invalid\n")
        result = pytester.runpytest()
        result.assert_outcomes(failed=1)
        result.stdout.fnmatch_lines(["*UsageError: Invalid PostgreSQL create_strategy 'invalid'*"])


@pytest.mark.parametrize("factory", [postgresql_proc, postgresql_noproc])
def test_invalid_factory_create_strategy(factory: Callable[..., object]) -> None:
    """Factory arguments reject misspelled strategies immediately."""
    with pytest.raises(ValueError, match="Invalid PostgreSQL create_strategy 'invalid'"):
        factory(create_strategy="invalid")


precedence_proc_default = postgresql_proc()
precedence_proc_clone = postgresql_proc(create_strategy="clone")
precedence_noproc_default = postgresql_noproc(depends_on="precedence_proc_clone", dbname="precedence_default")
precedence_noproc_clone = postgresql_noproc(
    depends_on="precedence_proc_clone", dbname="precedence_clone", create_strategy="clone"
)


@pytest.mark.parametrize("factory_name", ["proc", "noproc"])
@pytest.mark.parametrize("factory_strategy", ["default", "clone"])
def test_factory_create_strategy_precedence(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    factory_name: str,
    factory_strategy: str,
) -> None:
    """Factory arguments override global configuration, and unset arguments use it."""
    monkeypatch.setattr(request.config.option, "postgresql_create_strategy", "wal_log")
    configured_proc = request.getfixturevalue(f"precedence_{factory_name}_{factory_strategy}")
    expected = "clone" if factory_strategy == "clone" else "wal_log"
    assert configured_proc.create_strategy == expected


strategy_server = postgresql_proc(
    load=[load_database],
    create_strategy="wal_log",
    postgres_options="-c log_statement=all -c log_line_prefix=PID:%p:",
)


def _strategy_server_stopped(strategy_server: PostgreSQLExecutor) -> bool:
    """Return True only when the strategy server is known to have stopped."""
    try:
        return strategy_server.running_state() is False
    except OSError:
        return False


def _drop_strategy_template(strategy_server: PostgreSQLExecutor, template: DatabaseJanitor) -> None:
    """Drop the quoted template when the strategy server can still accept a connection."""
    if _strategy_server_stopped(strategy_server):
        return
    try:
        template.drop()
    except TimeoutError:
        if not _strategy_server_stopped(strategy_server):
            raise


@pytest.fixture(scope="session")
def strategy_template(strategy_server: PostgreSQLExecutor) -> Iterator[DatabaseJanitor]:
    """Seed a quoted template without applying a client-only creation strategy."""
    template = DatabaseJanitor(
        user=strategy_server.user,
        host=strategy_server.host,
        port=strategy_server.port,
        password=strategy_server.password,
        dbname='strategy"template',
        as_template=True,
        strategy="FILE_COPY",
        copy_method="clone",
    )
    template.init()
    try:
        with template.cursor(template.dbname) as cursor:
            cursor.execute("CREATE TABLE strategy_data (id integer PRIMARY KEY, value text)")
            cursor.execute("INSERT INTO strategy_data VALUES (1, 'template')")
        yield template
    finally:
        _drop_strategy_template(strategy_server, template)


def test_drop_strategy_template_skips_when_server_stopped() -> None:
    """A stopped strategy server must not retry the quoted template drop."""
    strategy_server = MagicMock()
    strategy_server.running_state.return_value = False
    template = MagicMock()

    _drop_strategy_template(strategy_server, template)

    template.drop.assert_not_called()


def test_drop_strategy_template_drops_when_server_running() -> None:
    """A running strategy server still drops the quoted template."""
    strategy_server = MagicMock()
    strategy_server.running_state.return_value = True
    template = MagicMock()

    _drop_strategy_template(strategy_server, template)

    template.drop.assert_called_once_with()


def test_drop_strategy_template_ignores_timeout_after_server_exits() -> None:
    """A drop timeout is ignored when the strategy server exits during teardown."""
    strategy_server = MagicMock()
    strategy_server.running_state.side_effect = [True, False]
    template = MagicMock()
    template.drop.side_effect = TimeoutError("Failed after 61 attempts")

    _drop_strategy_template(strategy_server, template)

    template.drop.assert_called_once_with()


def test_drop_strategy_template_reraises_timeout_when_server_still_running() -> None:
    """A drop timeout still fails when the strategy server remains reachable."""
    strategy_server = MagicMock()
    strategy_server.running_state.return_value = True
    template = MagicMock()
    template.drop.side_effect = TimeoutError("Failed after 61 attempts")

    with pytest.raises(TimeoutError, match="Failed after 61 attempts"):
        _drop_strategy_template(strategy_server, template)


def test_drop_strategy_template_attempts_drop_when_status_check_fails() -> None:
    """A failed status check is not treated as a confirmed stop."""
    strategy_server = MagicMock()
    strategy_server.running_state.side_effect = OSError("pg_ctl")
    template = MagicMock()

    _drop_strategy_template(strategy_server, template)

    template.drop.assert_called_once_with()


def test_drop_strategy_template_attempts_drop_when_status_is_unknown() -> None:
    """An unknown pg_ctl status is not treated as a confirmed stop."""
    strategy_server = MagicMock()
    strategy_server.running_state.return_value = None
    template = MagicMock()

    _drop_strategy_template(strategy_server, template)

    template.drop.assert_called_once_with()


def test_drop_strategy_template_reraises_timeout_when_status_is_unknown() -> None:
    """A drop timeout still fails when pg_ctl cannot confirm that PostgreSQL stopped."""
    strategy_server = MagicMock()
    strategy_server.running_state.return_value = None
    template = MagicMock()
    template.drop.side_effect = TimeoutError("Failed after 61 attempts")

    with pytest.raises(TimeoutError, match="Failed after 61 attempts"):
        _drop_strategy_template(strategy_server, template)


def _server_statements(logfile: str, offset: int = 0) -> list[tuple[str, str]]:
    """Read PostgreSQL's statement records with their actual backend PIDs."""
    records = []
    for line in Path(logfile).read_text(encoding="utf-8")[offset:].splitlines():
        match = re.match(r"PID:(\d+):.*?(?:statement|execute [^:]+): (.*)", line)
        if match:
            records.append((match[1], match[2]))
    return records


def _assert_creation(logfile: str, dbname: str, expected: str, copy_method: str | None = None, offset: int = 0) -> None:
    """Check the server-observed SQL and session-local setting for one database."""
    records = _server_statements(logfile, offset)
    quoted_name = dbname.replace('"', '""')
    creates = [(pid, query) for pid, query in records if query.startswith(f'CREATE DATABASE "{quoted_name}"')]
    assert len(creates) == 1
    create_pid, query = creates[0]
    assert query == expected
    settings = [query for pid, query in records if pid == create_pid and query.startswith("SET file_copy_method")]
    if copy_method is not None:
        setting = f"SET file_copy_method = '{copy_method}'"
        assert settings == [setting]
        assert records.index((create_pid, setting)) < records.index((create_pid, expected))
    else:
        assert settings == []


def _unsupported_strategy_error(
    template: DatabaseJanitor, process: PostgreSQLExecutor, strategy: str | None, copy_method: str | None
) -> type[psycopg.Error] | None:
    """Select the PostgreSQL error expected when a feature is unavailable."""
    if strategy == "WAL_LOG" and process.version < Version("15"):
        return psycopg.errors.SyntaxError
    if strategy == "FILE_COPY" and process.version < Version("18"):
        return psycopg.errors.UndefinedObject
    if copy_method == "clone":
        with template.cursor() as cursor:
            cursor.execute("SELECT enumvals FROM pg_settings WHERE name = 'file_copy_method'")
            setting = cursor.fetchone()
        assert setting is not None
        if "clone" not in setting[0]:
            return psycopg.errors.InvalidParameterValue
    return None


@pytest.mark.parametrize(
    ("strategy", "copy_method"),
    [(None, None), ("WAL_LOG", None), ("FILE_COPY", "copy"), ("FILE_COPY", "clone")],
)
@pytest.mark.parametrize("client_kind", ["sync", "async"])
@pytest.mark.asyncio
async def test_janitor_creation_strategy(
    strategy_server: PostgreSQLExecutor,
    strategy_template: DatabaseJanitor,
    strategy: str | None,
    copy_method: str | None,
    client_kind: str,
) -> None:
    """Real sync/async clones select the requested mode and keep template data isolated."""
    dbname = f'strategy"{client_kind}'
    arguments: dict[str, Any] = {
        "user": strategy_server.user,
        "host": strategy_server.host,
        "port": strategy_server.port,
        "password": strategy_server.password,
        "dbname": dbname,
        "template_dbname": strategy_template.dbname,
        "strategy": strategy,
        "copy_method": copy_method,
    }
    error = _unsupported_strategy_error(strategy_template, strategy_server, strategy, copy_method)
    offset = len(Path(strategy_server.logfile).read_text(encoding="utf-8"))
    if client_kind == "sync":
        janitor = DatabaseJanitor(**arguments)
        if error is not None:
            with pytest.raises(error):
                janitor.init()
            return
        with janitor:
            with janitor.cursor(dbname) as cursor:
                cursor.execute("SELECT value FROM strategy_data WHERE id = 1")
                assert cursor.fetchone() == ("template",)
                cursor.execute("UPDATE strategy_data SET value = 'child' WHERE id = 1")
    else:
        async_janitor = AsyncDatabaseJanitor(**arguments)
        if error is not None:
            with pytest.raises(error):
                await async_janitor.init()
            return
        async with async_janitor:
            async with async_janitor.cursor(dbname) as cursor:
                await cursor.execute("SELECT value FROM strategy_data WHERE id = 1")
                assert await cursor.fetchone() == ("template",)
                await cursor.execute("UPDATE strategy_data SET value = 'child' WHERE id = 1")
    with strategy_template.cursor(strategy_template.dbname) as cursor:
        cursor.execute("SELECT value FROM strategy_data WHERE id = 1")
        assert cursor.fetchone() == ("template",)
    suffix = "" if strategy is None else f" STRATEGY '{strategy}'"
    quoted_name = dbname.replace('"', '""')
    expected = f'CREATE DATABASE "{quoted_name}" TEMPLATE "strategy""template"{suffix}'
    _assert_creation(strategy_server.logfile, dbname, expected, copy_method, offset)
    with strategy_template.cursor() as cursor:
        cursor.execute("SELECT 1 FROM pg_database WHERE datname = %s", (dbname,))
        assert cursor.fetchone() is None


@pytest.mark.parametrize(
    ("template_dbname", "as_template", "expected"),
    [
        (None, False, 'CREATE DATABASE "strategy_guard"'),
        (None, True, 'CREATE DATABASE "strategy_guard" IS_TEMPLATE = true'),
        (
            'strategy"template',
            True,
            'CREATE DATABASE "strategy_guard" TEMPLATE "strategy""template" IS_TEMPLATE = true',
        ),
    ],
)
def test_creation_strategy_only_changes_template_children(
    strategy_server: PostgreSQLExecutor,
    strategy_template: DatabaseJanitor,
    template_dbname: str | None,
    *,
    as_template: bool,
    expected: str,
) -> None:
    """Template creation and databases without templates keep the server default."""
    offset = len(Path(strategy_server.logfile).read_text(encoding="utf-8"))
    with DatabaseJanitor(
        user=strategy_server.user,
        host=strategy_server.host,
        port=strategy_server.port,
        password=strategy_server.password,
        dbname="strategy_guard",
        template_dbname=template_dbname,
        as_template=as_template,
        strategy="FILE_COPY",
        copy_method="clone",
    ) as janitor:
        with janitor.cursor() as cursor:
            cursor.execute("SELECT datistemplate FROM pg_database WHERE datname = %s", (janitor.dbname,))
            assert cursor.fetchone() == (as_template,)
    _assert_creation(strategy_server.logfile, "strategy_guard", expected, offset=offset)


@pytest.mark.parametrize("janitor_class", [DatabaseJanitor, AsyncDatabaseJanitor])
@pytest.mark.parametrize(
    ("strategy", "copy_method"),
    [(None, "copy"), (None, "clone"), ("WAL_LOG", "copy"), ("WAL_LOG", "clone"), ("FILE_COPY", None)],
)
def test_janitor_rejects_inconsistent_copy_options(
    janitor_class: type[DatabaseJanitor | AsyncDatabaseJanitor],
    strategy: DatabaseCreationStrategy | None,
    copy_method: FileCopyMethod | None,
) -> None:
    """A copy method is required exactly when the PostgreSQL strategy is FILE_COPY."""
    with pytest.raises(ValueError, match="copy_method must be set exactly when strategy is FILE_COPY"):
        janitor_class(user="user", host="host", port=1234, dbname="dbname", strategy=strategy, copy_method=copy_method)


@pytest.mark.parametrize(("strategy", "copy_method"), [("invalid", None), ("FILE_COPY", "invalid")])
def test_janitor_leaves_option_value_validation_to_postgresql(
    strategy_server: PostgreSQLExecutor,
    strategy_template: DatabaseJanitor,
    strategy: str,
    copy_method: str | None,
) -> None:
    """Unknown PostgreSQL option values retain the server's compatibility errors."""
    arguments: dict[str, Any] = {
        "user": strategy_server.user,
        "host": strategy_server.host,
        "port": strategy_server.port,
        "password": strategy_server.password,
        "dbname": "invalid_option",
        "template_dbname": strategy_template.dbname,
        "strategy": strategy,
        "copy_method": copy_method,
    }
    error: type[psycopg.Error] = psycopg.errors.InvalidParameterValue
    if copy_method is None and strategy_server.version < Version("15"):
        error = psycopg.errors.SyntaxError
    elif copy_method is not None and strategy_server.version < Version("18"):
        error = psycopg.errors.UndefinedObject
    with pytest.raises(error):
        DatabaseJanitor(**arguments).init()


@pytest.mark.parametrize("create_strategy", [None, "wal_log", "file_copy", "clone"])
@pytest.mark.parametrize("factory_name", ["postgresql_proc", "postgresql_noproc"])
def test_client_factories_translate_creation_strategy(
    strategy_server: PostgreSQLExecutor,
    strategy_template: DatabaseJanitor,
    pytester: pytest.Pytester,
    create_strategy: str | None,
    factory_name: str,
) -> None:
    """Public modes become PostgreSQL options for sync/async clients of both factories."""
    strategy, copy_method = {
        None: (None, None),
        "wal_log": ("WAL_LOG", None),
        "file_copy": ("FILE_COPY", "copy"),
        "clone": ("FILE_COPY", "clone"),
    }[create_strategy]
    if _unsupported_strategy_error(strategy_template, strategy_server, strategy, copy_method) is not None:
        pytest.skip("Successful factory cloning requires server support; janitor tests cover server errors")
    kwargs: dict[str, Any] = {"create_strategy": create_strategy}
    if factory_name == "postgresql_proc":
        kwargs["postgres_options"] = "-c log_statement=all -c log_line_prefix=PID:%p:"
        logfile = None
        offset = 0
    else:
        kwargs.update(
            host=strategy_server.host,
            port=strategy_server.port,
            user=strategy_server.user,
            password=strategy_server.password,
            dbname="factory_layer",
        )
        logfile = strategy_server.logfile
        offset = len(Path(strategy_server.logfile).read_text(encoding="utf-8"))
    pytester.copy_example("test_create_strategy_clients.py")
    pytester.makefile(
        ".json",
        factory_case=json.dumps(
            {
                "factory_name": factory_name,
                "factory_kwargs": kwargs,
                "strategy": strategy,
                "copy_method": copy_method,
                "logfile": logfile,
                "offset": offset,
            }
        ),
    )
    async_available = importlib.util.find_spec("pytest_asyncio") is not None
    pytester.runpytest().assert_outcomes(passed=2 if async_available else 1, skipped=0 if async_available else 1)
