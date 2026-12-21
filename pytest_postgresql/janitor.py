"""Database Janitor.

psycopg is imported inside methods. Importing it here would load libpq while
pytest loads the plugin and abort unrelated runs when libpq is missing.
"""

from __future__ import annotations

import asyncio
import importlib
import inspect
import logging
import sys
import warnings
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from functools import partial
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self, TypeVar, cast

from packaging.version import Version, parse

from pytest_postgresql._psycopg import bind_janitor_driver_attrs
from pytest_postgresql.loader import build_loader, sql_async
from pytest_postgresql.loader import sql as sql_loader
from pytest_postgresql.retry import retry, retry_async

if TYPE_CHECKING:
    import psycopg
    import psycopg.sql as sql
else:
    bind_janitor_driver_attrs(sys.modules[__name__])

DatabaseJanitorType = TypeVar("DatabaseJanitorType", bound="DatabaseJanitor")
AsyncDatabaseJanitorType = TypeVar("AsyncDatabaseJanitorType", bound="AsyncDatabaseJanitor")
DatabaseCreationStrategy = Literal["WAL_LOG", "FILE_COPY"]
FileCopyMethod = Literal["copy", "clone"]
logger = logging.getLogger(__name__)


def _loader_debug_name(loader: object) -> str:
    """Return a diagnostic name that omits bound argument values."""
    if isinstance(loader, partial):
        bound_keywords = sorted(loader.keywords) if loader.keywords else []
        logger.debug(
            "Building partial loader name for %s with %s positional and keywords %s",
            _loader_debug_name(loader.func),
            len(loader.args),
            bound_keywords,
        )
        return f"partial({_loader_debug_name(loader.func)}, positional={len(loader.args)}, keywords={bound_keywords})"
    name = getattr(loader, "__qualname__", None) or getattr(loader, "__name__", None)
    if isinstance(name, str) and name:
        return name
    return type(loader).__name__


def _connection_info(conn: Any) -> Any:
    """Return the connection info object, if the connection exposes one."""
    return getattr(conn, "info", None)


def _read_info_attr(info: Any, name: str) -> Any:
    """Return a connection-info attribute, or None when inspection is unavailable."""
    if info is None:
        return None
    try:
        value = getattr(info, name)
    except Exception:
        logger.debug("Could not read connection info attribute %s", name, exc_info=True)
        return None
    logger.debug("Read connection info %s=%r", name, value)
    return value


def _connection_parameters(info: Any) -> dict[str, Any] | None:
    """Return connection parameters when libpq exposes them."""
    get_parameters = getattr(info, "get_parameters", None)
    if not callable(get_parameters):
        return None
    try:
        params = get_parameters()
    except Exception:
        logger.debug("Could not read connection parameters for endpoint capture", exc_info=True)
        return None
    if isinstance(params, dict):
        return params
    logger.debug("Connection parameters were not a mapping: %r", params)
    return None


def _single_libpq_value(value: object) -> str | None:
    """Return a single libpq value, ignoring comma-separated lists."""
    if isinstance(value, str) and "," not in value:
        return value
    return None


def _hostaddr_from_connection(conn: Any) -> str | None:
    """Return the hostaddr libpq used for an open connection, if it is known."""
    info = _connection_info(conn)
    inspected = _single_libpq_value(_read_info_attr(info, "hostaddr"))
    if inspected is not None:
        logger.debug("Captured hostaddr %r from connection info", inspected)
        return inspected
    params = _connection_parameters(info)
    if params is not None:
        captured = _single_libpq_value(params.get("hostaddr"))
        if captured is not None:
            logger.debug("Captured hostaddr %r from connection parameters", captured)
            return captured
    logger.debug("Connection did not expose a usable hostaddr")
    return None


def _host_from_connection(conn: Any) -> str | None:
    """Return the host libpq used for an open connection, if it is a single value."""
    host = _single_libpq_value(_read_info_attr(_connection_info(conn), "host"))
    if host:
        logger.debug("Captured host %r from connection info", host)
        return host
    logger.debug("Connection did not expose a usable host")
    return None


def _port_from_connection(conn: Any) -> int | None:
    """Return the port libpq used for an open connection, if it is known."""
    port = _read_info_attr(_connection_info(conn), "port")
    if isinstance(port, int):
        logger.debug("Captured port %s from connection info", port)
        return port
    if isinstance(port, str) and port.isdigit():
        logger.debug("Captured port %s from connection info", port)
        return int(port)
    logger.debug("Connection did not expose a usable port")
    return None


def _psycopg() -> Any:
    """Return psycopg, honouring replacements of ``janitor.psycopg``."""
    return importlib.import_module(__name__).psycopg


def _callable_accepts_keyword(loader: Callable[..., Any], name: str) -> bool:
    """Return whether ``loader`` can receive ``name`` as a keyword argument."""
    try:
        signature = inspect.signature(loader)
    except (TypeError, ValueError):
        logger.debug("Could not inspect loader %s for keyword %s", _loader_debug_name(loader), name)
        return False
    for parameter in signature.parameters.values():
        if parameter.kind == inspect.Parameter.VAR_KEYWORD:
            logger.debug("Loader %s accepts **kwargs, including %s", _loader_debug_name(loader), name)
            return True
        if parameter.name == name and parameter.kind in {
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        }:
            logger.debug("Loader %s accepts keyword %s", _loader_debug_name(loader), name)
            return True
    logger.debug("Loader %s does not accept keyword %s", _loader_debug_name(loader), name)
    return False


def _unwrap_partial(
    loader: Callable[..., Any],
) -> tuple[Callable[..., Any], tuple[Any, ...], dict[str, Any]]:
    """Return the underlying callable and the arguments already bound by partials."""
    layers: list[partial[Any]] = []
    current: Any = loader
    while isinstance(current, partial):
        layers.append(current)
        current = current.func
    positional: list[Any] = []
    keywords: dict[str, Any] = {}
    for layer in reversed(layers):
        positional.extend(layer.args)
        if layer.keywords:
            keywords.update(layer.keywords)
    logger.debug(
        "Unwrapped loader %s to %s with %s positional and keywords %s",
        _loader_debug_name(loader),
        _loader_debug_name(current),
        len(positional),
        sorted(keywords),
    )
    return current, tuple(positional), keywords


def _positional_parameter_names(loader: Callable[..., Any]) -> list[str]:
    """Return positional parameter names for ``loader``, or an empty list if unknown."""
    try:
        signature = inspect.signature(loader)
    except (TypeError, ValueError):
        logger.debug("Could not inspect loader %s for positional parameters", _loader_debug_name(loader))
        return []
    names: list[str] = []
    for parameter in signature.parameters.values():
        if parameter.kind in {
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        }:
            names.append(parameter.name)
            continue
        break
    return names


def _hostaddr_already_bound(loader: Callable[..., Any]) -> bool:
    """Return whether a partial loader already supplies ``hostaddr``."""
    underlying, positional, keywords = _unwrap_partial(loader)
    if "hostaddr" in keywords:
        logger.debug("Loader %s already binds hostaddr as a keyword", _loader_debug_name(loader))
        return True
    if not positional:
        return False
    positional_names = _positional_parameter_names(underlying)
    for index in range(min(len(positional), len(positional_names))):
        if positional_names[index] == "hostaddr":
            logger.debug("Loader %s already binds hostaddr positionally", _loader_debug_name(loader))
            return True
    logger.debug("Loader %s has no bound hostaddr", _loader_debug_name(loader))
    return False


def _psycopg_sql() -> Any:
    """Return psycopg.sql, honouring replacements of ``janitor.sql``."""
    return importlib.import_module(__name__).sql


class BaseDatabaseJanitor:
    """Common base class for database janitors."""

    user: str
    password: str | None
    host: str
    hostaddr: str | None
    port: str | int
    dbname: str
    template_dbname: str | None
    maintenance_dbname: str
    as_template: bool
    _connection_timeout: int
    isolation_level: psycopg.IsolationLevel | None
    autocommit: bool
    version: Version | None
    strategy: DatabaseCreationStrategy | None
    copy_method: FileCopyMethod | None

    def __init__(
        self,
        *,
        user: str,
        host: str,
        port: str | int,
        hostaddr: str | None = None,
        version: str | float | Version | None = None,
        dbname: str,
        template_dbname: str | None = None,
        maintenance_dbname: str = "postgres",
        as_template: bool = False,
        password: str | None = None,
        isolation_level: psycopg.IsolationLevel | None = None,
        autocommit: bool = False,
        connection_timeout: int = 60,
        strategy: DatabaseCreationStrategy | None = None,
        copy_method: FileCopyMethod | None = None,
    ) -> None:
        """Initialize janitor.

        :param user: postgresql username
        :param host: postgresql host
        :param port: postgresql port
        :param hostaddr: optional numeric address passed to libpq instead of
            resolving ``host``. ``None`` leaves address selection to libpq.
        :param dbname: database name
        :param template_dbname: template database name to clone from
        :param maintenance_dbname: database to connect to in order to create and
            drop ``dbname``. Defaults to ``postgres``. A database cannot be
            created or dropped from a connection to itself, so this has to be a
            database that already exists and that ``user`` can connect to.
        :param as_template: whether to mark the database as a template
        :param version: deprecated postgresql version number
        :param password: optional postgresql password
        :param isolation_level: optional postgresql isolation level
            defaults to server's default
        :param autocommit: run the SQL loader connection with autocommit on.
            Required for statements that cannot run inside a transaction
            block, e.g. ``CREATE DATABASE`` in a loaded ``.sql`` file. Only
            affects the loader connection, not the janitor's admin cursor.
        :param connection_timeout: how long to retry connection before
            raising a TimeoutError
        :param strategy: PostgreSQL creation strategy for client template clones:
            ``WAL_LOG`` or ``FILE_COPY``. None leaves the server default unchanged.
        :param copy_method: PostgreSQL ``file_copy_method`` value, ``copy`` or
            ``clone``. Required with ``FILE_COPY`` and otherwise must be None.
            Neither option affects template creation.
        """
        self.user = user
        self.password = password
        self.host = host
        self.hostaddr = hostaddr
        self.connected_hostaddr: str | None = None
        self.connected_host: str | None = None
        self.connected_port: int | None = None
        self.port = port
        self.dbname = dbname
        self.template_dbname = template_dbname
        self.maintenance_dbname = maintenance_dbname
        self.as_template = as_template
        self._connection_timeout = connection_timeout
        self.isolation_level = isolation_level
        self.autocommit = autocommit
        if (strategy == "FILE_COPY") != (copy_method is not None):
            raise ValueError("copy_method must be set exactly when strategy is FILE_COPY")
        self.strategy = strategy
        self.copy_method = copy_method
        if version is not None:
            warnings.warn(
                "version argument is deprecated and will be removed in a future release",
                DeprecationWarning,
                stacklevel=2,
            )
        if version is None or isinstance(version, Version):
            self.version = version
        else:
            self.version = parse(str(version))

    def is_template(self) -> bool:
        """Determine whether the janitor maintains template or database."""
        return self.as_template

    def _connect_kwargs(self, dbname: str | None = None) -> dict[str, Any]:
        """Return libpq connection parameters for janitor admin connections."""
        connect_kwargs: dict[str, Any] = {
            "dbname": dbname or self.maintenance_dbname,
            "user": self.user,
            "password": self.password,
            "host": self.host,
            "port": self.port,
        }
        if self.hostaddr is not None:
            connect_kwargs["hostaddr"] = self.hostaddr
        return connect_kwargs

    def _remember_connected_endpoint(self, conn: Any) -> None:
        """Record the host, port, and hostaddr used by a successful admin connection."""
        try:
            host = _host_from_connection(conn)
            port = _port_from_connection(conn)
            hostaddr = _hostaddr_from_connection(conn)
        except Exception:
            logger.debug("Could not record the connected endpoint", exc_info=True)
            return
        if host is not None:
            self.connected_host = host
            logger.debug("Recorded connected host %r", host)
        if port is not None:
            self.connected_port = port
            logger.debug("Recorded connected port %s", port)
        if hostaddr is None:
            return
        self.connected_hostaddr = hostaddr
        logger.debug("Recorded connected hostaddr %r", hostaddr)

    def _loader_kwargs(self, load: Callable | str | Path) -> dict[str, Any]:
        """Return loader connection arguments shared by built-in and custom loaders."""
        loader_kwargs: dict[str, Any] = {
            "host": self.host,
            "port": self.port,
            "user": self.user,
            "dbname": self.dbname,
            "password": self.password,
            "autocommit": self.autocommit,
        }
        return loader_kwargs

    def _loader_kwargs_for(self, load: Callable | str | Path, loader: Callable[..., Any]) -> dict[str, Any]:
        """Return loader arguments, adding hostaddr when the loader can accept it."""
        loader_kwargs = self._loader_kwargs(load)
        loader_func, _positional, _keywords = _unwrap_partial(loader)
        hostaddr_bound = _hostaddr_already_bound(loader)
        if self.hostaddr is None or hostaddr_bound:
            logger.debug(
                "Leaving loader hostaddr unchanged for %s (janitor hostaddr=%r, bound=%s)",
                _loader_debug_name(loader),
                self.hostaddr,
                hostaddr_bound,
            )
            return loader_kwargs
        builtin_sql = loader_func is sql_loader or loader_func is sql_async
        if builtin_sql or _callable_accepts_keyword(loader, "hostaddr"):
            logger.debug("Passing janitor hostaddr %r to loader %s", self.hostaddr, _loader_debug_name(loader))
            loader_kwargs["hostaddr"] = self.hostaddr
            return loader_kwargs
        logger.debug(
            "Loader %s cannot receive hostaddr; leaving address selection to the loader",
            _loader_debug_name(loader),
        )
        return loader_kwargs

    def _build_create_database_sql(self) -> sql.Composed:
        """Build the CREATE DATABASE statement for janitor init."""
        sql_mod = _psycopg_sql()

        query = sql_mod.SQL("CREATE DATABASE {}").format(sql_mod.Identifier(self.dbname))
        if self.template_dbname:
            query = query + sql_mod.SQL(" TEMPLATE {}").format(sql_mod.Identifier(self.template_dbname))
        if self.is_template():
            query = query + sql_mod.SQL(" IS_TEMPLATE = true")
        elif self.template_dbname and self.strategy is not None:
            query = query + sql_mod.SQL(" STRATEGY {}").format(sql_mod.Literal(self.strategy))
        return cast("sql.Composed", query)

    def _build_file_copy_method_sql(self) -> sql.Composed | None:
        """Build a session setting for the explicit file-copy methods."""
        sql_mod = _psycopg_sql()

        if self.template_dbname and not self.is_template() and self.copy_method is not None:
            return cast(
                "sql.Composed",
                sql_mod.SQL("SET file_copy_method = {}").format(sql_mod.Literal(self.copy_method)),
            )
        return None


class DatabaseJanitor(BaseDatabaseJanitor):
    """Manage database state for specific tasks."""

    def init(self) -> None:
        """Create database in postgresql."""
        with self.cursor() as cur:
            if self.template_dbname:
                # And make sure no-one is left connected to the template database.
                # Otherwise, Creating database from template will fail
                self._terminate_connection(cur, self.template_dbname)
            query = self._build_create_database_sql()
            file_copy_method_sql = self._build_file_copy_method_sql()
            if file_copy_method_sql is not None:
                cur.execute(file_copy_method_sql)
            cur.execute(query)

    @staticmethod
    def _database_exists(cur: psycopg.Cursor, dbname: str) -> bool:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (dbname,))
        return cur.fetchone() is not None

    def drop(self) -> None:
        """Drop database in postgresql."""
        sql = _psycopg_sql()

        # We cannot drop the database while there are connections to it, so we
        # terminate all connections first while not allowing new connections.
        with self.cursor() as cur:
            if not self._database_exists(cur, self.dbname):
                return
            self._dont_datallowconn(cur, self.dbname)
            self._terminate_connection(cur, self.dbname)
            if self.is_template():
                cur.execute(sql.SQL("ALTER DATABASE {} WITH is_template false").format(sql.Identifier(self.dbname)))
            cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(self.dbname)))

    @staticmethod
    def _dont_datallowconn(cur: psycopg.Cursor, dbname: str) -> None:
        sql = _psycopg_sql()

        cur.execute(sql.SQL("ALTER DATABASE {} WITH allow_connections false").format(sql.Identifier(dbname)))

    @staticmethod
    def _terminate_connection(cur: psycopg.Cursor, dbname: str) -> None:
        cur.execute(
            "SELECT pg_terminate_backend(pg_stat_activity.pid) "
            "FROM pg_stat_activity "
            "WHERE pg_stat_activity.datname = %s;",
            (dbname,),
        )

    def load(self, load: Callable | str | Path) -> None:
        """Load data into a database.

        Expects:

            * a Path to sql file, that'll be loaded
            * an import path to import callable
            * a callable that expects: host, port, user, dbname and password arguments.

        """
        _loader = build_loader(load)
        _loader(**self._loader_kwargs_for(load, _loader))

    @contextmanager
    def cursor(self, dbname: str | None = None) -> Generator[psycopg.Cursor, None, None]:
        """Return postgresql cursor.

        :param dbname: database to connect to. Defaults to the janitor's
            ``maintenance_dbname``.
        """
        psycopg_mod = _psycopg()

        def connect() -> psycopg.Connection:
            return cast("psycopg.Connection", psycopg_mod.connect(**self._connect_kwargs(dbname)))

        conn = retry(connect, timeout=self._connection_timeout, possible_exception=psycopg_mod.OperationalError)
        cur: psycopg.Cursor | None = None
        try:
            self._remember_connected_endpoint(conn)
            if self.isolation_level is not None:
                conn.isolation_level = self.isolation_level
            # We must not run a transaction since we create a database.
            conn.autocommit = True
            cur = conn.cursor()
            yield cur
        finally:
            if cur is not None:
                cur.close()
            conn.close()

    def __enter__(self) -> Self:
        """Initialize Database Janitor."""
        self.init()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit from Database janitor context cleaning after itself."""
        self.drop()


class AsyncDatabaseJanitor(BaseDatabaseJanitor):
    """Manage database state asynchronously for specific tasks."""

    async def init(self) -> None:
        """Create database in postgresql."""
        async with self.cursor() as cur:
            if self.template_dbname:
                # And make sure no-one is left connected to the template database.
                # Otherwise, Creating database from template will fail
                await self._terminate_connection(cur, self.template_dbname)
            query = self._build_create_database_sql()
            file_copy_method_sql = self._build_file_copy_method_sql()
            if file_copy_method_sql is not None:
                await cur.execute(file_copy_method_sql)
            await cur.execute(query)

    @staticmethod
    async def _database_exists(cur: psycopg.AsyncCursor, dbname: str) -> bool:
        await cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (dbname,))
        return await cur.fetchone() is not None

    async def drop(self) -> None:
        """Drop database in postgresql."""
        sql = _psycopg_sql()

        # We cannot drop the database while there are connections to it, so we
        # terminate all connections first while not allowing new connections.
        async with self.cursor() as cur:
            if not await self._database_exists(cur, self.dbname):
                return
            await self._dont_datallowconn(cur, self.dbname)
            await self._terminate_connection(cur, self.dbname)
            if self.is_template():
                await cur.execute(
                    sql.SQL("ALTER DATABASE {} WITH is_template false").format(sql.Identifier(self.dbname))
                )
            await cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(self.dbname)))

    @staticmethod
    async def _dont_datallowconn(cur: psycopg.AsyncCursor, dbname: str) -> None:
        sql = _psycopg_sql()

        await cur.execute(sql.SQL("ALTER DATABASE {} WITH allow_connections false").format(sql.Identifier(dbname)))

    @staticmethod
    async def _terminate_connection(cur: psycopg.AsyncCursor, dbname: str) -> None:
        await cur.execute(
            "SELECT pg_terminate_backend(pg_stat_activity.pid) "
            "FROM pg_stat_activity "
            "WHERE pg_stat_activity.datname = %s;",
            (dbname,),
        )

    async def load(self, load: Callable | str | Path) -> None:
        """Load data into a database.

        Expects:

            * a Path to sql file, that'll be loaded
            * an import path to import callable
            * a callable that expects: host, port, user, dbname and password arguments.

        """
        _loader = build_loader(load, sql_loader=sql_async)
        loader_kwargs = self._loader_kwargs_for(load, _loader)
        loader_func = getattr(_loader, "func", _loader)
        if inspect.iscoroutinefunction(loader_func):
            result = _loader(**loader_kwargs)
            if inspect.isawaitable(result):
                await result
        else:
            result = await asyncio.to_thread(_loader, **loader_kwargs)
            if inspect.isawaitable(result):
                await result

    @asynccontextmanager
    async def cursor(self, dbname: str | None = None) -> AsyncGenerator[psycopg.AsyncCursor, None]:
        """Return postgresql async cursor.

        :param dbname: database to connect to. Defaults to the janitor's
            ``maintenance_dbname``.
        """
        psycopg_mod = _psycopg()

        async def connect() -> psycopg.AsyncConnection:
            return cast(
                "psycopg.AsyncConnection",
                await psycopg_mod.AsyncConnection.connect(**self._connect_kwargs(dbname)),
            )

        conn = await retry_async(
            connect, timeout=self._connection_timeout, possible_exception=psycopg_mod.OperationalError
        )
        try:
            self._remember_connected_endpoint(conn)
            if self.isolation_level is not None:
                await conn.set_isolation_level(self.isolation_level)
            await conn.set_autocommit(value=True)
            # We must not run a transaction since we create a database.
            async with conn.cursor() as cur:
                yield cur
        finally:
            await conn.close()

    async def __aenter__(self) -> Self:
        """Initialize Async Database Janitor."""
        await self.init()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit from Async Database Janitor context cleaning after itself."""
        await self.drop()


def __getattr__(name: str) -> Any:
    """Resolve psycopg on first access so patches of ``janitor.psycopg`` keep working.

    The name is not bound at import time. Binding it then would load libpq while
    pytest loads the plugin.
    """
    if name == "psycopg":
        return importlib.import_module("psycopg")
    if name == "sql":
        return importlib.import_module("psycopg.sql")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
