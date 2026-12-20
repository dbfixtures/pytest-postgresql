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

import ctypes
import importlib
import logging
import os
import platform
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

try:
    import pwd
except ImportError:  # pwd is unavailable on Windows
    pwd = None  # type: ignore[assignment]

import pytest

from pytest_postgresql._psycopg import require_psycopg
from pytest_postgresql.config import PostgreSQLConfig, get_config, validate_create_strategy
from pytest_postgresql.executors import NoopExecutor
from pytest_postgresql.janitor import DatabaseJanitor

logger = logging.getLogger(__name__)

_STANDALONE_PROBE_ATTEMPTS = 3
_STANDALONE_PROBE_DELAY_SECONDS = 1.0
_PROBE_CONNECT_TIMEOUT = 2
_LIBPQ_HOME_ENV_VERSION = 150000
_CSIDL_APPDATA = 26
_MAX_PATH = 260
_TIMEOUT_MARKERS = (
    "connection timeout expired",
    "timeout expired",
    "connection timed out",
)
_MULTI_ATTEMPT_HEADER = "multiple connection attempts failed. all failures were:"
_UNREACHABLE_MARKERS = (
    "failed to resolve host",
    "could not translate host name",
    "name or service not known",
    "temporary failure in name resolution",
    "connection refused",
    "no such file or directory",
    "network is unreachable",
    "network is down",
    "no route to host",
    "host is down",
    "host not found",
)
_ANSWERED_MARKERS = (
    "password authentication failed",
    "no pg_hba.conf entry",
    "fatal:",
    "does not exist",
    "the database system is",
    "too many connections",
    "remaining connection slots",
    "server closed the connection unexpectedly",
)


def xdistify_dbname(dbname: str) -> str:
    """Modify the database name depending on the presence and usage of xdist."""
    xdist_worker = os.getenv("PYTEST_XDIST_WORKER")
    if xdist_worker:
        return f"{dbname}{xdist_worker}"
    return dbname


def _psycopg() -> Any:
    """Return psycopg after the fixture has already required a working driver."""
    return importlib.import_module("psycopg")


def _libpq_version() -> int | None:
    """Return the loaded libpq version, or None when it cannot be read."""
    try:
        version = int(importlib.import_module("psycopg").pq.version())
    except Exception:
        logger.debug("Could not read the loaded libpq version for service-file lookup", exc_info=True)
        return None
    logger.debug("Loaded libpq version %s for service-file lookup", version)
    return version


def _unix_passwd_home() -> Path | None:
    """Return the effective user's passwd home directory."""
    geteuid = getattr(os, "geteuid", None)
    getpwuid = getattr(pwd, "getpwuid", None)
    if not callable(geteuid) or not callable(getpwuid):
        logger.debug("Unix passwd home lookup is unavailable on this interpreter")
        return None
    try:
        home = Path(getpwuid(geteuid()).pw_dir)
    except KeyError:
        logger.debug("Effective user has no passwd entry; skipping the Unix per-user service file")
        return None
    logger.debug("Using Unix passwd home %s for the per-user PostgreSQL service file", home)
    return home


def _unix_service_home() -> Path | None:
    """Return the home directory libpq uses for the per-user service file."""
    version = _libpq_version()
    if version is None:
        logger.debug("libpq version is unknown; leaving Unix service-file lookup to libpq")
        return None
    if version < _LIBPQ_HOME_ENV_VERSION:
        logger.debug("libpq %s uses the passwd home directory for service files", version)
        return _unix_passwd_home()
    home_env = os.environ.get("HOME")
    if home_env:
        home = Path(home_env)
        logger.debug("Using HOME %s for the per-user PostgreSQL service file", home)
        return home
    logger.debug("HOME is unset or empty; using the effective user's passwd home")
    return _unix_passwd_home()


def _windows_appdata_dir() -> Path | None:
    """Return the Windows APPDATA folder using the same shell lookup as libpq."""
    buffer = ctypes.create_unicode_buffer(_MAX_PATH)
    result = ctypes.windll.shell32.SHGetFolderPathW(None, _CSIDL_APPDATA, None, 0, buffer)
    if result != 0 or not buffer.value:
        logger.debug("Windows APPDATA folder lookup failed with status %s", result)
        return None
    appdata = Path(buffer.value)
    logger.debug("Using Windows APPDATA folder %s for the per-user PostgreSQL service file", appdata)
    return appdata


def _user_service_file() -> Path | None:
    """Return the per-user libpq service file path, matching libpq lookup."""
    configured = os.environ.get("PGSERVICEFILE")
    if configured:
        return Path(configured)
    if platform.system() == "Windows":
        appdata = _windows_appdata_dir()
        if appdata is None:
            logger.debug("Windows APPDATA is unavailable; skipping the per-user PostgreSQL service file")
            return None
        return appdata / "postgresql" / ".pg_service.conf"
    home = _unix_service_home()
    if home is None:
        return None
    return home / ".pg_service.conf"


def _system_service_file() -> Path | None:
    """Return the system pg_service.conf path when PGSYSCONFDIR is set.

    The compiled libpq system directory is not taken from PATH ``pg_config``,
    because that binary can belong to a different PostgreSQL installation than
    the loaded libpq. When the directory is unknown, PGSERVICE address
    selection is left to libpq.
    """
    sysconf = os.environ.get("PGSYSCONFDIR")
    if sysconf:
        logger.debug("Using PGSYSCONFDIR %s for the PostgreSQL system service file", sysconf)
        return Path(sysconf) / "pg_service.conf"
    logger.debug("PGSYSCONFDIR is unset; leaving default system service lookup to libpq")
    return None


def _service_file_candidates() -> list[Path]:
    """Return libpq service files that may define PGSERVICE, user file first."""
    candidates: list[Path] = []
    user_file = _user_service_file()
    if user_file is not None:
        candidates.append(user_file)
    system_file = _system_service_file()
    if system_file is not None:
        candidates.append(system_file)
    return candidates


def _service_section_name(line: str) -> str | None:
    """Return the section name from a libpq service-file header line."""
    if not line.startswith("[") or "]" not in line:
        return None
    return line[1 : line.index("]")]


def _is_ldap_service_line(line: str) -> bool:
    """Return whether a service-file line delegates lookup to LDAP."""
    return line.lower().startswith("ldap://")


def _scan_service_lines(lines: list[str], service_name: str) -> tuple[bool, str | None, bool]:
    """Scan service-file lines until the selected section ends."""
    in_section = False
    found = False
    hostaddr: str | None = None
    hostaddr_seen = False
    ldap_delegated = False
    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("["):
            if found:
                logger.debug("Stopping PostgreSQL service scan at section start %r", line)
                break
            section_name = _service_section_name(line)
            in_section = section_name == service_name
            found = in_section
            logger.debug(
                "PostgreSQL service scan section %r matched=%s for %s",
                section_name,
                in_section,
                service_name,
            )
            continue
        if not in_section:
            continue
        if _is_ldap_service_line(line):
            ldap_delegated = True
            logger.debug("PostgreSQL service %s delegates connection parameters to LDAP", service_name)
            continue
        hostaddr_seen, hostaddr = _first_service_hostaddr(
            line,
            hostaddr_seen=hostaddr_seen,
            hostaddr=hostaddr,
        )
    return found, hostaddr, ldap_delegated


def _first_service_hostaddr(
    line: str,
    *,
    hostaddr_seen: bool,
    hostaddr: str | None,
) -> tuple[bool, str | None]:
    """Keep the first hostaddr value from a service section."""
    if hostaddr_seen or "=" not in line:
        return hostaddr_seen, hostaddr
    key, value = line.split("=", 1)
    if key.strip() != "hostaddr":
        return hostaddr_seen, hostaddr
    stripped = value.strip()
    return True, stripped


def _service_file_lookup(candidate: Path, service_name: str) -> tuple[bool, str | None, bool]:
    """Return whether the service section exists, any hostaddr, and LDAP delegation.

    Parsing stops at the end of the selected section, matching libpq. Later
    duplicate sections therefore do not invalidate the selected service.
    """
    try:
        lines = candidate.read_bytes().decode("utf-8", errors="surrogateescape").splitlines()
    except OSError:
        logger.debug("Could not read PostgreSQL service file %s", candidate, exc_info=True)
        return False, None, False
    found, hostaddr, ldap_delegated = _scan_service_lines(lines, service_name)
    if found and ldap_delegated:
        logger.debug("PostgreSQL service %s in %s delegates address lookup to LDAP", service_name, candidate)
    elif found and hostaddr is not None:
        logger.debug("Read hostaddr %r from PostgreSQL service %s in %s", hostaddr, service_name, candidate)
    elif found:
        logger.debug("PostgreSQL service %s in %s has no hostaddr", service_name, candidate)
    return found, hostaddr, ldap_delegated


def _hostaddr_from_service_file(candidate: Path, service_name: str) -> tuple[bool, str | None]:
    """Return whether the service section exists and any hostaddr it defines."""
    found, hostaddr, _ldap_delegated = _service_file_lookup(candidate, service_name)
    return found, hostaddr


def _service_candidate_is_file(candidate: Path) -> bool:
    """Return whether a service-file candidate is a regular file."""
    exists = candidate.is_file()
    logger.debug("PostgreSQL service file %s is_file=%s", candidate, exists)
    return exists


def _service_lookup() -> tuple[bool, str | None, bool]:
    """Return whether PGSERVICE was found, any hostaddr, and LDAP delegation."""
    service_name = os.environ.get("PGSERVICE")
    if not service_name:
        return False, None, False
    explicit_user_file = os.environ.get("PGSERVICEFILE")
    for index, candidate in enumerate(_service_file_candidates()):
        explicit_candidate = bool(explicit_user_file) and index == 0
        try:
            candidate_exists = _service_candidate_is_file(candidate)
        except OSError:
            logger.debug("Could not inspect PostgreSQL service file %s", candidate, exc_info=True)
            if explicit_candidate:
                raise
            continue
        if not candidate_exists:
            if explicit_candidate:
                logger.debug(
                    "PGSERVICEFILE %s is missing; libpq will not fall back to the system service file",
                    candidate,
                )
                return False, None, False
            continue
        section_found, hostaddr, ldap_delegated = _service_file_lookup(candidate, service_name)
        if section_found:
            return True, hostaddr, ldap_delegated
    logger.debug("PGSERVICE %s was not found in the readable service files", service_name)
    return False, None, False


def _captured_hostaddr() -> str | None:
    """Return the hostaddr fixture-owned connections must keep using."""
    service_found, service_hostaddr, ldap_delegated = _service_lookup()
    if ldap_delegated:
        logger.debug("PGSERVICE delegates connection parameters to LDAP; leaving address selection to libpq")
        return None
    if service_hostaddr is not None:
        logger.debug("Captured PGSERVICE hostaddr %r for noproc connections", service_hostaddr)
        return service_hostaddr
    if os.environ.get("PGSERVICE") and not service_found:
        logger.debug("PGSERVICE is set but the service file could not be resolved; leaving address selection to libpq")
        return None
    env_hostaddr = os.environ.get("PGHOSTADDR")
    if env_hostaddr:
        logger.debug("Captured PGHOSTADDR %s for noproc connections", env_hostaddr)
        return env_hostaddr
    if service_found:
        logger.debug("PGSERVICE has no hostaddr; freezing an empty hostaddr")
        return ""
    logger.debug("No PGHOSTADDR was set after noproc setup; freezing an empty hostaddr")
    return ""


def _probe_attempt_messages(exc: BaseException) -> list[str]:
    """Return one message per libpq connection attempt."""
    message = str(exc)
    header_at = message.lower().find(_MULTI_ATTEMPT_HEADER)
    if header_at < 0:
        return [message]
    attempts: list[str] = []
    for raw_line in message[header_at + len(_MULTI_ATTEMPT_HEADER) :].splitlines():
        line = raw_line.strip()
        if line.startswith("- "):
            attempts.append(line[2:])
    logger.debug("Parsed %s libpq connection attempts from probe error", len(attempts))
    return attempts or [message]


def _attempt_timed_out(message: str) -> bool:
    """Return whether one connection attempt ended with a client timeout."""
    lowered = message.lower()
    timed_out = any(marker in lowered for marker in _TIMEOUT_MARKERS)
    if timed_out:
        logger.debug("Connection attempt timed out: %s", message)
    return timed_out


def _attempt_unreachable(message: str) -> bool:
    """Return whether one connection attempt never reached PostgreSQL."""
    if _attempt_timed_out(message):
        logger.debug("Connection attempt timed out; treating the result as unconfirmed")
        return False
    lowered = message.lower()
    unreachable = any(marker in lowered for marker in _UNREACHABLE_MARKERS)
    logger.debug("Connection attempt unreachable=%s: %s", unreachable, message)
    return unreachable


def _attempt_answered(message: str) -> bool:
    """Return whether one connection attempt received a PostgreSQL response."""
    if _attempt_timed_out(message) or _attempt_unreachable(message):
        logger.debug("Connection attempt answered=False: %s", message)
        return False
    lowered = message.lower()
    answered = any(marker in lowered for marker in _ANSWERED_MARKERS)
    logger.debug("Connection attempt answered=%s: %s", answered, message)
    return answered


def _server_unreachable(exc: BaseException) -> bool:
    """Return whether every libpq attempt failed to reach PostgreSQL."""
    if getattr(exc, "sqlstate", None):
        logger.debug("libpq probe reached PostgreSQL with sqlstate %s", getattr(exc, "sqlstate", None))
        return False
    attempts = _probe_attempt_messages(exc)
    unreachable = bool(attempts) and all(_attempt_unreachable(attempt) for attempt in attempts)
    logger.debug("libpq probe error classified unreachable=%s: %s", unreachable, exc)
    return unreachable


def _probe_error_outcome(exc: BaseException) -> str:
    """Classify a libpq probe error from the individual connection attempts."""
    if getattr(exc, "sqlstate", None):
        logger.debug("libpq probe reached PostgreSQL with sqlstate %s", getattr(exc, "sqlstate", None))
        return "reachable"
    attempts = _probe_attempt_messages(exc)
    if any(_attempt_answered(attempt) for attempt in attempts):
        logger.debug("libpq probe received a PostgreSQL response: %s", exc)
        return "reachable"
    if attempts and all(_attempt_unreachable(attempt) for attempt in attempts):
        logger.debug("libpq probe found every connection attempt unreachable: %s", exc)
        return "unreachable"
    logger.debug("libpq probe result is unconfirmed: %s", exc)
    return "unconfirmed"


def _libpq_connect_kwargs(
    *,
    host: str,
    port: str | int,
    user: str,
    password: str | None,
    dbname: str,
    hostaddr: str | None,
) -> dict[str, Any]:
    """Return the short libpq probe connection parameters."""
    connect_kwargs: dict[str, Any] = {
        "host": host,
        "port": port,
        "user": user,
        "password": password,
        "dbname": dbname,
        "connect_timeout": _PROBE_CONNECT_TIMEOUT,
    }
    if hostaddr is not None:
        connect_kwargs["hostaddr"] = hostaddr
    return connect_kwargs


def _libpq_probe_outcome(
    *,
    host: str,
    port: str | int,
    user: str,
    password: str | None,
    dbname: str,
    hostaddr: str | None,
) -> str:
    """Classify a short libpq probe as reachable, unreachable, or unconfirmed."""
    psycopg_mod = _psycopg()
    logger.debug(
        "Probing PostgreSQL with libpq host=%s port=%s hostaddr=%s dbname=%s user=%s",
        host,
        port,
        hostaddr,
        dbname,
        user,
    )
    try:
        conn = psycopg_mod.connect(
            **_libpq_connect_kwargs(
                host=host,
                port=port,
                user=user,
                password=password,
                dbname=dbname,
                hostaddr=hostaddr,
            )
        )
    except psycopg_mod.Error as exc:
        outcome = _probe_error_outcome(exc)
        logger.debug("PostgreSQL libpq probe outcome for %s:%s is %s", host, port, outcome)
        return outcome
    conn.close()
    logger.debug("PostgreSQL libpq probe connected to %s:%s", host, port)
    return "reachable"


def _libpq_available(
    *,
    host: str,
    port: str | int,
    user: str,
    password: str | None,
    dbname: str,
    hostaddr: str | None,
) -> bool:
    """Return whether cleanup should still try a janitor connection."""
    outcome = _libpq_probe_outcome(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        hostaddr=hostaddr,
    )
    available = outcome != "unreachable"
    logger.debug("PostgreSQL libpq probe result for %s:%s is %s", host, port, available)
    return available


def _libpq_confirmed_reachable(
    *,
    host: str,
    port: str | int,
    user: str,
    password: str | None,
    dbname: str,
    hostaddr: str | None,
) -> bool:
    """Return whether a short libpq probe confirmed that PostgreSQL answered."""
    outcome = _libpq_probe_outcome(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        hostaddr=hostaddr,
    )
    confirmed = outcome == "reachable"
    logger.debug("PostgreSQL libpq confirmed reachable=%s for %s:%s", confirmed, host, port)
    return confirmed


def _executor_running_state(executor: object | None) -> bool | None:
    """Return True if running, False if stopped, or None if the status is unknown."""
    if executor is None:
        return None
    state_method = getattr(type(executor), "running_state", None)
    if callable(state_method):
        try:
            state = state_method(executor)
        except OSError:
            logger.exception("PostgreSQL executor running_state() probe failed")
            return None
        logger.debug("PostgreSQL executor running_state() probe result is %s", state)
        if state is True or state is False or state is None:
            return state
        return None
    running = getattr(executor, "running", None)
    if not callable(running):
        return None
    try:
        available = bool(running())
    except OSError:
        logger.exception("PostgreSQL executor running() probe failed; falling back to libpq")
        return None
    logger.debug("PostgreSQL executor running() probe result is %s", available)
    return available


def _postgres_available(
    host: str,
    port: str | int,
    executor: object | None = None,
    *,
    user: str = "postgres",
    password: str | None = None,
    dbname: str = "postgres",
    hostaddr: str | None = None,
) -> bool:
    """Return whether the session server can still accept a janitor connection."""
    if executor is not None:
        state = _executor_running_state(executor)
        if state is True:
            return True
        if state is False:
            return False
        logger.debug("PostgreSQL executor status is unknown; falling back to libpq")
    return _libpq_available(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        hostaddr=hostaddr,
    )


def _postgres_confirmed_reachable(
    host: str,
    port: str | int,
    executor: object | None = None,
    *,
    user: str = "postgres",
    password: str | None = None,
    dbname: str = "postgres",
    hostaddr: str | None = None,
) -> bool:
    """Return whether teardown confirmed that PostgreSQL answered."""
    if executor is not None:
        state = _executor_running_state(executor)
        if state is True:
            return True
        if state is False:
            return False
        logger.debug("PostgreSQL executor status is unknown; confirming with libpq")
    return _libpq_confirmed_reachable(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        hostaddr=hostaddr,
    )


def _probe_kwargs(noop_exec: NoopExecutor, hostaddr: str | None) -> dict[str, Any]:
    """Return the libpq probe arguments for one noproc executor."""
    return {
        "user": noop_exec.user,
        "password": noop_exec.password,
        "dbname": noop_exec.maintenance_dbname,
        "hostaddr": hostaddr,
    }


def _executor_reported_stopped(executor: object | None) -> bool:
    """Return True only when the executor confirmed that PostgreSQL stopped."""
    stopped = _executor_running_state(executor) is False
    logger.debug("PostgreSQL executor reported stopped=%s during cleanup", stopped)
    return stopped


def _available_for_cleanup(
    noop_exec: NoopExecutor,
    executor: object | None,
    hostaddr: str | None,
) -> bool:
    """Return whether teardown should still attempt to drop the template database."""
    probe_kwargs = _probe_kwargs(noop_exec, hostaddr)
    if _postgres_available(str(noop_exec.host), noop_exec.port, executor, **probe_kwargs):
        return True
    if _executor_reported_stopped(executor):
        return False
    for attempt in range(2, _STANDALONE_PROBE_ATTEMPTS + 1):
        logger.debug(
            "Retrying PostgreSQL availability probe %s/%s for %s:%s",
            attempt,
            _STANDALONE_PROBE_ATTEMPTS,
            noop_exec.host,
            noop_exec.port,
        )
        time.sleep(_STANDALONE_PROBE_DELAY_SECONDS)
        if _postgres_available(str(noop_exec.host), noop_exec.port, executor, **probe_kwargs):
            return True
    return False


def _same_endpoint(executor: object, host: str, port: str | int) -> bool:
    """Return whether an executor describes the resolved noproc endpoint."""
    executor_host = getattr(executor, "host", None)
    executor_port = getattr(executor, "port", None)
    if executor_host is None or executor_port is None:
        return False
    return str(executor_host) == str(host) and int(executor_port) == int(port)


def _teardown_executor(
    depends_on: str | None,
    base: object | None,
    noop_exec: NoopExecutor,
    hostaddr: str | None,
) -> object | None:
    """Choose the executor used to decide whether template cleanup can run."""
    if not depends_on or base is None:
        return noop_exec
    unresolved_service = hostaddr is None and bool(os.environ.get("PGSERVICE"))
    if hostaddr or unresolved_service:
        logger.debug(
            "Captured hostaddr is %r; probing the effective address instead of the depended-on executor",
            hostaddr,
        )
        return None
    if _same_endpoint(base, str(noop_exec.host), noop_exec.port):
        logger.debug("Using depended-on executor %s:%s for teardown checks", noop_exec.host, noop_exec.port)
        return base
    logger.debug(
        "Depended-on executor %s:%s differs from resolved endpoint %s:%s; probing the resolved server",
        getattr(base, "host", None),
        getattr(base, "port", None),
        noop_exec.host,
        noop_exec.port,
    )
    return None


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


def _adopt_connected_host(janitor: DatabaseJanitor, noop_exec: NoopExecutor) -> None:
    """Replace a host list with the single host libpq selected during setup."""
    connected_host = getattr(janitor, "connected_host", None)
    if not isinstance(connected_host, str) or not connected_host or "," in connected_host:
        logger.debug("Janitor has no single connected host to freeze; keeping %r", janitor.host)
        return
    logger.debug("Freezing host %r from the noproc setup connection", connected_host)
    janitor.host = connected_host
    noop_exec.host = connected_host


def _adopt_connected_port(janitor: DatabaseJanitor, noop_exec: NoopExecutor) -> None:
    """Keep later connections on the port libpq selected during setup."""
    connected_port = getattr(janitor, "connected_port", None)
    if not isinstance(connected_port, int):
        logger.debug("Janitor has no connected port to freeze; keeping %r", janitor.port)
        return
    logger.debug("Freezing port %s from the noproc setup connection", connected_port)
    janitor.port = connected_port
    noop_exec.port = connected_port


def _adopt_connected_hostaddr(
    janitor: DatabaseJanitor,
    noop_exec: NoopExecutor,
    hostaddr: str | None,
) -> str | None:
    """Freeze the address libpq used when setup could not resolve PGSERVICE."""
    if hostaddr is not None:
        return hostaddr
    resolved = getattr(janitor, "connected_hostaddr", None)
    if not isinstance(resolved, str):
        logger.debug(
            "Janitor has no connected hostaddr to freeze; keeping host %r and port %r",
            janitor.host,
            janitor.port,
        )
        return hostaddr
    _adopt_connected_host(janitor, noop_exec)
    _adopt_connected_port(janitor, noop_exec)
    current_host = str(getattr(janitor, "host", "") or "")
    if "," in current_host:
        logger.debug(
            "Not freezing hostaddr %r against host list %r; leaving address selection to libpq",
            resolved,
            current_host,
        )
        return None
    logger.debug("Freezing hostaddr %r from the noproc setup connection", resolved)
    janitor.hostaddr = resolved
    noop_exec.hostaddr = resolved
    return resolved


def _hostaddr_for_noproc(connection: _NoprocConnection) -> str | None:
    """Reuse a depended-on fixture's captured hostaddr when the endpoint is unchanged."""
    base = connection.base
    base_hostaddr = getattr(base, "hostaddr", None)
    if (
        base is not None
        and isinstance(base_hostaddr, str)
        and str(getattr(base, "host", "")) == str(connection.host)
        and int(getattr(base, "port", -1)) == int(connection.port)
    ):
        logger.debug("Inherited captured hostaddr %r from depended-on fixture", base_hostaddr)
        return base_hostaddr
    return _captured_hostaddr()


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
    hostaddr: str | None,
) -> None:
    """Drop the template database when the session server is still reachable."""
    if not _available_for_cleanup(noop_exec, executor, hostaddr):
        logger.warning(
            "Skipping template database drop because PostgreSQL is not available (%s:%s)",
            noop_exec.host,
            noop_exec.port,
        )
        return
    try:
        janitor.drop()
    except TimeoutError:
        if _postgres_confirmed_reachable(
            str(noop_exec.host),
            noop_exec.port,
            executor,
            **_probe_kwargs(noop_exec, hostaddr),
        ):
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
    hostaddr = _hostaddr_for_noproc(connection)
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
        hostaddr=hostaddr,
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
        hostaddr=hostaddr,
    )
    setup_failed = False
    template_created = False
    try:
        if config.drop_test_database:
            janitor.drop()
            hostaddr = _adopt_connected_hostaddr(janitor, noop_exec, hostaddr)
        janitor.init()
        hostaddr = _adopt_connected_hostaddr(janitor, noop_exec, hostaddr)
        template_created = True
        for load_element in pg_load:
            janitor.load(load_element)
        yield noop_exec
    except BaseException:
        setup_failed = True
        raise
    finally:
        # Session teardown can run after the depended-on postmaster has
        # already exited. drop() would then retry connection failures for
        # the full connection timeout and fail the last test.
        if template_created:
            try:
                teardown_executor = _teardown_executor(depends_on, connection.base, noop_exec, hostaddr)
                _drop_template_if_available(janitor, noop_exec, teardown_executor, hostaddr)
            except Exception:
                if not setup_failed:
                    raise
                logger.exception("Template cleanup failed while another error was already propagating")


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
