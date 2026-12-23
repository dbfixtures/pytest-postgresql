"""Plugin's configuration."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from _pytest._py.path import LocalPath

CREATE_STRATEGIES = ("wal_log", "file_copy", "clone")


def validate_create_strategy(create_strategy: str | None) -> str | None:
    """Validate the optional database cloning strategy."""
    if create_strategy is not None and create_strategy not in CREATE_STRATEGIES:
        raise ValueError(
            f"Invalid PostgreSQL create_strategy {create_strategy!r}; "
            f"expected one of {', '.join(CREATE_STRATEGIES)} or None"
        )
    return create_strategy


@dataclass(frozen=True)
class PostgreSQLConfig:
    """PostgreSQL Config."""

    exec: str
    host: str
    port: str | None
    port_search_count: int
    user: str
    password: str | None
    options: str
    startparams: str
    unixsocketdir: str
    dbname: str
    maintenance_dbname: str
    load: list[Path | str]
    load_autocommit: bool
    postgres_options: str
    drop_test_database: bool
    create_strategy: str | None = None


def get_config(request: pytest.FixtureRequest) -> PostgreSQLConfig:
    """Return a PostgreSQLConfig instance with configuration options."""

    def get_postgresql_option(option: str) -> Any:
        name = "postgresql_" + option
        return request.config.getoption(name) or request.config.getini(name)

    load_paths: list[Path | str] = detect_paths(get_postgresql_option("load"))
    try:
        create_strategy = validate_create_strategy(get_postgresql_option("create_strategy"))
    except ValueError as exc:
        raise pytest.UsageError(str(exc)) from exc

    cfg = PostgreSQLConfig(
        exec=get_postgresql_option("exec"),
        host=get_postgresql_option("host"),
        port=get_postgresql_option("port"),
        # Parse as int, because if it's defined in an INI file then it'll always be a string
        port_search_count=int(get_postgresql_option("port_search_count")),
        user=get_postgresql_option("user"),
        password=get_postgresql_option("password"),
        options=get_postgresql_option("options"),
        startparams=get_postgresql_option("startparams"),
        unixsocketdir=get_postgresql_option("unixsocketdir"),
        dbname=get_postgresql_option("dbname"),
        maintenance_dbname=get_postgresql_option("maintenance_dbname"),
        load=load_paths,
        load_autocommit=bool(get_postgresql_option("load_autocommit")),
        postgres_options=get_postgresql_option("postgres_options"),
        create_strategy=create_strategy,
        drop_test_database=request.config.getoption("postgresql_drop_test_database"),
    )
    return cfg


def detect_paths(load_paths: list[LocalPath | str]) -> list[Path | str]:
    """Convert path to sql files to Path instances."""
    converted_load_paths: list[Path | str] = []
    for path in load_paths:
        load_path = str(path) if isinstance(path, LocalPath) else path
        if load_path.endswith(".sql"):
            converted_load_paths.append(Path(load_path))
        else:
            converted_load_paths.append(load_path)
    return converted_load_paths
