"""Loader helper functions.

psycopg is imported inside the loaders. Importing it here would load libpq while
pytest loads the plugin and abort unrelated runs when libpq is missing.
"""

import importlib
import re
from collections.abc import Callable
from functools import partial
from pathlib import Path
from types import ModuleType
from typing import Any, LiteralString, cast

aiofiles: ModuleType | None
try:
    import aiofiles
except ImportError:
    aiofiles = None


def sql(sql_filename: Path, **kwargs: Any) -> None:
    """Database loader for sql files."""
    import psycopg  # isort: skip

    with psycopg.connect(**kwargs) as db_connection:
        with open(sql_filename) as _fd:
            with db_connection.cursor() as cur:
                # psycopg types the query as LiteralString; SQL read from a file is a plain str
                cur.execute(cast(LiteralString, _fd.read()))
        db_connection.commit()


async def sql_async(sql_filename: Path, **kwargs: Any) -> None:
    """Async database loader for sql files.

    Requires the optional ``async`` extra: ``pip install pytest-postgresql[async]``.
    """
    if aiofiles is None:
        raise ImportError(
            "aiofiles is required for async SQL loading. Install it with: pip install pytest-postgresql[async]"
        )

    import psycopg  # isort: skip

    async with await psycopg.AsyncConnection.connect(**kwargs) as db_connection:
        async with db_connection.cursor() as cur:
            async with aiofiles.open(sql_filename, "r") as _fd:
                await cur.execute(await _fd.read())
        await db_connection.commit()


def build_loader(
    load: Callable | str | Path,
    *,
    sql_loader: Callable[..., Any] = sql,
) -> Callable:
    """Build a loader callable."""
    if isinstance(load, Path):
        return partial(sql_loader, load)
    elif isinstance(load, str):
        loader_parts = re.split("[.:]", load)
        import_path = ".".join(loader_parts[:-1])
        loader_name = loader_parts[-1]
        _temp_import = importlib.import_module(import_path)
        _loader: Callable = getattr(_temp_import, loader_name)
        return _loader
    else:
        return load
