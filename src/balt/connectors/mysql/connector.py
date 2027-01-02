"""MySQL source connector: fixed-schema, window-bounded streams over PyMySQL.

MySQL speaks its own wire protocol, so the driver is PyMySQL — loaded lazily
on first extract via the ``mysql`` extra (``pip install "balt-etl[mysql]"``);
the rest of balt never needs it.

Projection and schema-drift rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability: the query selects exactly the
columns declared by ``StreamSpec.schema`` (never ``SELECT *``), source
columns that are not declared are never read, and a declared column missing
from the source raises instead of being NULL-substituted.
"""

import logging
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

import pyarrow as pa

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["MySQLConnector", "MySQLStream"]

_DSN_ENV = "BALT_MYSQL_DSN"
_BATCH_ROWS = 10_000
_DEFAULT_PORT = 3306
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
# ER_BAD_FIELD_ERROR (unknown column; pymysql's unmapped fallback raises it
# as OperationalError) and ER_NO_SUCH_TABLE (missing relation; mapped to
# ProgrammingError) — both surface on execute, before any row is fetched.
_MISSING_OBJECT_ERRNOS = frozenset({1054, 1146})


def _driver() -> Any:
    """Import pymysql on first use; a missing extra names the install target."""
    try:
        import pymysql
    except ImportError as exc:
        raise ImportError(
            "the mysql connector requires pymysql; install it with "
            'pip install "balt-etl[mysql]"'
        ) from exc
    return pymysql


@dataclass(frozen=True, slots=True)
class MySQLStream:
    """Binds a declared stream schema to a source relation and window column."""

    spec: StreamSpec
    relation: str
    time_column: str


class MySQLConnector:
    """Extract window-bounded streams from MySQL tables.

    Each stream is one relation plus one timestamp column; the caller declares
    the ``StreamSpec`` explicitly (fixed schemas are never introspected from
    the source). The DSN comes from the constructor, falling back to the
    ``BALT_MYSQL_DSN`` environment variable.
    """

    name = "mysql"

    def __init__(self, dsn: str | None = None, *, streams: tuple[MySQLStream, ...]) -> None:
        self._dsn = dsn
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        dsn = self._dsn if self._dsn is not None else os.environ.get(_DSN_ENV)
        if not dsn:
            raise ValueError(f"no mysql DSN: pass dsn=... to the constructor or set {_DSN_ENV}")
        pymysql = _driver()
        spec = definition.spec
        query = _query(definition, spec)
        connect_kwargs = _connect_kwargs(pymysql, dsn)

        try:
            connection = pymysql.connect(**connect_kwargs)
        except pymysql.MySQLError as exc:
            raise ConnectionError(f"mysql connection failed: {exc}") from exc

        try:
            # pymysql's default cursor buffers the whole result client-side
            # (its SSCursor is experimental); fetchmany rounds still bound the
            # Arrow-side memory, and the connection closes in _batches' finally.
            cursor = connection.cursor()
            cursor.execute(query, (window.start, window.end))
        except pymysql.MySQLError as exc:
            connection.close()
            if exc.args and exc.args[0] in _MISSING_OBJECT_ERRNOS:
                raise _missing_column(definition, exc) from exc
            raise
        except BaseException:
            connection.close()
            raise
        return _batches(connection, cursor, spec)

    def _resolve(self, stream: str) -> MySQLStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _connect_kwargs(pymysql: Any, dsn: str) -> dict[str, Any]:
    """Parse ``mysql://user:password@host[:port][/database][?ssl=true]``."""
    parsed = urlparse(dsn)
    if parsed.scheme != "mysql" or not parsed.hostname:
        raise ValueError(
            f"invalid mysql DSN {dsn!r}: expected "
            "mysql://user:password@host[:port][/database]"
        )
    kwargs: dict[str, Any] = {
        "host": parsed.hostname,
        "port": parsed.port or _DEFAULT_PORT,
        "cursorclass": pymysql.cursors.DictCursor,
    }
    if parsed.username is not None:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password is not None:
        kwargs["password"] = unquote(parsed.password)
    database = parsed.path.lstrip("/")
    if database:
        kwargs["database"] = unquote(database)
    if parse_qs(parsed.query).get("ssl", [""])[0].lower() == "true":
        # pymysql's ssl accepts an ssl.SSLContext (recommended; the dict of
        # mysql_ssl_set() arguments is deprecated): a default context requires
        # TLS and verifies the server against the system CA store.
        import ssl

        kwargs["ssl"] = ssl.create_default_context()
    return kwargs


def _missing_column(definition: MySQLStream, exc: Exception) -> ValueError:
    return ValueError(
        f"stream {definition.spec.name!r}: relation {definition.relation!r} is missing a "
        f"declared column (dropped or renamed?): {exc}"
    )


def _table_id(table: str) -> str:
    """Backtick-quote each part of ``db.table``, validating identifiers."""
    parts = table.split(".")
    if len(parts) != 2 or not all(_IDENTIFIER.match(part) for part in parts):
        raise ValueError(
            f"invalid MySQL table id {table!r}: expected db.table "
            "with names matching [A-Za-z_][A-Za-z0-9_]*"
        )
    return ".".join(f"`{part}`" for part in parts)


def _quote(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def _query(definition: MySQLStream, spec: StreamSpec) -> str:
    """Compose the extraction query: spec-driven projection, parameterized window."""
    projection = ", ".join(_quote(column) for column in spec.schema.names)
    time_column = _quote(definition.time_column)
    tie_breaker = spec.schema.names[0] if spec.schema.names else definition.time_column
    order_columns = spec.primary_key or (definition.time_column, tie_breaker)
    order_by = ", ".join(_quote(column) for column in dict.fromkeys(order_columns))
    return (
        f"SELECT {projection} FROM {_table_id(definition.relation)} "
        f"WHERE {time_column} >= %s AND {time_column} < %s "
        f"ORDER BY {order_by}"
    )


def _batches(connection: Any, cursor: Any, spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    try:
        while True:
            rows = cursor.fetchmany(_BATCH_ROWS)
            if not rows:
                return
            yield pa.RecordBatch.from_pylist(rows, schema=spec.schema)
    finally:
        cursor.close()
        connection.close()
