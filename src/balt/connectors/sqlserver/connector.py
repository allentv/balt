"""SQL Server source connector: fixed-schema, window-bounded streams over pytds.

SQL Server speaks TDS, so the driver is python-tds (``pytds``) — loaded
lazily on first extract via the ``sqlserver`` extra
(``pip install "balt-etl[sqlserver]"``); the rest of balt never needs it.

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
from datetime import UTC
from typing import Any
from urllib.parse import parse_qsl, unquote, urlparse

import pyarrow as pa

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["SqlServerConnector", "SqlServerStream"]

_DSN_ENV = "BALT_SQLSERVER_DSN"
_DSN_SCHEME = "sqlserver"
_DEFAULT_PORT = 1433
_BATCH_ROWS = 10_000
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# TDS error numbers: 207 invalid column name, 208 invalid object name.
_MISSING_OBJECT_ERRORS = (207, 208)
_TLS_PARAMS = frozenset({"cafile", "validate_host", "enc_login_only"})
_FALSE_VALUES = frozenset({"0", "false", "no", "off"})


def _driver() -> Any:
    """Import pytds on first use; a missing extra names the install target."""
    try:
        import pytds
    except ImportError as exc:
        raise ImportError(
            "the sqlserver connector requires python-tds; install it with "
            'pip install "balt-etl[sqlserver]"'
        ) from exc
    return pytds


@dataclass(frozen=True, slots=True)
class SqlServerStream:
    """Binds a declared stream schema to a source relation and window column."""

    spec: StreamSpec
    relation: str
    time_column: str


@dataclass(frozen=True, slots=True)
class _Target:
    """The DSN decomposed into pytds.connect keyword arguments."""

    host: str
    port: int
    user: str | None
    password: str | None
    database: str | None
    cafile: str | None
    validate_host: bool
    enc_login_only: bool


def _flag(value: str) -> bool:
    return value.strip().lower() not in _FALSE_VALUES


def _parse_dsn(dsn: str) -> _Target:
    """Parse ``sqlserver://user:password@host[:port][/database][?options]``."""
    parsed = urlparse(dsn)
    if parsed.scheme != _DSN_SCHEME or not parsed.hostname:
        raise ValueError(
            f"invalid SQL Server DSN {dsn!r}: expected "
            f"{_DSN_SCHEME}://user:password@host[:port][/database]"
        )
    options: dict[str, Any] = {"cafile": None, "validate_host": True, "enc_login_only": False}
    for key, value in parse_qsl(parsed.query):
        if key == "cafile":
            options["cafile"] = value
        elif key in _TLS_PARAMS:
            options[key] = _flag(value)
        else:
            raise ValueError(
                f"invalid SQL Server DSN: unknown option {key!r}; "
                f"supported options: {sorted(_TLS_PARAMS)}"
            )
    path = parsed.path[1:] if parsed.path.startswith("/") else parsed.path
    return _Target(
        host=parsed.hostname,
        port=parsed.port if parsed.port is not None else _DEFAULT_PORT,
        user=unquote(parsed.username) if parsed.username is not None else None,
        password=unquote(parsed.password) if parsed.password is not None else None,
        database=unquote(path) if path else None,
        **options,
    )


def _quote(identifier: str) -> str:
    """Bracket-quote one identifier, doubling embedded ``]`` per T-SQL rules."""
    return "[" + identifier.replace("]", "]]") + "]"


def _relation(relation: str) -> str:
    parts = relation.split(".")
    if len(parts) > 3 or any(_IDENTIFIER.fullmatch(part) is None for part in parts):
        raise ValueError(
            f"invalid SQL Server table id {relation!r}: expected table, schema.table, "
            "or database.schema.table with [A-Za-z_][A-Za-z0-9_]* parts"
        )
    return ".".join(_quote(part) for part in parts)


class SqlServerConnector:
    """Extract window-bounded streams from SQL Server tables.

    Each stream is one relation plus one timestamp column; the caller declares
    the ``StreamSpec`` explicitly (fixed schemas are never introspected from
    the source). The DSN comes from the constructor, falling back to the
    ``BALT_SQLSERVER_DSN`` environment variable.
    """

    name = "sqlserver"

    def __init__(self, dsn: str | None = None, *, streams: tuple[SqlServerStream, ...]) -> None:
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
            raise ValueError(
                f"no SQL Server DSN: pass dsn=... to the constructor or set {_DSN_ENV}"
            )
        pytds = _driver()
        spec = definition.spec
        query = _query(definition, spec)
        target = _parse_dsn(dsn)

        try:
            connection = pytds.connect(
                dsn=target.host,
                port=target.port,
                user=target.user,
                password=target.password,
                database=target.database,
                as_dict=True,
                use_tz=UTC,
                autocommit=True,
                cafile=target.cafile,
                validate_host=target.validate_host,
                enc_login_only=target.enc_login_only,
            )
        except (pytds.Error, OSError) as exc:
            raise ConnectionError(f"sqlserver connection failed: {exc}") from exc

        try:
            cursor = connection.cursor()
            cursor.execute(query, (window.start, window.end))
        except pytds.ProgrammingError as exc:
            connection.close()
            if exc.number in _MISSING_OBJECT_ERRORS:
                raise _missing_column(definition, exc) from exc
            raise
        except BaseException:
            connection.close()
            raise
        return _batches(connection, cursor, spec)

    def _resolve(self, stream: str) -> SqlServerStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _missing_column(definition: SqlServerStream, exc: Any) -> ValueError:
    return ValueError(
        f"stream {definition.spec.name!r}: relation {definition.relation!r} is missing a "
        f"declared column (dropped or renamed?): {exc.text}"
    )


def _query(definition: SqlServerStream, spec: StreamSpec) -> str:
    """Compose the extraction query: spec-driven projection, parameterized window."""
    projection = ", ".join(_quote(column) for column in spec.schema.names)
    relation = _relation(definition.relation)
    time_column = _quote(definition.time_column)
    tie_breaker = spec.schema.names[0] if spec.schema.names else definition.time_column
    order_columns = spec.primary_key or (definition.time_column, tie_breaker)
    order_by = ", ".join(dict.fromkeys(_quote(column) for column in order_columns))
    return (
        f"SELECT {projection} FROM {relation} "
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
