"""Redshift source connector: fixed-schema, window-bounded streams over psycopg 3.

Redshift speaks the PostgreSQL wire protocol, so the driver is psycopg —
loaded lazily on first extract via the ``redshift`` extra
(``pip install "balt-etl[redshift]"``); the rest of balt never needs it.

Projection and schema-drift rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability: the query selects exactly the
columns declared by ``StreamSpec.schema`` (never ``SELECT *``), source
columns that are not declared are never read, and a declared column missing
from the source raises instead of being NULL-substituted.
"""

import logging
import os
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import pyarrow as pa

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["RedshiftConnector", "RedshiftStream"]

_DSN_ENV = "BALT_REDSHIFT_DSN"
_BATCH_ROWS = 10_000


def _driver() -> Any:
    """Import psycopg on first use; a missing extra names the install target."""
    try:
        import psycopg
    except ImportError as exc:
        raise ImportError(
            "the redshift connector requires psycopg; install it with "
            'pip install "balt-etl[redshift]"'
        ) from exc
    return psycopg


@dataclass(frozen=True, slots=True)
class RedshiftStream:
    """Binds a declared stream schema to a source relation and window column."""

    spec: StreamSpec
    relation: str
    time_column: str


class RedshiftConnector:
    """Extract window-bounded streams from Redshift tables.

    Each stream is one relation plus one timestamp column; the caller declares
    the ``StreamSpec`` explicitly (fixed schemas are never introspected from
    the source). The DSN comes from the constructor, falling back to the
    ``BALT_REDSHIFT_DSN`` environment variable.
    """

    name = "redshift"

    def __init__(self, dsn: str | None = None, *, streams: tuple[RedshiftStream, ...]) -> None:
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
            raise ValueError(f"no redshift DSN: pass dsn=... to the constructor or set {_DSN_ENV}")
        psycopg = _driver()
        spec = definition.spec
        query = _query(psycopg, definition, spec)

        try:
            connection = psycopg.connect(dsn)
        except psycopg.Error as exc:
            raise ConnectionError(f"redshift connection failed: {exc}") from exc
        connection.row_factory = psycopg.rows.dict_row

        try:
            # A named cursor is server-side: rows stream from the server in
            # fetchmany rounds instead of materializing the whole result set.
            cursor = connection.cursor(name=f"balt_{spec.name}")
            cursor.execute(query, (window.start, window.end))
        except psycopg.errors.UndefinedColumn as exc:
            connection.close()
            raise _missing_column(definition, exc) from exc
        except psycopg.errors.UndefinedTable as exc:
            connection.close()
            raise _missing_column(definition, exc) from exc
        except BaseException:
            connection.close()
            raise
        return _batches(connection, cursor, spec)

    def _resolve(self, stream: str) -> RedshiftStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _missing_column(definition: RedshiftStream, exc: Exception) -> ValueError:
    return ValueError(
        f"stream {definition.spec.name!r}: relation {definition.relation!r} is missing a "
        f"declared column (dropped or renamed?): {exc}"
    )


def _query(psycopg: Any, definition: RedshiftStream, spec: StreamSpec) -> Any:
    """Compose the extraction query: spec-driven projection, parameterized window."""
    sql = psycopg.sql
    projection = sql.SQL(", ").join(sql.Identifier(column) for column in spec.schema.names)
    relation = sql.Identifier(*definition.relation.split("."))
    time_column = sql.Identifier(definition.time_column)
    tie_breaker = spec.schema.names[0] if spec.schema.names else definition.time_column
    order_columns = spec.primary_key or (definition.time_column, tie_breaker)
    order_by = sql.SQL(", ").join(
        sql.Identifier(column) for column in dict.fromkeys(order_columns)
    )
    return sql.SQL(
        "SELECT {projection} FROM {relation} "
        "WHERE {time_column} >= %s AND {time_column} < %s "
        "ORDER BY {order_by}"
    ).format(
        projection=projection,
        relation=relation,
        time_column=time_column,
        order_by=order_by,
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
