"""ClickHouse source connector: fixed-schema, window-bounded streams over clickhouse-connect.

Requires the optional ``clickhouse`` extra (``pip install "balt-etl[clickhouse]"``);
the official driver is imported lazily on first extract — permitted locus and
rules in ``docs/adr/0003-cloud-sdks-in-connectors.md``.

Projection and schema-drift rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability: the query selects exactly the
columns declared by ``StreamSpec.schema`` (never ``SELECT *``), source
columns that are not declared are never read, and a declared column missing
from the source raises instead of being NULL-substituted.
"""

import logging
import re
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["ClickHouseConnector", "ClickHouseSettings", "ClickHouseStream"]

_DSN_ENV = "BALT_CLICKHOUSE_DSN"
_BATCH_ROWS = 10_000
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
# ClickHouse server codes meaning the relation or a declared column does not
# exist: 16 NO_SUCH_COLUMN_IN_TABLE, 47 UNKNOWN_IDENTIFIER (selecting a
# dropped column fails at query start), 60 UNKNOWN_TABLE — all surface while
# the first row is primed, before any batch is produced.
_MISSING_OBJECT_CODES = frozenset({16, 47, 60})
#: Sentinel marking a stream that yielded no rows during eager priming.
_EXHAUSTED = object()


def _driver() -> tuple[Any, Any]:
    """Import clickhouse-connect and its exceptions; a missing extra names the target."""
    try:
        import clickhouse_connect
        from clickhouse_connect.driver import exceptions
    except ImportError as exc:
        raise ImportError(
            "the clickhouse connector requires clickhouse-connect; install it with "
            'pip install "balt-etl[clickhouse]"'
        ) from exc
    return clickhouse_connect, exceptions


class ClickHouseSettings(BaseSettings):
    """Environment configuration for the ClickHouse connector, loaded from ``BALT_CLICKHOUSE_*``.

    ``ClickHouseSettings()`` reads the environment directly with no other
    arguments; the field description names its exact variable so IDEs surface
    the setting where operators configure integrations. An explicit ``dsn``
    constructor argument on ``ClickHouseConnector`` always wins over the
    environment. Credentials are never hardcoded — they live in the DSN.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_CLICKHOUSE_")

    dsn: str = Field(
        description=(
            "ClickHouse connection URL "
            "clickhouse://user:password@host[:port][/database] "
            "(environment variable: BALT_CLICKHOUSE_DSN)."
        )
    )


@dataclass(frozen=True, slots=True)
class ClickHouseStream:
    """Binds a declared stream schema to a source relation and window column.

    ``relation`` is ``table`` (the DSN's database applies) or ``db.table``.
    """

    spec: StreamSpec
    relation: str
    time_column: str


class ClickHouseConnector:
    """Extract window-bounded streams from ClickHouse tables.

    Each stream is one relation plus one timestamp column; the caller declares
    the ``StreamSpec`` explicitly (ClickHouse tables are caller-specific, so
    fixed schemas are never introspected from the source). The DSN comes from
    the constructor, falling back to the ``BALT_CLICKHOUSE_DSN`` environment
    variable.
    """

    name = "clickhouse"

    def __init__(self, dsn: str | None = None, *, streams: tuple[ClickHouseStream, ...]) -> None:
        self._dsn = dsn
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        spec = definition.spec
        # Error ordering per design: unknown stream, missing DSN, invalid DSN,
        # missing extra — all before any connection.
        dsn = self._dsn if self._dsn is not None else self._env_dsn()
        _validate_dsn(dsn)
        clickhouse_connect, exceptions = _driver()
        query = _query(definition, spec)
        parameters = {"window_start": window.start, "window_end": window.end}
        try:
            client = clickhouse_connect.get_client(dsn=dsn)
        except exceptions.Error as exc:
            raise ConnectionError(f"clickhouse connection failed: {exc}") from exc

        stack = ExitStack()
        try:
            stack.callback(client.close)
            stream_context = stack.enter_context(
                client.query_rows_stream(
                    query,
                    parameters=parameters,
                    settings={"max_block_size": _BATCH_ROWS},
                    query_tz="UTC",
                )
            )
            column_names = tuple(stream_context.source.column_names)
            # Prime eagerly: server errors (missing column, missing table)
            # surface from extract() itself, isomorphic to a driver raising at
            # execute(), and guarantee zero batches were produced.
            first_row = next(stream_context, _EXHAUSTED)
        except exceptions.DatabaseError as exc:
            stack.close()
            if exc.code in _MISSING_OBJECT_CODES:
                raise _missing_column(definition, exc) from exc
            raise
        except BaseException:
            stack.close()
            raise
        return _batches(stack, stream_context, column_names, first_row, spec)

    def _resolve(self, stream: str) -> ClickHouseStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _env_dsn(self) -> str:
        try:
            return ClickHouseSettings().dsn
        except ValidationError as exc:
            raise ValueError(
                f"no clickhouse DSN: pass dsn=... to the constructor or set {_DSN_ENV}"
            ) from exc


def _validate_dsn(dsn: str) -> None:
    """Validate scheme and hostname; the driver's own parser does the rest."""
    try:
        parsed = urlparse(dsn)
    except ValueError as exc:
        raise _invalid_dsn(dsn) from exc
    if parsed.scheme != "clickhouse" or not parsed.hostname:
        raise _invalid_dsn(dsn)


def _invalid_dsn(dsn: str) -> ValueError:
    return ValueError(
        f"invalid clickhouse DSN {dsn!r}: expected "
        f"clickhouse://user:password@host[:port][/database] (set or fix {_DSN_ENV})"
    )


def _missing_column(definition: ClickHouseStream, exc: Exception) -> ValueError:
    return ValueError(
        f"stream {definition.spec.name!r}: relation {definition.relation!r} is missing a "
        f"declared column (dropped or renamed?): {exc}"
    )


def _relation_id(relation: str) -> str:
    """Backtick-quote each part of ``[db.]table``, validating identifiers."""
    parts = relation.split(".")
    if not 1 <= len(parts) <= 2 or not all(_IDENTIFIER.match(part) for part in parts):
        raise ValueError(
            f"invalid ClickHouse relation id {relation!r}: expected [db.]table with "
            "names matching [A-Za-z_][A-Za-z0-9_]*"
        )
    return ".".join(f"`{part}`" for part in parts)


def _quote(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def _query(definition: ClickHouseStream, spec: StreamSpec) -> str:
    """Compose the extraction query: spec-driven projection, server-side bound window."""
    projection = ", ".join(_quote(column) for column in spec.schema.names)
    time_column = _quote(definition.time_column)
    tie_breaker = spec.schema.names[0] if spec.schema.names else definition.time_column
    order_columns = spec.primary_key or (definition.time_column, tie_breaker)
    order_by = ", ".join(_quote(column) for column in dict.fromkeys(order_columns))
    return (
        f"SELECT {projection} FROM {_relation_id(definition.relation)} "
        f"WHERE {time_column} >= {{window_start:DateTime64(6, 'UTC')}} "
        f"AND {time_column} < {{window_end:DateTime64(6, 'UTC')}} "
        f"ORDER BY {order_by}"
    )


def _batches(
    stack: ExitStack,
    stream_context: Any,
    column_names: tuple[str, ...],
    first_row: Any,
    spec: StreamSpec,
) -> Iterator[pa.RecordBatch]:
    try:
        # Rows stream lazily past the primed first row; buffering into exact
        # _BATCH_ROWS slices keeps batch boundaries deterministic even though
        # ClickHouse block sizes are not.
        pending: list[dict[str, Any]] = []
        if first_row is not _EXHAUSTED:
            pending.append(dict(zip(column_names, first_row, strict=True)))
        for row in stream_context:
            pending.append(dict(zip(column_names, row, strict=True)))
            if len(pending) == _BATCH_ROWS:
                yield pa.RecordBatch.from_pylist(pending, schema=spec.schema)
                pending = []
        if pending:
            yield pa.RecordBatch.from_pylist(pending, schema=spec.schema)
    finally:
        stack.close()
