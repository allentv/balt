"""Iceberg source connector: fixed-schema, window-bounded streams from Iceberg tables.

Works against any Iceberg catalog hosting — REST catalogs (Amazon S3
Tables, AWS Glue, Lakekeeper, Apache Polaris) and SQL catalogs — via the
optional ``iceberg`` extra (``pip install "balt-etl[iceberg]"``); pyiceberg
is imported lazily so the rest of balt never loads it (ADR 0003).

Projection and schema-drift rules follow SPEC.md section 2 and the
``stream-schema-projection`` capability: the scan projects exactly the
columns declared by ``StreamSpec.schema`` (never ``*``), undeclared table
columns are never read, and a declared column missing from the table
raises before the scan — never NULL-filled.
"""

import logging
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa

from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["IcebergConnector", "IcebergStream"]

_CATALOG_ENV = "BALT_ICEBERG_CATALOG"
_BATCH_ROWS = 10_000
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_NAMED_EXTRA = (
    "the iceberg connector requires pyiceberg; install it with "
    'pip install "balt-etl[iceberg]"'
)


def _exceptions() -> Any:
    """Import pyiceberg's exception module; a missing extra names the install target."""
    try:
        from pyiceberg import exceptions
    except ImportError as exc:
        raise ImportError(_NAMED_EXTRA) from exc
    return exceptions


def _load_catalog(name: str, config: dict[str, str]) -> Any:
    """Thin seam over ``pyiceberg.catalog.load_catalog`` (tests patch this)."""
    try:
        from pyiceberg.catalog import load_catalog
    except ImportError as exc:
        raise ImportError(_NAMED_EXTRA) from exc
    return load_catalog(name, **config)


@dataclass(frozen=True, slots=True)
class IcebergStream:
    """Binds a declared stream schema to an Iceberg table and window column."""

    spec: StreamSpec
    table: str
    time_column: str


class IcebergConnector:
    """Extract window-bounded streams from Iceberg tables.

    Each stream is one table identifier plus one timestamp column; the
    caller declares the ``StreamSpec`` explicitly (fixed schemas are never
    introspected from the source). The catalog name comes from the
    constructor, falling back to ``BALT_ICEBERG_CATALOG``; catalog
    properties come from the constructor or pyiceberg's own
    ``PYICEBERG_CATALOG__*`` environment.
    """

    name = "iceberg"

    def __init__(
        self,
        catalog_name: str | None = None,
        catalog_config: dict[str, str] | None = None,
        *,
        streams: tuple[IcebergStream, ...],
    ) -> None:
        self._catalog_name = catalog_name
        self._catalog_config = catalog_config
        self._streams = streams
        self._by_name = {stream.spec.name: stream for stream in streams}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(stream.spec for stream in self._streams)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        spec = definition.spec
        catalog_name = (
            self._catalog_name
            if self._catalog_name is not None
            else os.environ.get(_CATALOG_ENV)
        )
        if not catalog_name:
            raise ValueError(
                f"no iceberg catalog: pass catalog_name=... to the constructor "
                f"or set {_CATALOG_ENV}"
            )
        _check_identifier(definition.table)

        # Resolve exception classes before any call so a failure inside the
        # try blocks below never has to import pyiceberg while unwinding.
        exceptions = _exceptions()
        missing_errors = (exceptions.NoSuchTableError, exceptions.NoSuchIdentifierError)
        request_errors = (exceptions.RESTError, exceptions.OAuthError)
        try:
            catalog = _load_catalog(catalog_name, self._catalog_config or {})
            table = catalog.load_table(definition.table)
        except missing_errors as exc:
            raise _missing_table(definition, exc) from exc
        except request_errors as exc:
            raise ConnectionError(f"iceberg catalog request failed: {exc}") from exc

        # Drift rule 5 before any scan: every declared column must exist.
        source_names = {field.name for field in table.schema().fields}
        missing = [column for column in spec.schema.names if column not in source_names]
        if missing:
            raise _missing_column(definition, missing)

        try:
            arrow_table = table.scan(
                row_filter=_window_filter(definition, window),
                selected_fields=tuple(spec.schema.names),
            ).to_arrow()
        except request_errors as exc:
            raise ConnectionError(f"iceberg scan failed: {exc}") from exc
        return _batches(definition, arrow_table, spec)

    def _resolve(self, stream: str) -> IcebergStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None


def _check_identifier(table: str) -> None:
    """Reject identifiers that are not 1–3 dot-separated identifier-safe parts."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 3 or not all(_IDENTIFIER.match(part) for part in parts):
        raise ValueError(
            f"invalid Iceberg table id {table!r}: expected [namespace.]table "
            "with parts matching [A-Za-z_][A-Za-z0-9_]*"
        )


def _missing_table(definition: IcebergStream, exc: Exception) -> ValueError:
    return ValueError(
        f"stream {definition.spec.name!r}: table {definition.table!r} not found: {exc}"
    )


def _missing_column(definition: IcebergStream, columns: list[str]) -> ValueError:
    return ValueError(
        f"stream {definition.spec.name!r}: table {definition.table!r} is missing "
        f"declared column(s) {columns} (dropped or renamed?)"
    )


def _window_filter(definition: IcebergStream, window: ExtractWindow) -> Any:
    """Half-open ``[start, end)`` filter as an Iceberg boolean expression."""
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan, Reference, literal

    column = Reference(definition.time_column)
    return And(
        GreaterThanOrEqual(term=column, value=literal(window.start)),
        LessThan(term=column, value=literal(window.end)),
    )


def _batches(
    definition: IcebergStream, arrow_table: pa.Table, spec: StreamSpec
) -> Iterator[pa.RecordBatch]:
    rows = arrow_table.to_pylist()
    _normalize(rows, spec)
    table = pa.Table.from_pylist(rows, schema=spec.schema)
    order = _order_columns(definition, spec)
    if order:
        # Iceberg scans have no ORDER BY; sorting here makes reruns identical.
        table = table.sort_by([(column, "ascending") for column in order])
    yield from table.to_batches(max_chunksize=_BATCH_ROWS)


def _order_columns(definition: IcebergStream, spec: StreamSpec) -> list[str]:
    """The house order rule, restricted to columns the projection carries."""
    names = set(spec.schema.names)
    candidates = spec.primary_key or (definition.time_column, spec.schema.names[0])
    return list(dict.fromkeys(column for column in candidates if column in names))


def _normalize(rows: list[dict[str, Any]], spec: StreamSpec) -> None:
    """UTC-anchor naive datetimes from Iceberg's tz-less timestamp columns.

    Iceberg stores timestamp values as UTC wall-clock micros regardless of
    the column's declared timezone, so attaching UTC here is lossless.
    """
    tz_fields = {
        field.name
        for field in spec.schema
        if pa.types.is_timestamp(field.type) and field.type.tz is not None
    }
    if not tz_fields or not rows:
        return
    for row in rows:
        for name in tz_fields:
            value = row.get(name)
            if isinstance(value, datetime) and value.tzinfo is None:
                row[name] = value.replace(tzinfo=UTC)
