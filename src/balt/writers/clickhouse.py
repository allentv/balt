"""ClickHouse writer: load one stream into a table over clickhouse-connect.

Requires the optional ``clickhouse`` extra (``pip install "balt-etl[clickhouse]"``);
the driver is imported lazily inside ``_client`` so importing ``balt.writers``
never needs it, and the DSN comes from arguments only (no environment reads,
no hardcoded credentials).

The table is created from ``spec.schema`` with the declared Arrow-to-ClickHouse
type map (never inferred from data): ``Int64``/``Bool``/``Float64``/``String``/
``Decimal(p, s)``/``Date``/``DateTime64(3, 'UTC')``; ``binary`` maps to
``String``, which stores bytes verbatim. The engine is ``ReplacingMergeTree``
**iff** ``write_mode == "merge"`` (plain ``MergeTree`` otherwise), ``ORDER BY``
is the ``spec.primary_key`` columns or ``tuple()`` when empty, and
``PARTITION BY`` is the first ``partition_by`` column. The partition key is
fixed at creation: a pre-existing table partitioned differently surfaces as an
error on ``DROP PARTITION``, which is the caller's setup mismatch to fix.

``write_mode`` maps onto native ClickHouse operations, each statement applying
atomically on its own. ``append`` inserts rows (unpartitioned appends stream
per Arrow batch; partitioned ones materialize first). ``overwrite_partition``
runs ``ALTER TABLE ... DELETE WHERE <predicate>`` with ``mutations_sync: 1``
for an explicit predicate, otherwise ``ALTER TABLE ... DROP PARTITION`` per
distinct partition value in the load, or ``TRUNCATE TABLE`` when
``partition_by`` is empty — every delete completes synchronously before the
first insert starts. ``merge`` inserts into the ``ReplacingMergeTree``, so
deduplication is **eventual**: duplicate keys may be visible to immediate
non-``FINAL`` reads until background merges converge to one row per key, and a
reader that needs the converged row immediately MUST query with ``FINAL``.
ClickHouse offers no cross-statement transaction on this path: delete-then-
insert is not atomic as a whole, so a failure between them leaves the affected
partitions cleared rather than partially written, and re-running the load
converges per SPEC 4.1 (the delete operations are idempotent). The empty-load
rules of SPEC 4.4 apply at statement granularity: an empty partitioned
overwrite without a predicate is a no-op, an explicit predicate still runs its
mutation, an unpartitioned overwrite still truncates, and empty ``append``/
``merge`` insert nothing.
"""

import logging
import re
from time import perf_counter
from typing import Any
from urllib.parse import urlparse

import pyarrow as pa

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, as_batch_reader, to_table

__all__ = ["write_clickhouse"]

logger = logging.getLogger(__name__)

_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _client(dsn: str) -> Any:
    """Import clickhouse-connect on first use; a missing extra names the install target."""
    try:
        import clickhouse_connect
    except ImportError as exc:
        raise ImportError(
            "the clickhouse writer requires clickhouse-connect; install it with "
            'pip install "balt-etl[clickhouse]"'
        ) from exc
    return clickhouse_connect.get_client(dsn=dsn)


def _dsn(dsn: str) -> str:
    """Validate the DSN by the connector's rule: ``clickhouse`` scheme and a host."""
    try:
        parsed = urlparse(dsn or "")
        hostname = parsed.hostname
    except ValueError as exc:
        raise _invalid_dsn(dsn) from exc
    if parsed.scheme != "clickhouse" or not hostname:
        raise _invalid_dsn(dsn)
    return dsn


def _invalid_dsn(dsn: Any) -> ValueError:
    return ValueError(
        f"invalid clickhouse dsn {dsn!r}: expected "
        "clickhouse://user:password@host[:port][/database]"
    )


def write_clickhouse(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    dsn: str,
    table: str,
    predicate: str | None = None,
) -> None:
    """Load one extracted stream into the ClickHouse table ``table`` (1-2 parts).

    ``predicate`` is a raw SQL boolean fragment (caller owns its literals) and
    is used only by ``overwrite_partition``; see the module docstring for the
    mode, empty-load, eventual-merge, and statement-atomicity contract.
    """
    started = perf_counter()
    _dsn(dsn)
    ident = _relation(table)
    client = _client(dsn)
    try:
        client.command(_create_table_sql(ident, spec))
        if spec.write_mode == "append" and not spec.partition_by:
            rows, batches = _append_streaming(client, ident, spec, result, table)
        else:
            data = to_table(spec, result)
            rows, batches = table_counts(data)
            _load_materialized(client, ident, spec, data, predicate)
        log_load_completed(logger, table, spec.write_mode, rows, batches, perf_counter() - started)
    finally:
        client.close()


def _append_streaming(
    client: Any, ident: str, spec: StreamSpec, result: ExtractResult, table: str
) -> tuple[int, int]:
    """Unpartitioned append: one ``insert_arrow`` per Arrow batch; return (rows, batches)."""
    columns = [field.name for field in spec.schema]
    reader = as_batch_reader(spec, result)
    rows = 0
    batches = 0
    try:
        for batch in reader:
            rows += batch.num_rows
            batches += 1
            logger.debug("load progress relation=%s batch=%d rows=%d", table, batches, rows)
            if batch.num_rows:
                # Project onto the declared columns: extra data columns are never written.
                client.insert_arrow(ident, batch.select(columns))
    finally:
        reader.close()
    return rows, batches


def _load_materialized(
    client: Any,
    ident: str,
    spec: StreamSpec,
    data: pa.Table,
    predicate: str | None,
) -> None:
    """Mode logic for every materialized load (to_table first)."""
    if spec.write_mode != "overwrite_partition":
        _insert(client, ident, data)
        return
    # overwrite_partition: delete first (SPEC 4.4 empty-load branches), then insert.
    if predicate is not None:
        client.command(
            f"ALTER TABLE {ident} DELETE WHERE {predicate}",
            settings={"mutations_sync": 1},
        )
    elif not spec.partition_by:
        client.command(f"TRUNCATE TABLE {ident}")
    elif data.num_rows:
        _drop_partitions(client, ident, spec, data)
    _insert(client, ident, data)


def _drop_partitions(client: Any, ident: str, spec: StreamSpec, data: pa.Table) -> None:
    """``DROP PARTITION`` per distinct value of the first partition column."""
    column = spec.partition_by[0]
    arrow_type = spec.schema.field(column).type
    for value in dict.fromkeys(data.column(column).to_pylist()):
        literal = _partition_literal(column, value, arrow_type)
        client.command(f"ALTER TABLE {ident} DROP PARTITION {literal}")


def _partition_literal(column: str, value: Any, arrow_type: pa.DataType) -> str:
    """Render a partition value as a ClickHouse literal per its declared type."""
    if pa.types.is_integer(arrow_type):
        return str(value)
    if pa.types.is_floating(arrow_type):
        return repr(value)
    if pa.types.is_boolean(arrow_type):
        return "true" if value else "false"
    if pa.types.is_string(arrow_type):
        return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
    if pa.types.is_date(arrow_type):
        return f"'{value.isoformat()}'"
    if pa.types.is_timestamp(arrow_type):
        # SPEC 1.3 pins timestamps to tz="UTC", so the wall clock is the UTC instant.
        stamp = value.strftime("%Y-%m-%d %H:%M:%S")
        if value.microsecond:
            stamp += f".{value.microsecond:06d}"
        return f"'{stamp}'"
    raise ValueError(
        f"partition column {column!r}: Arrow type {arrow_type} has no ClickHouse "
        "partition literal (declared types: int, float, bool, string, date, timestamp)"
    )


def _insert(client: Any, ident: str, data: pa.Table) -> None:
    """Insert the materialized rows as one Arrow insert; an empty load inserts nothing."""
    if data.num_rows:
        client.insert_arrow(ident, data)


def _create_table_sql(ident: str, spec: StreamSpec) -> str:
    """Build ``CREATE TABLE IF NOT EXISTS`` from the declared schema (never data)."""
    fields = [f"{_quote(field.name)} {_sql_type(field)}" for field in spec.schema]
    engine = "ReplacingMergeTree" if spec.write_mode == "merge" else "MergeTree"
    if spec.primary_key:
        keys = ", ".join(_quote(key) for key in spec.primary_key)
        order_by = f"({keys})"
    else:
        order_by = "tuple()"
    sql = f"CREATE TABLE IF NOT EXISTS {ident} ({', '.join(fields)}) ENGINE = {engine} ORDER BY {order_by}"
    if spec.partition_by:
        sql += f" PARTITION BY {_quote(spec.partition_by[0])}"
    return sql


def _sql_type(field: pa.Field) -> str:
    """Map a declared Arrow field onto its ClickHouse column type."""
    arrow_type = field.type
    if pa.types.is_int64(arrow_type):
        return "Int64"
    if pa.types.is_boolean(arrow_type):
        return "Bool"
    if pa.types.is_float64(arrow_type):
        return "Float64"
    if pa.types.is_string(arrow_type):
        return "String"
    if pa.types.is_decimal(arrow_type):
        return f"Decimal({arrow_type.precision}, {arrow_type.scale})"
    if pa.types.is_date32(arrow_type):
        return "Date"
    if pa.types.is_timestamp(arrow_type):
        return "DateTime64(3, 'UTC')"
    if pa.types.is_binary(arrow_type):
        return "String"
    raise ValueError(
        f"stream {field.name!r}: Arrow type {arrow_type} has no ClickHouse mapping "
        "(declared types: int64, bool, float64, string, decimal, date32, "
        "timestamp[UTC], binary)"
    )


def _relation(table: str) -> str:
    """Backtick-quote each part of a bare or ``database.table`` relation id."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 2 or not all(_IDENT.fullmatch(part) for part in parts):
        raise ValueError(
            f"invalid clickhouse table {table!r}: expected a bare name or "
            "database.table matching [A-Za-z_][A-Za-z0-9_]*"
        )
    return ".".join(_quote(part) for part in parts)


def _quote(identifier: str) -> str:
    return "`" + identifier.replace("`", "``") + "`"
