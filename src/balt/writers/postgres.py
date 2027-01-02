"""PostgreSQL writer: load one stream into a table over psycopg 3.

Requires the optional ``postgres`` extra (``pip install "balt-etl[postgres]"``);
psycopg is imported lazily so importing ``balt.writers`` never needs it, and
connection settings come from arguments only.

The table is created from ``spec.schema`` with the declared Arrow-to-SQL type
map (never inferred from data): ``BIGINT``/``BOOLEAN``/``DOUBLE PRECISION``/
``TEXT``/``NUMERIC(p,s)``/``DATE``/``TIMESTAMPTZ``/``BYTEA``. The ``PRIMARY
KEY`` clause is created **iff** ``write_mode == "merge"``, because upserts need
a conflict target while appends stay permissive (duplicate keys in an append
are the caller's data, not a constraint violation). A pre-existing table
without a matching unique index makes ``ON CONFLICT`` fail loudly instead of
silently appending duplicates. Unlike MySQL's ``TEXT`` or SQL Server's
``NVARCHAR(MAX)``, PostgreSQL imposes no length bound on key columns, so a
``string`` primary key maps to plain ``TEXT`` — no PK length rule applies here.

UTC storage convention: timestamp fields (``tz="UTC"`` per SPEC 1.3) map to
``TIMESTAMPTZ``; values are bound as timezone-aware ``datetime`` objects and
stored as UTC instants.

``write_mode`` maps onto native SQL inside one default transaction (commit on
success, rollback on any failure, connection always closed — the DDL above is
committed first, outside that transaction, so a failed load leaves an empty
correctly-shaped table and never partial rows). ``append`` inserts rows;
unpartitioned appends stream batches from ``as_batch_reader`` while every
other mode materializes via ``to_table`` first; ``overwrite_partition`` deletes
rows matching the raw-SQL ``predicate``, or the OR-of-ANDs of the load's
distinct partition tuples (whole table when ``partition_by`` is empty) before
inserting; ``merge`` upserts with ``ON CONFLICT (pk) DO UPDATE SET c =
EXCLUDED.c``. SPEC 4.4 empty-load rules apply unchanged: an empty partitioned
load without a predicate is a no-op, an explicit predicate still deletes, an
unpartitioned overwrite still replaces the whole table, and empty
``append``/``merge`` change no rows.

Fast-path note: the installed psycopg (3.3.11) ships no ``psycopg.extras``
module and no ``execute_values`` (verified against the installed package), so
the batching lives in-module: one multi-row ``VALUES (%s, ...)`` INSERT per
page of 100 rows with the ``%s`` paramstyle — the same page-at-a-time shape
``execute_values`` produces, and large parameter tuples skip psycopg's
statement cache exactly like ``execute_values`` does.
"""

import logging
import re
from time import perf_counter
from typing import Any
from urllib.parse import urlparse

import pyarrow as pa

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, as_batch_reader, to_table

__all__ = ["write_postgres"]

logger = logging.getLogger(__name__)

# One INSERT page per execute keeps parameter counts far below the wire
# protocol's 65535-bind limit (the same page default as psycopg's
# execute_values helper).
_PAGE_ROWS = 100
_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SCHEMES = ("postgres", "postgresql")


def _driver() -> Any:
    """Import psycopg on first use; a missing extra names the install target."""
    try:
        import psycopg
    except ImportError as exc:
        raise ImportError(
            "the postgres writer requires psycopg; install it with "
            'pip install "balt-etl[postgres]"'
        ) from exc
    return psycopg


def _dsn(dsn: str) -> str:
    """Validate ``postgres://``/``postgresql://`` DSNs, returning it unchanged."""
    parsed = urlparse(dsn or "")
    if parsed.scheme not in _SCHEMES or not (parsed.netloc or parsed.path):
        raise ValueError(
            f"invalid postgres dsn {dsn!r}: expected "
            "postgresql://user:password@host[:port][/database]"
        )
    return dsn


def write_postgres(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    dsn: str,
    table: str,
    predicate: str | None = None,
) -> None:
    """Load one extracted stream into the PostgreSQL table ``table`` (1-3 parts).

    ``predicate`` is a raw SQL boolean fragment (caller owns its literals) and
    is used only by ``overwrite_partition``; see the module docstring for the
    mode, empty-load, primary-key, and UTC-storage contract.
    """
    started = perf_counter()
    psycopg = _driver()
    connection = psycopg.connect(_dsn(dsn))
    try:
        cursor = connection.cursor()
        ident = _quote_relation(table)
        create_sql = _create_table_sql(ident, spec)
        # DDL commits on its own (autocommit) so a later failure leaves an
        # empty correctly-shaped table; row changes below run in the
        # connection's default transaction and commit or roll back together.
        connection.autocommit = True
        cursor.execute(create_sql)
        connection.autocommit = False
        if spec.write_mode == "append" and not spec.partition_by:
            rows, batches = _append_streaming(cursor, ident, spec, result, table)
        else:
            data = to_table(spec, result)
            rows, batches = table_counts(data)
            _load_materialized(cursor, ident, spec, data, predicate)
        connection.commit()
        log_load_completed(logger, table, spec.write_mode, rows, batches, perf_counter() - started)
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def _append_streaming(
    cursor: Any, ident: str, spec: StreamSpec, result: ExtractResult, table: str
) -> tuple[int, int]:
    """Unpartitioned append: one paged INSERT per Arrow batch; return (rows, batches)."""
    columns = [field.name for field in spec.schema]
    reader = as_batch_reader(spec, result)
    rows = 0
    batches = 0
    try:
        for batch in reader:
            rows += batch.num_rows
            batches += 1
            logger.debug("load progress relation=%s batch=%d rows=%d", table, batches, rows)
            _insert(cursor, ident, columns, _tuples(batch.to_pylist(), columns))
    finally:
        reader.close()
    return rows, batches


def _load_materialized(
    cursor: Any,
    ident: str,
    spec: StreamSpec,
    data: pa.Table,
    predicate: str | None,
) -> None:
    """Mode logic for every materialized load (to_table first)."""
    columns = [field.name for field in spec.schema]
    rows = _tuples(data.to_pylist(), columns)
    if spec.write_mode == "append":
        _insert(cursor, ident, columns, rows)
        return
    if spec.write_mode == "merge":
        _insert(cursor, ident, columns, rows, conflict=spec.primary_key)
        return
    # overwrite_partition: delete first (SPEC 4.4 empty-load branches), then insert.
    if predicate is not None:
        cursor.execute(f"DELETE FROM {ident} WHERE {predicate}")
    elif not spec.partition_by:
        cursor.execute(f"DELETE FROM {ident}")
    elif rows:
        _delete_partitions(cursor, ident, columns, rows, spec.partition_by)
    _insert(cursor, ident, columns, rows)


def _delete_partitions(
    cursor: Any,
    ident: str,
    columns: list[str],
    rows: list[tuple[Any, ...]],
    partition_by: tuple[str, ...],
) -> None:
    """Delete the OR-of-ANDs of the load's distinct partition tuples."""
    indexes = [columns.index(column) for column in partition_by]
    distinct = dict.fromkeys(tuple(row[index] for index in indexes) for row in rows)
    clause = "(" + " AND ".join(f"{_quote(column)} = %s" for column in partition_by) + ")"
    sql = f"DELETE FROM {ident} WHERE " + " OR ".join([clause] * len(distinct))
    params = tuple(value for values in distinct for value in values)
    cursor.execute(sql, params)


def _insert(
    cursor: Any,
    ident: str,
    columns: list[str],
    rows: list[tuple[Any, ...]],
    *,
    conflict: tuple[str, ...] = (),
) -> None:
    """Insert ``rows`` as one multi-row VALUES statement per 100-row page."""
    if not rows:
        return
    column_sql = ", ".join(_quote(column) for column in columns)
    one_row = "(" + ", ".join("%s" for _ in columns) + ")"
    if conflict:
        keys = ", ".join(_quote(key) for key in conflict)
        updatable = [column for column in columns if column not in conflict]
        if updatable:
            set_sql = ", ".join(f"{_quote(c)} = EXCLUDED.{_quote(c)}" for c in updatable)
            tail = f" ON CONFLICT ({keys}) DO UPDATE SET {set_sql}"
        else:
            tail = f" ON CONFLICT ({keys}) DO NOTHING"
    else:
        tail = ""
    for start in range(0, len(rows), _PAGE_ROWS):
        page = rows[start : start + _PAGE_ROWS]
        values = ",".join([one_row] * len(page))
        params = tuple(value for row in page for value in row)
        cursor.execute(f"INSERT INTO {ident} ({column_sql}) VALUES {values}{tail}", params)


def _create_table_sql(ident: str, spec: StreamSpec) -> str:
    """Build ``CREATE TABLE IF NOT EXISTS`` from the declared schema (never data)."""
    fields = [f"{_quote(field.name)} {_sql_type(field)}" for field in spec.schema]
    if spec.write_mode == "merge":
        keys = ", ".join(_quote(key) for key in spec.primary_key)
        fields.append(f"PRIMARY KEY ({keys})")
    return f"CREATE TABLE IF NOT EXISTS {ident} ({', '.join(fields)})"


def _sql_type(field: pa.Field) -> str:
    """Map a declared Arrow field onto its PostgreSQL column type."""
    arrow_type = field.type
    if pa.types.is_int64(arrow_type):
        return "BIGINT"
    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"
    if pa.types.is_float64(arrow_type):
        return "DOUBLE PRECISION"
    if pa.types.is_string(arrow_type):
        return "TEXT"
    if pa.types.is_decimal(arrow_type):
        return f"NUMERIC({arrow_type.precision},{arrow_type.scale})"
    if pa.types.is_date32(arrow_type):
        return "DATE"
    if pa.types.is_timestamp(arrow_type):
        return "TIMESTAMPTZ"
    if pa.types.is_binary(arrow_type):
        return "BYTEA"
    raise ValueError(
        f"stream {field.name!r}: Arrow type {arrow_type} has no PostgreSQL mapping "
        "(declared types: int64, bool, float64, string, decimal, date32, "
        "timestamp[UTC], binary)"
    )


def _quote_relation(table: str) -> str:
    """Validate a 1-3 part relation and double-quote each identifier."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 3 or not all(_IDENT.fullmatch(part) for part in parts):
        raise ValueError(
            f"invalid postgres table {table!r}: expected 1-3 dot-separated names "
            "matching [A-Za-z_][A-Za-z0-9_]*"
        )
    return ".".join(f'"{part}"' for part in parts)


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _tuples(records: list[dict[str, Any]], columns: list[str]) -> list[tuple[Any, ...]]:
    """Row dicts in declared-schema order; extra data columns are never read."""
    return [tuple(record[column] for column in columns) for record in records]
