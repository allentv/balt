"""DuckDB writer (optional extra: ``balt-etl[duckdb]``).

Creates a missing target table from ``spec.schema`` with the declared
Arrow-to-SQL type map (design.md decision 3) and loads ``append`` /
``overwrite_partition`` / ``merge`` with the SPEC 4.4 empty-load rules inside
one explicit transaction (DuckDB autocommits by default, so the writer opens
``BEGIN`` after the DDL and ``COMMIT``/``ROLLBACK``s the row changes —
SPEC 5.6–5.8). Configuration comes from arguments only; ``duckdb`` is
imported inside ``write_duckdb`` behind its extra.

Storage convention: DuckDB stores every declared type natively —
``BIGINT``/``BOOLEAN``/``DOUBLE``/``VARCHAR``/``DECIMAL(p,s)``/``DATE``/
``BLOB`` and ``TIMESTAMPTZ`` for Arrow ``timestamp(tz='UTC')``. TIMESTAMPTZ
stores the UTC instant regardless of the session time zone, so values
round-trip timezone-aware and compare chronologically.

Primary keys: ``PRIMARY KEY (...)`` is emitted iff ``write_mode == "merge"``,
giving ``INSERT ... ON CONFLICT (pk) DO UPDATE SET c = excluded.c`` its
conflict target; append-only tables stay permissive (duplicate keys in an
append are the caller's data, not a constraint violation). The upsert syntax
was verified against the installed duckdb 2.0.1 during implementation: the
standard SQLite/PostgreSQL-style clause works as designed, no dialect
adjustment needed. A pre-existing table without a matching unique/primary
key makes ``ON CONFLICT`` fail loudly rather than silently appending
duplicates. DuckDB imposes no primary-key length bound on ``VARCHAR`` keys —
unlike MySQL ``TEXT`` / SQL Server ``NVARCHAR(MAX)``, which must map
string/binary key columns to bounded types — so string keys stay ``VARCHAR``
here.
"""

from __future__ import annotations

import logging
import re
from time import perf_counter
from typing import TYPE_CHECKING, cast

import pyarrow as pa

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, as_batch_reader, to_table

if TYPE_CHECKING:
    import duckdb

__all__ = ["write_duckdb"]

logger = logging.getLogger(__name__)

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def write_duckdb(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    path: str,
    table: str,
    predicate: str | None = None,
) -> None:
    """Load one extracted stream into the DuckDB table ``table`` inside ``path``.

    ``predicate`` is a raw SQL boolean fragment (its literals are the caller's
    responsibility) honored only in ``overwrite_partition``, where it selects
    the rows to delete — including when the load is empty, per SPEC 4.4. An
    empty partitioned load without a predicate is a no-op, an unpartitioned
    ``overwrite_partition`` replaces the whole table, and ``merge`` upserts on
    ``spec.primary_key``. Any failure after the delete rolls the whole load
    back, so the target never keeps a partial write (SPEC 5.8).
    """
    started = perf_counter()
    table_sql = _quote_table(table)
    try:
        import duckdb
    except ImportError as exc:
        raise ImportError(
            "the duckdb writer requires the duckdb driver; install it with "
            'pip install "balt-etl[duckdb]"'
        ) from exc

    connection = duckdb.connect(path)
    try:
        _create_table(connection, table_sql, spec)
        connection.execute("BEGIN")  # DuckDB autocommits; row changes need one txn
        try:
            rows = 0
            batches = 0
            if spec.write_mode == "append" and not spec.partition_by:
                # Design decision 2.3: only unpartitioned appends stream batch
                # by batch; every other mode materializes first because
                # partition derivation and empty-load branches need the data.
                reader = as_batch_reader(spec, result)
                try:
                    for batch in reader:
                        rows += batch.num_rows
                        batches += 1
                        logger.debug(
                            "load progress relation=%s batch=%d rows=%d", table, batches, rows
                        )
                        _write_rows(connection, table_sql, spec, _bound_rows(spec, batch))
                finally:
                    reader.close()
            else:
                data = to_table(spec, result)
                rows, batches = table_counts(data)
                _apply_mode(connection, table_sql, spec, predicate, data)
            connection.execute("COMMIT")
            log_load_completed(
                logger, table, spec.write_mode, rows, batches, perf_counter() - started
            )
        except BaseException:
            connection.execute("ROLLBACK")
            raise
    finally:
        connection.close()


def _quote_table(table: str) -> str:
    """Validate a 1–3 part relation name and double-quote each part."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 3:
        raise ValueError(f"table must be 1-3 dot-separated parts, got {table!r}")
    for part in parts:
        if not _IDENTIFIER.fullmatch(part):
            raise ValueError(
                f"table part {part!r} of {table!r} must match [A-Za-z_][A-Za-z0-9_]*"
            )
    return ".".join(f'"{part}"' for part in parts)


def _create_table(connection: duckdb.DuckDBPyConnection, table_sql: str, spec: StreamSpec) -> None:
    """Create the missing target from the declared schema, before any mode logic.

    An empty or failed load still leaves a correctly shaped table; the
    ``PRIMARY KEY`` clause appears iff ``write_mode == "merge"``.
    """
    columns = [f'"{field.name}" {_column_type(spec, field)}' for field in spec.schema]
    if spec.write_mode == "merge":
        primary_key = ", ".join(f'"{key}"' for key in spec.primary_key)
        columns.append(f"PRIMARY KEY ({primary_key})")
    connection.execute(f"CREATE TABLE IF NOT EXISTS {table_sql} ({', '.join(columns)})")


def _column_type(spec: StreamSpec, field: pa.Field) -> str:
    """Declared Arrow → DuckDB type map (design.md decision 3); never inferred."""
    arrow_type = field.type
    if pa.types.is_int64(arrow_type):
        return "BIGINT"
    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"
    if pa.types.is_float64(arrow_type):
        return "DOUBLE"
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return "VARCHAR"
    if pa.types.is_decimal(arrow_type):
        decimal_type = cast("pa.Decimal128Type | pa.Decimal256Type", arrow_type)
        return f"DECIMAL({decimal_type.precision}, {decimal_type.scale})"
    if pa.types.is_date32(arrow_type):
        return "DATE"
    if pa.types.is_timestamp(arrow_type):
        return "TIMESTAMPTZ"
    if pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type):
        return "BLOB"
    raise ValueError(
        f"stream {spec.name!r}: field {field.name!r} has Arrow type {arrow_type}, "
        "which has no declared DuckDB mapping"
    )


def _apply_mode(
    connection: duckdb.DuckDBPyConnection,
    table_sql: str,
    spec: StreamSpec,
    predicate: str | None,
    data: pa.Table,
) -> None:
    """Apply the load's mode (deletes), then write the rows — one transaction."""
    if spec.write_mode == "overwrite_partition":
        if predicate is not None:
            # SPEC 4.4: an explicit predicate deletes even on an empty load.
            connection.execute(f"DELETE FROM {table_sql} WHERE {predicate}")
        elif spec.partition_by:
            _delete_partitions(connection, table_sql, spec, data)
        else:
            # Unpartitioned overwrite replaces the whole table, empty or not.
            connection.execute(f"DELETE FROM {table_sql}")
    # append: no delete; merge: no delete (an empty load upserts nothing).
    _write_rows(connection, table_sql, spec, _bound_rows(spec, data))


def _delete_partitions(
    connection: duckdb.DuckDBPyConnection,
    table_sql: str,
    spec: StreamSpec,
    data: pa.Table,
) -> None:
    """DELETE the OR-of-ANDs of the load's distinct partition tuples (SPEC 4.4)."""
    if data.num_rows == 0:
        return  # cannot name the partitions an empty load targets — no-op
    columns = list(spec.partition_by)
    partition_rows = data.select(columns).to_pylist()
    keys = list(dict.fromkeys(tuple(row[column] for column in columns) for row in partition_rows))
    terms: list[str] = []
    params: list[object] = []
    for values in keys:
        clauses: list[str] = []
        for column, value in zip(columns, values, strict=True):
            if value is None:
                clauses.append(f'"{column}" IS NULL')
            else:
                clauses.append(f'"{column}" = ?')
                params.append(value)
        terms.append("(" + " AND ".join(clauses) + ")")
    connection.execute(f"DELETE FROM {table_sql} WHERE " + " OR ".join(terms), params)


def _write_rows(
    connection: duckdb.DuckDBPyConnection,
    table_sql: str,
    spec: StreamSpec,
    rows: list[tuple[object, ...]],
) -> None:
    """Insert the bound rows; in merge mode upsert them on ``spec.primary_key``.

    Only columns declared in ``spec.schema`` are named, so a data-extra
    column can never reach the table (SPEC 5.7).
    """
    if not rows:
        return  # duckdb's executemany rejects an empty parameter list
    columns = [field.name for field in spec.schema]
    column_sql = ", ".join(f'"{name}"' for name in columns)
    placeholders = ", ".join("?" for _ in columns)
    sql = f"INSERT INTO {table_sql} ({column_sql}) VALUES ({placeholders})"
    if spec.write_mode == "merge":
        conflict = ", ".join(f'"{key}"' for key in spec.primary_key)
        assignments = ", ".join(f'"{name}" = excluded."{name}"' for name in columns)
        sql += f" ON CONFLICT ({conflict}) DO UPDATE SET {assignments}"
    connection.executemany(sql, rows)


def _bound_rows(spec: StreamSpec, data: pa.Table | pa.RecordBatch) -> list[tuple[object, ...]]:
    """Project the data onto ``spec.schema``'s columns for binding.

    Columns present in the data but absent from the spec are never bound —
    data never drives the schema (SPEC 5.7). Values pass through unadapted:
    DuckDB binds Python ``bool``/``date``/``datetime``/``Decimal`` natively.
    """
    names = [field.name for field in spec.schema]
    rows = data.select(names).to_pylist()
    return [tuple(row[name] for name in names) for row in rows]
