"""Snowflake writer: transactional loads over snowflake-connector-python (extra: ``balt-etl[snowflake]``).

``write_snowflake`` creates a missing target table from ``StreamSpec.schema``
with the declared Arrow-to-Snowflake type mapping (never inferred from data):
``int64`` -> ``NUMBER(38,0)``, ``bool`` -> ``BOOLEAN``, ``float64`` ->
``FLOAT``, ``string`` -> ``VARCHAR``, ``decimal(p,s)`` -> ``NUMBER(p,s)``,
``date32`` -> ``DATE``, ``timestamp(tz='UTC')`` -> ``TIMESTAMP_TZ``,
``binary`` -> ``BINARY``. The ``PRIMARY KEY (...)`` clause is emitted iff
``write_mode == "merge"`` — Snowflake's constraint is unenforced metadata, so
merge correctness never depends on it: MERGE derives loudness from Snowflake
semantics instead, and with the session default
``ERROR_ON_NONDETERMINISTIC_MERGE = TRUE`` source rows that match one
target row for ``UPDATE`` fail the statement rather than picking a winner.

``write_mode`` maps onto native Snowflake SQL (SPEC 5.6): ``append`` pages
rows into multi-row parameterized ``INSERT`` statements (unpartitioned
appends stream from ``as_batch_reader``; partitioned ones materialize via
``to_table``); ``overwrite_partition`` deletes rows matching the raw-SQL
``predicate`` (caller owns its literals), else the OR-of-ANDs of the load's
distinct partition tuples (whole table when ``partition_by`` is empty), then
inserts; ``merge`` issues one native ``MERGE INTO ... USING (SELECT * FROM
(VALUES ...))`` keyed on ``spec.primary_key``.

Transaction posture: ``CREATE TABLE IF NOT EXISTS`` runs first — Snowflake
DDL implicitly commits, so the DDL sits outside the load transaction — then
every delete and insert of one load runs inside the connection's single
default (non-autocommit) transaction: ``commit()`` on success, ``rollback()``
on any failure, cursor and connection always closed. A failed load therefore
never leaves partial rows behind (only a possible empty correctly-shaped
table from the DDL). SPEC 4.4 empty-load rules apply unchanged: an empty
partitioned load without a predicate is a no-op, an explicit predicate still
deletes, an unpartitioned overwrite still replaces the whole table, and
empty ``append``/``merge`` change no rows.

Insert-path constraint: ``snowflake.connector.pandas_tools.write_pandas`` is
rejected — it imports pandas lazily, and pandas is forbidden (ADR 0001 fixes
core at ``pyarrow`` + ``pydantic-settings``; no new extras), while the wheel
ships no Arrow-native insert helper. Rows ride paged multi-row ``INSERT ...
VALUES`` statements bound as parameter tuples sourced from pyarrow batches —
``write_pandas`` is not used anywhere in this module.

The driver is imported lazily inside the write call (importing
``balt.writers`` never loads it; a missing extra names ``balt-etl[snowflake]``)
and connection settings come only from arguments — nothing is read from the
environment, nothing is hardcoded. UTC convention: ``StreamSpec`` rejects
non-UTC timestamps, and ``TIMESTAMP_TZ`` storage preserves the UTC instant
without value conversion.
"""

import logging
import re
from time import perf_counter
from typing import Any

import pyarrow as pa

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, as_batch_reader, to_table

__all__ = ["write_snowflake"]

logger = logging.getLogger(__name__)

# One INSERT page per execute keeps a load's statements bounded; the same
# page-at-a-time shape the relational writers use.
_PAGE_ROWS = 100
_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _driver() -> Any:
    """Import ``snowflake.connector`` on first use; a missing extra names the install target."""
    try:
        import snowflake.connector as snowflake_sdk
    except ImportError as exc:
        raise ImportError(
            "the snowflake writer requires snowflake-connector-python; install it with "
            'pip install "balt-etl[snowflake]"'
        ) from exc
    return snowflake_sdk


def write_snowflake(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    account: str,
    user: str,
    password: str,
    database: str | None = None,
    schema: str | None = None,
    warehouse: str | None = None,
    role: str | None = None,
    table: str,
    predicate: str | None = None,
) -> None:
    """Load one extracted stream into the Snowflake table ``table`` (1-3 parts).

    ``table`` is ``table``, ``schema.table`` or ``database.schema.table``
    (the ``SnowflakeStream`` shape), each part validated against
    ``[A-Za-z_][A-Za-z0-9_]*`` and double-quoted; a qualifier part overrides
    the session ``database``/``schema`` defaults. ``predicate`` is a raw SQL
    boolean fragment used only by ``overwrite_partition``. Connection
    settings come exclusively from arguments — nothing is read from the
    environment; see the module docstring for the type map, mode, empty-load,
    and transaction contract.
    """
    started = perf_counter()
    for name, value in (("account", account), ("user", user), ("password", password)):
        if not value:
            raise ValueError(f"write_snowflake requires {name}, pass it as the {name}= argument")
    relation = _quote_relation(table)
    sdk = _driver()
    options = {
        name: value
        for name, value in (
            ("database", database),
            ("schema", schema),
            ("warehouse", warehouse),
            ("role", role),
        )
        if value is not None
    }
    connection = sdk.connect(account=account, user=user, password=password, **options)
    try:
        cursor = connection.cursor()
        try:
            # Snowflake DDL implicitly commits, so the CREATE sits outside
            # the load transaction below: a later failure leaves an empty
            # correctly-shaped table, never partial rows.
            cursor.execute(_create_table_sql(relation, spec))
            if spec.write_mode == "append" and not spec.partition_by:
                rows, batches = _append_streaming(cursor, relation, spec, result, table)
            else:
                data = to_table(spec, result)
                rows, batches = table_counts(data)
                _load_materialized(cursor, relation, spec, data, predicate)
            connection.commit()
            log_load_completed(
                logger, table, spec.write_mode, rows, batches, perf_counter() - started
            )
        except BaseException:
            connection.rollback()
            raise
        finally:
            cursor.close()
    finally:
        connection.close()


def _append_streaming(
    cursor: Any, relation: str, spec: StreamSpec, result: ExtractResult, table: str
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
            _insert(cursor, relation, columns, _tuples(batch.to_pylist(), columns))
    finally:
        reader.close()
    return rows, batches


def _load_materialized(
    cursor: Any,
    relation: str,
    spec: StreamSpec,
    data: pa.Table,
    predicate: str | None,
) -> None:
    """Mode logic for every materialized load (to_table first)."""
    columns = [field.name for field in spec.schema]
    rows = _tuples(data.to_pylist(), columns)
    if spec.write_mode == "append":
        _insert(cursor, relation, columns, rows)
        return
    if spec.write_mode == "merge":
        if rows:  # SPEC 4.4: an empty merge deletes and inserts nothing
            _merge(cursor, relation, spec, columns, rows)
        return
    # overwrite_partition: delete first (SPEC 4.4 empty-load branches), then insert.
    if predicate:
        cursor.execute(f"DELETE FROM {relation} WHERE {predicate}")
    elif not spec.partition_by:
        cursor.execute(f"DELETE FROM {relation}")
    elif rows:
        _delete_partitions(cursor, relation, columns, rows, spec.partition_by)
    _insert(cursor, relation, columns, rows)


def _delete_partitions(
    cursor: Any,
    relation: str,
    columns: list[str],
    rows: list[tuple[Any, ...]],
    partition_by: tuple[str, ...],
) -> None:
    """Delete the OR-of-ANDs of the load's distinct partition tuples."""
    indexes = [columns.index(column) for column in partition_by]
    distinct = dict.fromkeys(tuple(row[index] for index in indexes) for row in rows)
    terms: list[str] = []
    params: list[Any] = []
    for values in distinct:
        clauses: list[str] = []
        for column, value in zip(partition_by, values, strict=True):
            if value is None:
                clauses.append(f"{_quote(column)} IS NULL")
            else:
                clauses.append(f"{_quote(column)} = %s")
                params.append(value)
        terms.append("(" + " AND ".join(clauses) + ")" if len(clauses) > 1 else clauses[0])
    where = "(" + " OR ".join(terms) + ")" if len(terms) > 1 else terms[0]
    cursor.execute(f"DELETE FROM {relation} WHERE {where}", tuple(params))


def _insert(
    cursor: Any, relation: str, columns: list[str], rows: list[tuple[Any, ...]]
) -> None:
    """Insert ``rows`` as one multi-row VALUES statement per 100-row page."""
    if not rows:
        return
    column_sql = ", ".join(_quote(column) for column in columns)
    one_row = "(" + ", ".join("%s" for _ in columns) + ")"
    for start in range(0, len(rows), _PAGE_ROWS):
        page = rows[start : start + _PAGE_ROWS]
        values = ",".join([one_row] * len(page))
        params = tuple(value for row in page for value in row)
        cursor.execute(f"INSERT INTO {relation} ({column_sql}) VALUES {values}", params)


def _merge(
    cursor: Any,
    relation: str,
    spec: StreamSpec,
    columns: list[str],
    rows: list[tuple[Any, ...]],
) -> None:
    """Upsert ``rows`` with one native ``MERGE INTO`` statement keyed on the primary key."""
    keys = set(spec.primary_key)
    names = ", ".join(_quote(column) for column in columns)
    source_columns = names
    values = "(" + ", ".join("%s" for _ in columns) + ")"
    on = " AND ".join(
        f"target.{_quote(key)} = source.{_quote(key)}" for key in spec.primary_key
    )
    updated = [column for column in columns if column not in keys] or list(columns)
    update_set = ", ".join(
        f"target.{_quote(column)} = source.{_quote(column)}" for column in updated
    )
    insert_values = ", ".join(f"source.{_quote(column)}" for column in columns)
    params = tuple(value for row in rows for value in row)
    # The VALUES clause rides a documented FROM-clause subquery (column
    # aliases attach to the VALUES' own table alias) so the outer ``source``
    # alias exposes the declared column names to the ON/SET clauses.
    source = (
        f"(SELECT * FROM (VALUES {','.join([values] * len(rows))}) "
        f"AS source_rows ({source_columns})) AS source"
    )
    cursor.execute(
        f"MERGE INTO {relation} AS target USING {source} ON {on} "
        f"WHEN MATCHED THEN UPDATE SET {update_set} "
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({insert_values})",
        params,
    )


def _create_table_sql(relation: str, spec: StreamSpec) -> str:
    """Build ``CREATE TABLE IF NOT EXISTS`` from the declared schema (never data)."""
    fields = [f"{_quote(field.name)} {_sql_type(field)}" for field in spec.schema]
    if spec.write_mode == "merge":
        keys = ", ".join(_quote(key) for key in spec.primary_key)
        fields.append(f"PRIMARY KEY ({keys})")
    return f"CREATE TABLE IF NOT EXISTS {relation} ({', '.join(fields)})"


def _sql_type(field: pa.Field) -> str:
    """Map a declared Arrow field onto its Snowflake column type."""
    arrow_type = field.type
    if pa.types.is_int64(arrow_type):
        return "NUMBER(38,0)"
    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"
    if pa.types.is_float64(arrow_type):
        return "FLOAT"
    if pa.types.is_string(arrow_type):
        return "VARCHAR"
    if pa.types.is_decimal(arrow_type):
        return f"NUMBER({arrow_type.precision},{arrow_type.scale})"
    if pa.types.is_date32(arrow_type):
        return "DATE"
    if pa.types.is_timestamp(arrow_type):
        return "TIMESTAMP_TZ"  # StreamSpec guarantees tz='UTC'
    if pa.types.is_binary(arrow_type):
        return "BINARY"
    raise ValueError(
        f"stream {field.name!r}: Arrow type {arrow_type} has no Snowflake mapping "
        "(declared types: int64, bool, float64, string, decimal, date32, "
        "timestamp[UTC], binary)"
    )


def _quote_relation(table: str) -> str:
    """Validate a 1-3 part relation and double-quote each identifier."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 3 or not all(_IDENT.fullmatch(part) for part in parts):
        raise ValueError(
            f"invalid snowflake table {table!r}: expected 1-3 dot-separated names "
            "matching [A-Za-z_][A-Za-z0-9_]*"
        )
    return ".".join(f'"{part}"' for part in parts)


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _tuples(records: list[dict[str, Any]], columns: list[str]) -> list[tuple[Any, ...]]:
    """Row dicts in declared-schema order; extra data columns are never read."""
    return [tuple(record[column] for column in columns) for record in records]
