"""SQL Server writer: transactional T-SQL loads over python-tds (extra: ``balt-etl[sqlserver]``).

``write_sqlserver`` creates a missing target table from ``StreamSpec.schema``
with the declared Arrow-to-T-SQL type mapping (never inferred from data)
and implements every ``StreamSpec.write_mode`` on it — ``append``,
``overwrite_partition`` (explicit predicate, OR-of-ANDs over the load's
distinct partition tuples, or whole-table replace), and ``merge`` upserts on
``spec.primary_key`` — each load committing or rolling back as a single
transaction (SPEC 5.6–5.8; empty loads per SPEC 4.4). T-SQL has no
``CREATE TABLE IF NOT EXISTS``, so an ``IF OBJECT_ID(...) IS NULL`` guard
stands in for it.

Conventions and caveats:

- ``string``/``binary`` columns in ``spec.primary_key`` map to
  ``NVARCHAR(400)``/``VARBINARY(800)`` when the stream writes ``merge``:
  ``NVARCHAR(MAX)``/``VARBINARY(MAX)`` cannot carry PRIMARY KEY/UNIQUE, so
  bounded key types carry the constraint and data beyond the bound fails
  loudly instead of truncating. Append-only streams keep the ``MAX`` types
  even with a declared ``primary_key``, because no constraint is written.
- The ``PRIMARY KEY (...)`` table constraint is emitted iff ``write_mode ==
  "merge"`` — ``MERGE`` needs a unique key to match on. A pre-existing
  table without a matching unique key lets ``MERGE`` match more than one
  target row per key, which fails loudly (error 8672) instead of upserting:
  merge into tables this writer created, or add the unique key first.
- ``timestamp(tz='UTC')`` maps to ``DATETIMEOFFSET(6)``; aware UTC
  datetimes are bound unchanged. The connection opens with
  ``use_tz=UTC``, which is required — pytds raises ``DataError``
  when binding tz-aware parameters without it.
"""

import logging
import re
from dataclasses import dataclass
from datetime import UTC
from time import perf_counter
from typing import Any
from urllib.parse import parse_qsl, unquote, urlparse

import pyarrow as pa

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, as_batch_reader, to_table

__all__ = ["write_sqlserver"]

logger = logging.getLogger(__name__)

_DSN_SCHEME = "sqlserver"
_DEFAULT_PORT = 1433
_CHUNK_ROWS = 500
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_TLS_PARAMS = frozenset({"cafile", "validate_host", "enc_login_only"})
_FALSE_VALUES = frozenset({"0", "false", "no", "off"})


def _driver() -> Any:
    """Import pytds on first use; a missing extra names the install target."""
    try:
        import pytds
    except ImportError as exc:
        raise ImportError(
            "the sqlserver writer requires python-tds; install it with "
            'pip install "balt-etl[sqlserver]"'
        ) from exc
    return pytds


def write_sqlserver(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    dsn: str,
    table: str,
    predicate: str | None = None,
) -> None:
    """Load one extracted stream into the SQL Server table at ``table``.

    ``table`` is a 1–3 part relation (``table``, ``schema.table`` or
    ``database.schema.table``) validated against
    ``[A-Za-z_][A-Za-z0-9_]*`` and bracket-quoted per part. ``predicate``
    is a raw SQL boolean fragment used only by ``overwrite_partition``; the
    caller owns its literals. Connection settings come exclusively from
    arguments — nothing is read from the environment.
    """
    started = perf_counter()
    if not dsn:
        raise ValueError(
            "write_sqlserver requires dsn, e.g. "
            "dsn='sqlserver://user:password@host[:port][/database]'"
        )
    parts = _parts(table)
    relation = ".".join(_quote(part) for part in parts)
    pytds = _driver()
    target = _parse_dsn(dsn)
    connection = pytds.connect(
        dsn=target.host,
        port=target.port,
        user=target.user,
        password=target.password,
        database=target.database,
        autocommit=False,
        use_tz=UTC,
        cafile=target.cafile,
        validate_host=target.validate_host,
        enc_login_only=target.enc_login_only,
    )
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(_create_sql(spec, relation, ".".join(parts)))
            rows, batches = _load(cursor, spec, result, relation, predicate, table)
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


def _load(
    cursor: Any,
    spec: StreamSpec,
    result: ExtractResult,
    relation: str,
    predicate: str | None,
    table: str,
) -> tuple[int, int]:
    """Run the mode logic of one load inside the open transaction; return (rows, batches)."""
    columns = list(spec.schema.names)

    if spec.write_mode == "append":
        if spec.partition_by:
            # SPEC 5.2's streaming rule covers unpartitioned appends only.
            data = to_table(spec, result)
            _insert(cursor, relation, columns, data.to_pylist())
            return table_counts(data)
        reader = as_batch_reader(spec, result)
        rows = 0
        batches = 0
        try:
            for batch in reader:
                rows += batch.num_rows
                batches += 1
                logger.debug("load progress relation=%s batch=%d rows=%d", table, batches, rows)
                batch_rows = batch.to_pylist()
                if batch_rows:
                    _insert(cursor, relation, columns, batch_rows)
        finally:
            reader.close()
        return rows, batches

    data = to_table(spec, result)
    records = data.to_pylist()
    counts = table_counts(data)

    if spec.write_mode == "overwrite_partition":
        if predicate:
            cursor.execute(f"DELETE FROM {relation} WHERE {predicate}")
        elif spec.partition_by:
            if not records:
                return counts  # SPEC 4.4: an empty partitioned load names no partitions
            _delete_partitions(cursor, relation, spec, data)
        else:
            cursor.execute(f"DELETE FROM {relation}")
        if records:
            _insert(cursor, relation, columns, records)
        return counts

    # merge
    if not records:
        return counts  # SPEC 4.4: an empty merge deletes and inserts nothing
    _merge(cursor, relation, spec, records)
    return counts


def _insert(cursor: Any, relation: str, columns: list[str], rows: list[dict[str, Any]]) -> None:
    """Insert ``rows`` in bounded multi-row statements, selecting spec columns only.

    Picking values by declared column name means a data column outside
    ``StreamSpec.schema`` is never written (SPEC 5.7).
    """
    if not rows:
        return
    names = ", ".join(_quote(column) for column in columns)
    marks = ", ".join("%s" for _ in columns)
    for start in range(0, len(rows), _CHUNK_ROWS):
        chunk = rows[start : start + _CHUNK_ROWS]
        values = ", ".join(f"({marks})" for _ in chunk)
        params = tuple(row[column] for row in chunk for column in columns)
        cursor.execute(f"INSERT INTO {relation} ({names}) VALUES {values}", params)


def _merge(cursor: Any, relation: str, spec: StreamSpec, rows: list[dict[str, Any]]) -> None:
    """Upsert ``rows`` with one ``MERGE`` statement per chunk, keyed on the primary key."""
    columns = list(spec.schema.names)
    keys = set(spec.primary_key)
    names = ", ".join(_quote(column) for column in columns)
    marks = ", ".join("%s" for _ in columns)
    updated = [column for column in columns if column not in keys] or list(columns)
    on = " AND ".join(
        f"target.{_quote(key)} = source.{_quote(key)}" for key in spec.primary_key
    )
    update_set = ", ".join(
        f"target.{_quote(column)} = source.{_quote(column)}" for column in updated
    )
    insert_values = ", ".join(f"source.{_quote(column)}" for column in columns)
    for start in range(0, len(rows), _CHUNK_ROWS):
        chunk = rows[start : start + _CHUNK_ROWS]
        values = ", ".join(f"({marks})" for _ in chunk)
        params = tuple(row[column] for row in chunk for column in columns)
        cursor.execute(
            f"MERGE INTO {relation} AS target "
            f"USING (VALUES {values}) AS source ({names}) "
            f"ON {on} "
            f"WHEN MATCHED THEN UPDATE SET {update_set} "
            f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({insert_values});",
            params,
        )


def _delete_partitions(cursor: Any, relation: str, spec: StreamSpec, table: pa.Table) -> None:
    """DELETE the load's distinct partition tuples as an OR of AND clauses."""
    columns = list(spec.partition_by)
    partition_rows = table.select(columns).to_pylist()
    keys = list(
        dict.fromkeys(tuple(row[column] for column in columns) for row in partition_rows)
    )
    terms: list[str] = []
    params: list[Any] = []
    for key in keys:
        clauses = []
        for column, value in zip(columns, key, strict=True):
            if value is None:
                clauses.append(f"{_quote(column)} IS NULL")
            else:
                clauses.append(f"{_quote(column)} = %s")
                params.append(value)
        terms.append("(" + " AND ".join(clauses) + ")" if len(clauses) > 1 else clauses[0])
    where = "(" + " OR ".join(terms) + ")" if len(terms) > 1 else terms[0]
    cursor.execute(f"DELETE FROM {relation} WHERE {where}", tuple(params))


def _create_sql(spec: StreamSpec, relation: str, identity: str) -> str:
    """CREATE the table if missing, guarded for T-SQL's lack of IF NOT EXISTS."""
    keys = set(spec.primary_key) if spec.write_mode == "merge" else set()
    definitions = [
        f"{_quote(field.name)} {_sql_type(field, keys)}" for field in spec.schema
    ]
    if spec.write_mode == "merge":
        primary_key = ", ".join(_quote(column) for column in spec.primary_key)
        definitions.append(f"PRIMARY KEY ({primary_key})")
    body = f"CREATE TABLE {relation} (" + ", ".join(definitions) + ")"
    return f"IF OBJECT_ID(N'{identity}', 'U') IS NULL {body}"


def _sql_type(field: pa.Field, primary_key: set[str]) -> str:
    """The declared Arrow → T-SQL type mapping (design.md, never inferred)."""
    field_type = field.type
    if pa.types.is_int64(field_type):
        return "BIGINT"
    if pa.types.is_boolean(field_type):
        return "BIT"
    if pa.types.is_float64(field_type):
        return "FLOAT(53)"
    if pa.types.is_string(field_type) or pa.types.is_large_string(field_type):
        # NVARCHAR(MAX) cannot carry PRIMARY KEY/UNIQUE; bound key types instead.
        return "NVARCHAR(400)" if field.name in primary_key else "NVARCHAR(MAX)"
    if isinstance(field_type, (pa.Decimal128Type, pa.Decimal256Type)):
        return f"DECIMAL({field_type.precision},{field_type.scale})"
    if pa.types.is_date32(field_type):
        return "DATE"
    if pa.types.is_timestamp(field_type):
        return "DATETIMEOFFSET(6)"  # StreamSpec guarantees tz='UTC'
    if pa.types.is_binary(field_type) or pa.types.is_large_binary(field_type):
        return "VARBINARY(800)" if field.name in primary_key else "VARBINARY(MAX)"
    raise ValueError(
        f"column {field.name!r}: Arrow type {field_type} has no SQL Server mapping "
        "in the declared type table"
    )


def _parts(table: str) -> list[str]:
    """Validate a 1–3 part table id, returning its raw identifier parts."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 3 or not all(_IDENTIFIER.match(part) for part in parts):
        raise ValueError(
            f"invalid SQL Server table id {table!r}: expected table, schema.table, or "
            "database.schema.table with [A-Za-z_][A-Za-z0-9_]* parts"
        )
    return parts


def _quote(identifier: str) -> str:
    """Bracket-quote one identifier, doubling embedded ``]`` per T-SQL rules."""
    return "[" + identifier.replace("]", "]]") + "]"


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
