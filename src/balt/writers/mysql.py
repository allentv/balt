"""MySQL writer: transactional relational loads over PyMySQL (optional extra: ``balt-etl[mysql]``).

``write_mysql`` creates a missing target table from ``StreamSpec.schema``
with the declared Arrow-to-MySQL type mapping (never inferred from data)
and implements every ``StreamSpec.write_mode`` on it — ``append``,
``overwrite_partition`` (explicit predicate, OR-of-ANDs over the load's
distinct partition tuples, or whole-table replace), and ``merge`` upserts on
``spec.primary_key`` — each load committing or rolling back as a single
transaction (SPEC 5.6–5.8; empty loads per SPEC 4.4).

Conventions and caveats:

- ``string``/``binary`` columns in ``spec.primary_key`` map to
  ``VARCHAR(512)``/``VARBINARY(800)`` when the stream writes ``merge``:
  MySQL cannot index ``TEXT``/``BLOB``, so bounded key types carry the
  constraint and data beyond the bound fails loudly instead of truncating.
  Append-only streams keep ``TEXT``/``BLOB`` even with a declared
  ``primary_key``, because no constraint is written for them.
- The ``PRIMARY KEY (...)`` table constraint is emitted iff ``write_mode ==
  "merge"`` — upserts need it to detect conflicts. Before upserting, the
  writer verifies the target has a unique index over exactly
  ``spec.primary_key`` (full columns, no prefix) and refuses with a
  ``ValueError`` otherwise: MySQL is the one dialect whose upsert would
  *silently* plain-insert without a conflict target — duplicating rows on
  rerun — where ``ON CONFLICT``/``MERGE`` raise natively on the other
  destinations.
- ``timestamp(tz='UTC')`` maps to ``DATETIME(6)``, which stores no
  timezone: aware datetimes are converted to UTC wall-clock naive values
  before binding — for insert values and partition-delete parameters alike.
- Upserts use the non-deprecated row-alias form
  ``INSERT ... VALUES (...) AS balt_new_row ON DUPLICATE KEY UPDATE ...``
  (available since MySQL 8.0.19; ``VALUES()`` is deprecated as of 8.0.20),
  verified against the MySQL ``INSERT ... ON DUPLICATE KEY UPDATE`` manual
  and PyMySQL's executemany rewrite, which parses the ``AS <alias>`` tail.
"""

import logging
import re
from datetime import UTC, datetime
from time import perf_counter
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

import pyarrow as pa

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, as_batch_reader, to_table

__all__ = ["write_mysql"]

logger = logging.getLogger(__name__)

_DEFAULT_PORT = 3306
_CHUNK_ROWS = 500
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
# Row alias for the upsert form; MySQL requires it to differ from the table name.
_UPSERT_ALIAS = "balt_new_row"


def _driver() -> Any:
    """Import pymysql on first use; a missing extra names the install target."""
    try:
        import pymysql
    except ImportError as exc:
        raise ImportError(
            "the mysql writer requires pymysql; install it with "
            'pip install "balt-etl[mysql]"'
        ) from exc
    return pymysql


def write_mysql(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    dsn: str,
    table: str,
    predicate: str | None = None,
) -> None:
    """Load one extracted stream into the MySQL table at ``table``.

    ``table`` is a 1–3 part relation (``table``, ``schema.table`` or
    ``database.schema.table``) validated against
    ``[A-Za-z_][A-Za-z0-9_]*`` and backtick-quoted per part. ``predicate``
    is a raw SQL boolean fragment used only by ``overwrite_partition``; the
    caller owns its literals. Connection settings come exclusively from
    arguments — nothing is read from the environment.
    """
    started = perf_counter()
    if not dsn:
        raise ValueError(
            "write_mysql requires dsn, e.g. "
            "dsn='mysql://user:password@host[:port][/database]'"
        )
    relation = _relation(table)
    pymysql = _driver()
    connection = pymysql.connect(**_connect_kwargs(dsn))
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(_create_sql(spec, relation))
            if spec.write_mode == "merge":
                _require_merge_key(cursor, table, spec.primary_key)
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
            _insert(cursor, relation, columns, data.to_pylist(), "")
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
                    _insert(cursor, relation, columns, batch_rows, "")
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
            _insert(cursor, relation, columns, records, "")
        return counts

    # merge
    if not records:
        return counts  # SPEC 4.4: an empty merge deletes and inserts nothing
    tail = _upsert_tail(columns, spec.primary_key)
    _insert(cursor, relation, columns, records, tail)
    return counts


def _insert(
    cursor: Any, relation: str, columns: list[str], rows: list[dict[str, Any]], tail: str
) -> None:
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
        params = tuple(_bind(row[column]) for row in chunk for column in columns)
        cursor.execute(f"INSERT INTO {relation} ({names}) VALUES {values}{tail}", params)


def _upsert_tail(columns: list[str], primary_key: tuple[str, ...]) -> str:
    keys = set(primary_key)
    updated = [column for column in columns if column not in keys] or list(columns)
    assignments = ", ".join(
        f"{_quote(column)} = {_UPSERT_ALIAS}.{_quote(column)}" for column in updated
    )
    return f" AS {_UPSERT_ALIAS} ON DUPLICATE KEY UPDATE {assignments}"


def _require_merge_key(cursor: Any, table: str, primary_key: tuple[str, ...]) -> None:
    """Refuse to upsert when no full-column unique index covers the primary key.

    MySQL is the only supported dialect whose upsert fails open: without a
    conflict target, ``ON DUPLICATE KEY UPDATE`` degenerates into plain
    inserts and reruns duplicate rows, while ``ON CONFLICT`` (SQLite,
    DuckDB, PostgreSQL) and ``MERGE`` (SQL Server) raise natively in the
    same situation. One ``information_schema`` read restores parity
    (design.md Decision 3).
    """
    parts = table.split(".")
    if len(parts) >= 2:
        query = (
            "SELECT index_name, column_name FROM information_schema.statistics "
            "WHERE non_unique = 0 AND sub_part IS NULL "
            "AND table_name = %s AND table_schema = %s"
        )
        params: tuple[Any, ...] = (parts[-1], parts[-2])
    else:
        query = (
            "SELECT index_name, column_name FROM information_schema.statistics "
            "WHERE non_unique = 0 AND sub_part IS NULL "
            "AND table_name = %s AND table_schema = DATABASE()"
        )
        params = (parts[-1],)
    cursor.execute(query, params)
    wanted = set(primary_key)
    indexes: dict[str, set[str]] = {}
    for index_name, column_name in cursor.fetchall():
        indexes.setdefault(index_name, set()).add(column_name)
    if not any(columns == wanted for columns in indexes.values()):
        raise ValueError(
            f"write_mode='merge' into {table}: no unique index over primary key "
            f"{primary_key} (full columns, no prefix); found "
            f"{sorted(indexes) or 'none'} — ON DUPLICATE KEY UPDATE would "
            "silently insert duplicate rows on every rerun"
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
                params.append(_bind(value))
        terms.append("(" + " AND ".join(clauses) + ")" if len(clauses) > 1 else clauses[0])
    where = "(" + " OR ".join(terms) + ")" if len(terms) > 1 else terms[0]
    cursor.execute(f"DELETE FROM {relation} WHERE {where}", tuple(params))


def _bind(value: Any) -> Any:
    """Adapt a value for binding: aware datetimes become UTC wall-clock naive."""
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def _create_sql(spec: StreamSpec, relation: str) -> str:
    keys = set(spec.primary_key) if spec.write_mode == "merge" else set()
    definitions = [
        f"{_quote(field.name)} {_sql_type(field, keys)}" for field in spec.schema
    ]
    if spec.write_mode == "merge":
        primary_key = ", ".join(_quote(column) for column in spec.primary_key)
        definitions.append(f"PRIMARY KEY ({primary_key})")
    return f"CREATE TABLE IF NOT EXISTS {relation} (" + ", ".join(definitions) + ")"


def _sql_type(field: pa.Field, primary_key: set[str]) -> str:
    """The declared Arrow → MySQL type mapping (design.md, never inferred)."""
    field_type = field.type
    if pa.types.is_int64(field_type):
        return "BIGINT"
    if pa.types.is_boolean(field_type):
        return "BOOLEAN"
    if pa.types.is_float64(field_type):
        return "DOUBLE"
    if pa.types.is_string(field_type) or pa.types.is_large_string(field_type):
        # TEXT cannot carry PRIMARY KEY/UNIQUE; bound key types instead.
        return "VARCHAR(512)" if field.name in primary_key else "TEXT"
    if isinstance(field_type, (pa.Decimal128Type, pa.Decimal256Type)):
        return f"DECIMAL({field_type.precision},{field_type.scale})"
    if pa.types.is_date32(field_type):
        return "DATE"
    if pa.types.is_timestamp(field_type):
        return "DATETIME(6)"  # StreamSpec guarantees tz='UTC'; stored wall-clock naive
    if pa.types.is_binary(field_type) or pa.types.is_large_binary(field_type):
        return "VARBINARY(800)" if field.name in primary_key else "BLOB"
    raise ValueError(
        f"column {field.name!r}: Arrow type {field_type} has no MySQL mapping "
        "in the declared type table"
    )


def _relation(table: str) -> str:
    """Backtick-quote each part of a 1–3 part table id, validating identifiers."""
    parts = table.split(".")
    if not 1 <= len(parts) <= 3 or not all(_IDENTIFIER.match(part) for part in parts):
        raise ValueError(
            f"invalid MySQL table id {table!r}: expected table, schema.table, or "
            "database.schema.table with [A-Za-z_][A-Za-z0-9_]* parts"
        )
    return ".".join(_quote(part) for part in parts)


def _quote(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def _connect_kwargs(dsn: str) -> dict[str, Any]:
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
        # Transactions are explicit: commit()/rollback() around every load.
        "autocommit": False,
    }
    if parsed.username is not None:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password is not None:
        kwargs["password"] = unquote(parsed.password)
    database = parsed.path.lstrip("/")
    if database:
        kwargs["database"] = unquote(database)
    if parse_qs(parsed.query).get("ssl", [""])[0].lower() == "true":
        # ssl.SSLContext: a default context requires TLS and verifies the
        # server against the system CA store (the dict form is deprecated).
        import ssl

        kwargs["ssl"] = ssl.create_default_context()
    return kwargs
