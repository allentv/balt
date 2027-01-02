"""BigQuery writer: load one stream into a table with load and DML jobs.

Requires the optional ``bigquery`` extra (``pip install "balt-etl[bigquery]"``);
``google.cloud.bigquery`` is imported lazily inside the write call so importing
``balt.writers`` never pulls it, and a missing extra raises an error naming
``balt-etl[bigquery]``. Project, table, and location come only from function
arguments; credentials come from Application Default Credentials exactly like
the read connector and are never hardcoded.

Load path — verified against the installed SDK (google-cloud-bigquery 3.47.2):
the client exposes only ``load_table_from_dataframe``, ``load_table_from_file``,
``load_table_from_json``, and ``load_table_from_uri`` — there is **no**
``load_table_from_arrow`` (confirmed by introspecting ``Client`` in the
installed package), and ``load_table_from_dataframe`` would require pandas,
which the ``bigquery`` extra does not carry (ADR 0001 keeps core to pyarrow +
pydantic-settings). The writer therefore materializes with ``to_table`` (every
mode needs the rows for its empty-load and partition decisions), writes one
Parquet file inside a ``tempfile.TemporaryDirectory`` (cleaned on success and
failure alike), and calls ``load_table_from_file`` with
``source_format=PARQUET``, an explicit ``job_config.schema`` from the declared
Arrow-to-BigQuery type map (never autodetect), and the mode's write
disposition. The declared map: ``int64`` -> ``INTEGER``, ``bool`` ->
``BOOLEAN``, ``float64`` -> ``FLOAT``, ``string`` -> ``STRING``,
``decimal(p,s)`` -> ``NUMERIC(p,s)``, ``date32`` -> ``DATE``,
``timestamp(tz=UTC)`` -> ``TIMESTAMP`` (UTC instants), ``binary`` ->
``BYTES``. A missing table is created from ``spec.schema`` with that map plus
``TimePartitioning`` on the first ``spec.partition_by`` column — never
inferred from data; a declared column an existing table lacks fails the load
job's schema validation loudly.

``write_mode`` maps onto native BigQuery jobs; each submitted job is awaited
with ``.result()`` before the next job starts (SPEC 5.10 job order):

- ``append``: one write-append load job; an empty load runs no jobs.
- ``overwrite_partition``: with an explicit ``predicate``, one DML
  ``DELETE ... WHERE <predicate>`` job (it runs even when the load is empty)
  then an append load; without a predicate, one ``WRITE_TRUNCATE`` load per
  affected ``table$YYYYMMDD`` partition decorator when the partition column is
  day-partitionable, each load carrying exactly that partition's rows (the
  service rejects a decorator that does not match the column values) —
  otherwise a DML delete over the load's distinct partition tuples plus an
  append load (also the path for NULL partition values, which no day
  decorator names); and a whole-table ``WRITE_TRUNCATE`` load when
  ``partition_by`` is empty, which runs even when the load is empty because
  truncation is the semantics.
- ``merge``: a ``WRITE_TRUNCATE`` load into ``<table>__balt_staging``, then
  one DML ``MERGE`` job on ``spec.primary_key``; the staging table is dropped
  best-effort in a ``finally`` (a leftover staging table is inert and is
  overwritten by the next merge load).

Empty loads follow SPEC 4.4 at job granularity: an empty partitioned
overwrite without a predicate runs no jobs (unrelated partitions survive), an
explicit predicate still runs its delete, and empty ``append``/``merge`` run
no data jobs. The empty whole-table overwrite runs a DML ``TRUNCATE TABLE``
query job instead of a zero-row ``WRITE_TRUNCATE`` load — the design.md
Decision 6 fallback, recorded here as required: with no live BigQuery service
in the test posture to accept or reject a zero-row Parquet source, DML
``TRUNCATE`` needs no source file and applies atomically on its own.

Atomicity is job-level (SPEC 5.10), not transactional: BigQuery has no
cross-job transaction, so every data-changing job applies atomically, the
jobs of one load run in order (delete before insert), and a failure between
jobs leaves the affected partitions unchanged or cleared — never partially
written — with re-runs converging per SPEC 4.1 (delete and truncate-load both
replace).
"""

import logging
import os
import re
import tempfile
from datetime import date, datetime
from time import perf_counter
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, to_table

__all__ = ["write_bigquery"]

logger = logging.getLogger(__name__)

_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_STAGING_SUFFIX = "__balt_staging"


def _sdk() -> Any:
    """Import the BigQuery SDK on first use; a missing extra names the target."""
    try:
        import google.cloud.bigquery as bigquery
    except ImportError as exc:
        raise ImportError(
            "the bigquery writer requires google-cloud-bigquery; install it with "
            'pip install "balt-etl[bigquery]"'
        ) from exc
    return bigquery


def _client(project: str | None, location: str | None) -> Any:
    """Build the ADC-backed client; this is the lazy seam tests monkeypatch."""
    return _sdk().Client(project=project, location=location)


def write_bigquery(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    table: str,
    predicate: str | None = None,
    project: str | None = None,
    location: str | None = None,
) -> None:
    """Load one extracted stream into the BigQuery table ``table`` (2-3 parts).

    ``table`` is ``dataset.table`` or ``project.dataset.table``;
    ``predicate`` is a raw SQL boolean fragment (caller owns its literals) and
    is used only by ``overwrite_partition``. See the module docstring for the
    write-mode job map, empty-load rules, job-level atomicity, and the lazy
    client/ADC contract.
    """
    started = perf_counter()
    parts = _table_parts(table)
    client = _client(project, location)
    bigquery = _sdk()
    data = to_table(spec, result)
    _ensure_table(bigquery, client, spec, ".".join(parts))
    _load(bigquery, client, spec, data, predicate, parts)
    rows, batches = table_counts(data)
    log_load_completed(logger, table, spec.write_mode, rows, batches, perf_counter() - started)


def _table_parts(table: str) -> list[str]:
    """Validate ``dataset.table`` / ``project.dataset.table``, returning its parts."""
    parts = (table or "").split(".")
    if len(parts) not in (2, 3) or not all(_IDENT.match(part) for part in parts):
        raise ValueError(
            f"invalid BigQuery table {table!r}: expected dataset.table or "
            "project.dataset.table with names matching [A-Za-z_][A-Za-z0-9_]* "
            "(the 'table' argument)"
        )
    return parts


def _load(
    bigquery: Any,
    client: Any,
    spec: StreamSpec,
    data: pa.Table,
    predicate: str | None,
    parts: list[str],
) -> None:
    """Run the jobs of one load in order, each waited to completion."""
    dotted = ".".join(parts)
    backticked = ".".join(f"`{part}`" for part in parts)
    rows = data.num_rows

    if spec.write_mode == "append":
        if rows:
            _load_jobs(bigquery, client, spec, data, [(dotted, bigquery.WriteDisposition.WRITE_APPEND)])
        return

    if spec.write_mode == "merge":
        if not rows:
            return
        staging_parts = [*parts[:-1], parts[-1] + _STAGING_SUFFIX]
        staging = ".".join(staging_parts)
        staging_backticked = ".".join(f"`{part}`" for part in staging_parts)
        try:
            _load_jobs(bigquery, client, spec, data, [(staging, bigquery.WriteDisposition.WRITE_TRUNCATE)])
            _run_query(client, _merge_sql(backticked, staging_backticked, spec))
        finally:
            _drop_table(client, staging)
        return

    # overwrite_partition: replace first (SPEC 4.4 at job granularity), then load.
    if predicate is not None:
        _run_query(client, f"DELETE FROM {backticked} WHERE {predicate}")
        if rows:
            _load_jobs(bigquery, client, spec, data, [(dotted, bigquery.WriteDisposition.WRITE_APPEND)])
        return
    if not spec.partition_by:
        if rows:
            _load_jobs(bigquery, client, spec, data, [(dotted, bigquery.WriteDisposition.WRITE_TRUNCATE)])
        else:
            _run_query(client, f"TRUNCATE TABLE {backticked}")  # Decision 6: DML, no zero-row source
        return
    if not rows:
        return  # an empty load cannot name its partitions; unrelated partitions survive (4.4)
    grouped = _by_day(data, spec.partition_by[0])
    if grouped is not None:
        for day, rows_of_the_day in grouped.items():
            _load_jobs(
                bigquery,
                client,
                spec,
                rows_of_the_day,
                [(f"{dotted}${day:%Y%m%d}", bigquery.WriteDisposition.WRITE_TRUNCATE)],
            )
        return
    _run_query(client, _partition_delete(backticked, spec, data))
    _load_jobs(bigquery, client, spec, data, [(dotted, bigquery.WriteDisposition.WRITE_APPEND)])


def _load_jobs(bigquery: Any, client: Any, spec: StreamSpec, data: pa.Table, jobs: list[tuple[str, Any]]) -> None:
    """Stage one Parquet file, then run each load job to completion in order."""
    schema = _bq_schema(bigquery, spec.schema)
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "load.parquet")
        pq.write_table(data, path)
        with open(path, "rb") as source:
            for destination, disposition in jobs:
                config = bigquery.LoadJobConfig(
                    source_format=bigquery.SourceFormat.PARQUET,
                    write_disposition=disposition,
                    schema=schema,
                )
                client.load_table_from_file(source, destination=destination, job_config=config, rewind=True).result()


def _run_query(client: Any, sql: str) -> None:
    """Submit one DML job and wait for it before the next job may start."""
    client.query(sql).result()


def _drop_table(client: Any, dotted: str) -> None:
    """Best-effort staging cleanup; a leftover staging table is inert."""
    try:
        client.delete_table(dotted, not_found_ok=True)
    except Exception:  # cleanup must never mask the load's own outcome
        pass


def _ensure_table(bigquery: Any, client: Any, spec: StreamSpec, dotted: str) -> None:
    """Create the missing target from the declared schema; never from data."""
    reference = bigquery.TableReference.from_string(dotted, default_project=client.project)
    table = bigquery.Table(reference, schema=_bq_schema(bigquery, spec.schema))
    if spec.partition_by:
        table.time_partitioning = bigquery.TimePartitioning(field=spec.partition_by[0])
    client.create_table(table, exists_ok=True)


def _bq_schema(bigquery: Any, schema: pa.Schema) -> list[Any]:
    return [_schema_field(bigquery, field) for field in schema]


def _schema_field(bigquery: Any, field: pa.Field) -> Any:
    """Map a declared Arrow field onto its BigQuery column type."""
    arrow_type = field.type
    name: str
    extra: dict[str, Any] = {}
    if pa.types.is_int64(arrow_type):
        name = "INTEGER"
    elif pa.types.is_boolean(arrow_type):
        name = "BOOLEAN"
    elif pa.types.is_float64(arrow_type):
        name = "FLOAT"
    elif pa.types.is_string(arrow_type):
        name = "STRING"
    elif pa.types.is_decimal(arrow_type):
        name = "NUMERIC"
        extra = {"precision": arrow_type.precision, "scale": arrow_type.scale}
    elif pa.types.is_date32(arrow_type):
        name = "DATE"
    elif pa.types.is_timestamp(arrow_type):
        name = "TIMESTAMP"
    elif pa.types.is_binary(arrow_type):
        name = "BYTES"
    else:
        raise ValueError(
            f"stream {field.name!r}: Arrow type {arrow_type} has no BigQuery mapping "
            "(declared types: int64, bool, float64, string, decimal, date32, "
            "timestamp[UTC], binary)"
        )
    mode = "NULLABLE" if field.nullable else "REQUIRED"
    return bigquery.SchemaField(field.name, name, mode=mode, **extra)


def _by_day(data: pa.Table, column: str) -> dict[date, pa.Table] | None:
    """Rows grouped by UTC day of ``column``, or None when no ``$YYYYMMDD`` decorator names them.

    Each decorator load must carry exactly that partition's rows: on a
    time-unit column-partitioned table BigQuery rejects a decorator whose id
    does not match the data being written.
    """
    arrow_type = data.schema.field(column).type
    if not (pa.types.is_date32(arrow_type) or pa.types.is_timestamp(arrow_type)):
        return None
    positions: dict[date, list[int]] = {}
    for index, value in enumerate(data.column(column).to_pylist()):
        if value is None:
            return None  # NULL partition values have no day decorator
        day = value.date() if isinstance(value, datetime) else value
        positions.setdefault(day, []).append(index)
    return {day: data.take(indices) for day, indices in sorted(positions.items())}


def _partition_delete(backticked: str, spec: StreamSpec, data: pa.Table) -> str:
    """DML delete of the OR-of-ANDs of the load's distinct partition tuples."""
    columns = list(spec.partition_by)
    rows = data.select(columns).to_pylist()
    distinct = list(dict.fromkeys(tuple(row[column] for column in columns) for row in rows))
    clauses = [
        "("
        + " AND ".join(f"`{column}` {_condition(value)}" for column, value in zip(columns, values, strict=True))
        + ")"
        for values in distinct
    ]
    return f"DELETE FROM {backticked} WHERE " + " OR ".join(clauses)


def _condition(value: Any) -> str:
    if value is None:
        return "IS NULL"
    return f"= {_literal(value)}"


def _literal(value: Any) -> str:
    """SQL literal for one partition value (bool must precede int: bool subclasses int)."""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, int | float):
        return str(value)
    raise ValueError(f"partition value of type {type(value).__name__} has no BigQuery SQL literal")


def _merge_sql(target: str, staging: str, spec: StreamSpec) -> str:
    """One DML MERGE upserting staging rows into the target on the primary key."""
    columns = list(spec.schema.names)
    keys = list(spec.primary_key)
    on = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    sql = f"MERGE INTO {target} AS t USING {staging} AS s ON {on}"
    updatable = [column for column in columns if column not in keys]
    if updatable:
        assignments = ", ".join(f"`{column}` = s.`{column}`" for column in updatable)
        sql += f" WHEN MATCHED THEN UPDATE SET {assignments}"
    inserted = ", ".join(f"`{column}`" for column in columns)
    values = ", ".join(f"s.`{column}`" for column in columns)
    return sql + f" WHEN NOT MATCHED THEN INSERT ({inserted}) VALUES ({values})"
