"""Delta Lake writer backed by deltalake (delta-rs) (optional extra: ``balt-etl[delta]``).

Supports append, predicated partition overwrite, and merge on
``spec.primary_key``. ``storage_options`` is forwarded verbatim to every
delta-rs call, including S3-compatible locking settings.
"""

import logging
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
from time import perf_counter

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, to_table

__all__ = ["write_delta"]

logger = logging.getLogger(__name__)


def write_delta(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    location: str,
    predicate: str | None = None,
    storage_options: Mapping[str, str] | None = None,
    partition_by: Sequence[str] | None = None,
) -> None:
    """Load one extracted stream into the Delta table at ``location``.

    Modes:
    - ``append``: ``write_deltalake(..., mode="append")``.
    - ``overwrite_partition``: predicated overwrite — rows matching ``predicate``
      (or a predicate derived from the distinct partition values in the load) are
      deleted, then the load is inserted. An empty load with an explicit
      ``predicate`` therefore clears those partitions (idempotent rerun); an empty
      load without one is a no-op on partitioned tables and a whole-table replace
      on unpartitioned ones.
    - ``merge``: ``DeltaTable.merge`` upsert keyed on ``spec.primary_key``
      (``target.<key> = source.<key>``).

    ``storage_options`` is forwarded verbatim, e.g. for an S3-compatible store
    with conditional-put locking::

        {"aws_s3_locking_provider": "s3:conditional-put",
         "dynamodbTableName": "delta-locks",
         "AWS_ENDPOINT": "http://localhost:9000",
         "AWS_ALLOW_HTTP": "true"}
    """
    started = perf_counter()
    columns = list(spec.partition_by if partition_by is None else partition_by)
    options = dict(storage_options) if storage_options else None
    table_data = to_table(spec, result)
    _write_loaded(
        spec, table_data, location=location, predicate=predicate, options=options, columns=columns
    )
    rows, batches = table_counts(table_data)
    log_load_completed(logger, location, spec.write_mode, rows, batches, perf_counter() - started)


def _write_loaded(
    spec: StreamSpec,
    table_data: pa.Table,
    *,
    location: str,
    predicate: str | None,
    options: dict[str, str] | None,
    columns: list[str],
) -> None:
    """Apply the load's write mode to the already-materialized data."""
    exists = DeltaTable.is_deltatable(location, storage_options=options)

    if not exists:
        # First load: writing the data IS the correct end state for every mode
        # (nothing to delete for overwrite_partition, nothing to merge).
        write_deltalake(
            location,
            table_data,
            mode="append",
            partition_by=columns or None,
            storage_options=options,
        )
        return

    if spec.write_mode == "append":
        write_deltalake(location, table_data, mode="append", storage_options=options)
        return

    if spec.write_mode == "overwrite_partition":
        if table_data.num_rows == 0 and columns and predicate is None:
            return  # cannot name the partitions an empty load targets
        derived = predicate if predicate is not None else _partition_predicate(spec, table_data)
        write_deltalake(
            location,
            table_data,
            mode="overwrite",
            predicate=derived,
            storage_options=options,
        )
        return

    # merge
    if table_data.num_rows == 0:
        return
    merge_predicate = " AND ".join(f"target.{key} = source.{key}" for key in spec.primary_key)
    delta_table = DeltaTable(location, storage_options=options)
    (
        delta_table.merge(
            source=table_data,
            predicate=merge_predicate,
            source_alias="source",
            target_alias="target",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )


def _partition_predicate(spec: StreamSpec, table: pa.Table) -> str | None:
    """SQL predicate matching exactly the partitions present in ``table``."""
    if not spec.partition_by:
        return None
    columns = list(spec.partition_by)
    rows = table.select(columns).to_pylist()
    keys = list(dict.fromkeys(tuple(row[column] for column in columns) for row in rows))
    if not keys:
        return None
    terms = [_key_predicate_sql(columns, key) for key in keys]
    return "(" + " OR ".join(terms) + ")" if len(terms) > 1 else terms[0]


def _key_predicate_sql(columns: list[str], values: tuple[object, ...]) -> str:
    clauses = [
        f"{column} IS NULL"
        if value is None
        else f"{column} = {_sql_literal(value)}"
        for column, value in zip(columns, values, strict=True)
    ]
    return "(" + " AND ".join(clauses) + ")" if len(clauses) > 1 else clauses[0]


def _sql_literal(value: object) -> str:
    """Render a Python value as a SQL literal, quoting strings safely."""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"
