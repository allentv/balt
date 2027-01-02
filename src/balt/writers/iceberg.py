"""Iceberg writer backed by pyiceberg (optional extra: ``balt-etl[iceberg]``).

All catalog configuration flows through ``catalog_config`` / pyiceberg's own
resolution, so the same code targets Databricks Unity Catalog
(`/api/2.1/unity-catalog/iceberg-rest`), AWS Glue Iceberg REST, local Lakekeeper,
and the Glue Data Catalog.

Writes favor append and filtered partition overwrite (copy-on-write row filters),
never Iceberg v2 equality deletes, so Unity Catalog compatibility holds.
"""

import logging
from collections.abc import Iterator, Mapping
from time import perf_counter

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import And, BooleanExpression, EqualTo, In, IsNull, Or
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform

from balt._log import log_load_completed, table_counts
from balt.contracts import ExtractResult, StreamSpec, as_batch_reader, to_table

__all__ = ["load_iceberg_catalog", "write_iceberg"]

logger = logging.getLogger(__name__)


def load_iceberg_catalog(catalog_name: str, config: Mapping[str, str] | None = None) -> Catalog:
    """Load a pyiceberg catalog from a config dict plus pyiceberg's own resolution.

    The same code, three targets::

        # Databricks Unity Catalog (Iceberg REST endpoint)
        load_iceberg_catalog("uc", {
            "type": "rest",
            "uri": "https://<workspace>.databricks.com/api/2.1/unity-catalog/iceberg-rest",
            "warehouse": "<warehouse-id>", "token": "<pat>"})
        # AWS Glue Data Catalog
        load_iceberg_catalog("glue", {"type": "glue", "region": "us-east-1"})
        # Local Lakekeeper
        load_iceberg_catalog("lakekeeper", {
            "type": "rest", "uri": "http://localhost:8181/iceberg",
            "warehouse": "<warehouse-id>"})

    pyiceberg additionally resolves properties from its config file and
    ``PYICEBERG_CATALOG__<NAME>__<KEY>`` environment variables, so env-only
    deployments pass ``config=None``.
    """
    return load_catalog(catalog_name, **dict(config or {}))


def write_iceberg(
    spec: StreamSpec,
    result: ExtractResult,
    *,
    table: str,
    catalog_name: str = "default",
    catalog_config: Mapping[str, str] | None = None,
    overwrite_filter: BooleanExpression | None = None,
) -> None:
    """Load one extracted stream into the Iceberg table ``table`` (``ns.table``).

    Modes:
    - ``append`` on an unpartitioned table streams straight from the
      ``pa.RecordBatchReader`` (no materialization).
    - ``append`` on a partitioned table, and every ``overwrite(...)`` replacement,
      materialize ``pa.Table.from_batches(...)`` first.
    - ``overwrite_partition`` replaces exactly the partitions present in the load
      (or, with ``overwrite_filter``, the rows it matches — e.g. an expression
      built from the ExtractWindow). Copy-on-write: no equality deletes, so
      Unity Catalog / Glue Iceberg REST / Lakekeeper behave identically. On an
      unpartitioned table it replaces the whole table.
    - ``merge`` is a copy-on-write upsert on ``spec.primary_key``: rows whose key
      appears in the load are replaced, everything else is untouched. Rows with a
      NULL key component are inserted without matching (SQL MERGE semantics).

    A missing table is bootstrapped from ``spec`` first (identity-partitioned
    from ``spec.partition_by``), mirroring the Delta writer's first-load path.
    """
    started = perf_counter()
    catalog = load_iceberg_catalog(catalog_name, catalog_config)
    if not catalog.table_exists(table):
        _create_table(catalog, table, spec)
    tbl = catalog.load_table(table)
    rows, batches = _write_loaded(
        tbl, spec, result, relation=table, overwrite_filter=overwrite_filter
    )
    log_load_completed(logger, table, spec.write_mode, rows, batches, perf_counter() - started)


def _write_loaded(
    tbl: Table,
    spec: StreamSpec,
    result: ExtractResult,
    *,
    relation: str,
    overwrite_filter: BooleanExpression | None,
) -> tuple[int, int]:
    """Run the load's write mode; return its ``(rows, batches)``."""
    if spec.write_mode == "append" and not spec.partition_by:
        reader = as_batch_reader(spec, result)
        rows = 0
        batches = 0

        def counted_batches() -> Iterator[pa.RecordBatch]:
            nonlocal rows, batches
            for batch in reader:
                rows += batch.num_rows
                batches += 1
                logger.debug("load progress relation=%s batch=%d rows=%d", relation, batches, rows)
                yield batch

        try:
            # Count through the stream without altering what pyiceberg
            # consumes: from_batches keeps it a genuine RecordBatchReader.
            tbl.append(pa.RecordBatchReader.from_batches(reader.schema, counted_batches()))
        finally:
            reader.close()
        return rows, batches

    table_data = to_table(spec, result)
    rows, batches = table_counts(table_data)
    if spec.write_mode == "append":
        tbl.append(table_data)
    elif spec.write_mode == "overwrite_partition":
        if table_data.num_rows == 0 and spec.partition_by and overwrite_filter is None:
            return rows, batches  # an empty load cannot name its partitions; never wipe others
        if overwrite_filter is not None:
            tbl.overwrite(table_data, overwrite_filter=overwrite_filter)
        else:
            derived = _partition_filter(spec, table_data)
            if derived is None:
                tbl.overwrite(table_data)  # unpartitioned: whole-table replace
            else:
                tbl.overwrite(table_data, overwrite_filter=derived)
    else:  # merge
        if table_data.num_rows == 0:
            return rows, batches
        filt = _merge_filter(spec, table_data)
        if filt is None:
            tbl.append(table_data)  # every key was NULL: nothing existing can match
        else:
            tbl.overwrite(table_data, overwrite_filter=filt)
    return rows, batches


def _create_table(catalog: Catalog, identifier: str, spec: StreamSpec) -> None:
    """Bootstrap a missing table from ``spec`` (identity-partitioned).

    The table is created from ``spec.schema`` (pyiceberg converts ``pa.Schema``
    inputs itself) and partitioning is then evolved by column name, so field-id
    bookkeeping stays entirely inside pyiceberg.
    """
    tbl = catalog.create_table(identifier, schema=spec.schema)
    if spec.partition_by:
        update = tbl.update_spec()
        for column in spec.partition_by:
            update = update.add_field(column, IdentityTransform())
        update.commit()


def _partition_filter(spec: StreamSpec, table: pa.Table) -> BooleanExpression | None:
    """Predicate matching exactly the partitions present in ``table`` (NULL-safe)."""
    if not spec.partition_by:
        return None
    columns = list(spec.partition_by)
    keys = _distinct_keys(table, columns)
    if not keys:
        return None
    terms = [_key_predicate(columns, key) for key in keys]
    return terms[0] if len(terms) == 1 else Or(*terms)


def _merge_filter(spec: StreamSpec, table: pa.Table) -> BooleanExpression | None:
    """Predicate matching existing rows whose primary key appears in ``table``."""
    columns = list(spec.primary_key)
    keys = [key for key in _distinct_keys(table, columns) if all(v is not None for v in key)]
    if not keys:
        return None
    if len(columns) == 1:
        values = [key[0] for key in keys]
        # pyiceberg's pydantic models expose field-based constructors to type
        # checkers while its runtime API takes the documented positional form.
        if len(values) == 1:
            return EqualTo(columns[0], values[0])  # type: ignore[call-arg, arg-type]
        return In(columns[0], values)  # type: ignore[call-arg, arg-type]
    terms = [_key_predicate(columns, key) for key in keys]
    return terms[0] if len(terms) == 1 else Or(*terms)


def _distinct_keys(table: pa.Table, columns: list[str]) -> list[tuple[object, ...]]:
    rows = table.select(columns).to_pylist()
    return list(dict.fromkeys(tuple(row[column] for column in columns) for row in rows))


def _key_predicate(columns: list[str], values: tuple[object, ...]) -> BooleanExpression:
    clauses: list[BooleanExpression] = []
    for column, value in zip(columns, values, strict=True):
        # positional form is pyiceberg's runtime API; see _merge_filter note
        if value is None:
            clauses.append(IsNull(column))  # type: ignore[call-arg, arg-type]
        else:
            clauses.append(EqualTo(column, value))  # type: ignore[call-arg, arg-type]
    return clauses[0] if len(clauses) == 1 else And(*clauses)
