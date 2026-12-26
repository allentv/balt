# BALT 0.4 Specification

Bounded Arrow Loading Transport (BALT) is a connector contract and writer layer
for loading external data sources into Apache Iceberg, Delta Lake, or raw
object-storage files from existing orchestrators (e.g. Apache Airflow on
Kubernetes), without deploying a separate ingestion control-plane server.

This document specifies **BALT 0.4**. The key words MUST, SHOULD, and MAY are to
be interpreted as described in RFC 2119.

## 1. Data plane

1.1 The data plane of every stream MUST map 1:1 onto the Arrow IPC streaming
    format: one Schema message followed by zero or more RecordBatch messages.

1.2 Every stream MUST be declared by a `StreamSpec` carrying a fixed
    `pa.Schema`. Each RecordBatch produced for that stream MUST satisfy
    `batch.schema.equals(spec.schema, check_metadata=False)`.

1.3 Every `pa.TimestampType` field in a stream schema MUST use `tz="UTC"`.
    `StreamSpec` construction MUST raise `ValueError` otherwise.

1.4 An `ExtractResult` MUST be either:

    - an `Iterator[pa.RecordBatch]`, or
    - an `ArrowStreamExportable`: an object exposing
      `__arrow_c_stream__(requested_schema: object | None = None) -> object`
      (the Arrow PyCapsule Interface).

1.5 Consumers MUST accept both forms through `as_batch_reader(spec, result)`,
    which adapts PyCapsule exporters with `pa.RecordBatchReader.from_stream`
    (zero copy) and iterators with
    `pa.RecordBatchReader.from_batches(spec.schema, ...)`.

1.6 A zero-row extraction MUST still yield a valid stream: a reader whose
    schema is `spec.schema` and which yields zero RecordBatches.

1.7 Extractors implemented in other languages (Rust via PyO3) MUST be able to
    participate by exposing `__arrow_c_stream__` alone; no Python-side
    materialization is REQUIRED.

## 2. Control contract

2.1 A connector MUST structurally implement the `Connector` protocol:

    - `name: str`
    - `streams() -> tuple[StreamSpec, ...]`
    - `extract(stream: str, window: ExtractWindow) -> ExtractResult`

    No base class and no global plugin registry are defined; conformance is
    structural.

2.2 `streams()` MUST return at least one stream, and stream names MUST be
    unique within a connector.

2.3 `StreamSpec.write_mode` MUST be one of `append`, `overwrite_partition`,
    or `merge`.

2.4 `write_mode="merge"` MUST specify a non-empty `primary_key`.

2.5 `primary_key` and `partition_by` entries MUST name fields of the declared
    schema; construction MUST raise `ValueError` otherwise.
2.6 A connector MUST derive its source projection from the declared
    `StreamSpec` schema: extraction reads exactly the declared columns, and
    source columns that are not declared MUST NOT appear in the output.
2.7 When a column declared by a stream does not exist in the source (dropped
    or renamed), `extract` MUST raise an error identifying the stream and the
    column. Emitting substitute values (e.g. NULLs) or an empty result in its
    place is NOT permitted. Record-level absence of a declared nullable field
    from some individual records is a NULL value, not a missing column.
2.8 When source values for a declared column cannot be represented in the
    declared Arrow type, `extract` MUST raise rather than emit batches whose
    column types differ from `StreamSpec.schema`.

## 3. Window semantics (UTC)

3.1 An `ExtractWindow` denotes the half-open interval `[start, end)`.

3.2 `start` and `end` MUST be timezone-aware (`tzinfo` is not `None` and
    `utcoffset()` is not `None`), and `end` MUST be greater than `start`.
    Construction MUST raise `ValueError` otherwise.

3.3 A connector MUST derive every extraction bound from its `window`
    argument. Reading wall-clock time (`datetime.now()`) inside `extract()` to
    decide bounds is NOT permitted.

3.4 `partition_column`, when set, names the stream column that the
    orchestrator's partition cadence keys on (for Airflow, typically the
    `data_interval_start` day of the window).

## 4. Idempotent rerun expectations

4.1 Re-running `extract` + write for the same window against an unchanged
    source MUST converge to the same table state for `overwrite_partition`
    (partitions replaced) and `merge` (keys upserted).

4.2 `append` streams are at-least-once: a re-run MAY duplicate rows. Appends
    SHOULD only be used where duplicates are tolerable or removed downstream.

4.3 Iceberg writers MUST NOT write Iceberg v2 equality deletes. Overwrite and
    merge MUST be expressed as predicate-based copy-on-write so Unity Catalog,
    AWS Glue Iceberg REST, and Lakekeeper behave identically.

4.4 An empty (zero-row) load into a stream with `partition_by` declared and no
    explicit overwrite predicate MUST be a no-op: unrelated partitions MUST
    NOT be deleted. An explicit predicate with an empty load MUST clear the
    rows it matches. `overwrite_partition` on an unpartitioned stream replaces
    the whole table.

## 5. Writers

5.1 Writers MUST adapt the `ExtractResult` through `as_batch_reader` (or an
    equivalent validated conversion) before writing.

5.2 The Iceberg writer MUST load catalogs through
    `pyiceberg.catalog.load_catalog(...)` with caller-supplied configuration
    (dict and/or environment) so identical code targets Databricks Unity
    Catalog, AWS Glue Iceberg REST, and Lakekeeper. Unpartitioned `append`
    MUST stream directly from the `pa.RecordBatchReader`; partitioned appends
    and filtered `overwrite(...)` replacements MUST materialize
    `pa.Table.from_batches(...)` first.

5.3 The Delta writer MUST support `append`, predicated partition overwrite,
    and `merge` on `spec.primary_key`, forwarding `storage_options` (including
    S3 locking settings) verbatim to delta-rs.

5.4 The file writers MUST produce Parquet, CSV, and JSONL using pyarrow.

5.5 Connectors MUST remain destination-agnostic: connector modules MUST NOT
    import pyiceberg, deltalake, Airflow, or cloud SDKs.
5.6 Relational and embedded writers (SQLite, DuckDB, PostgreSQL, MySQL,
    SQL Server) MUST implement the stream's `write_mode` on a target table
    derived from `StreamSpec.schema`:
    - `append` inserts rows;
    - `overwrite_partition` deletes rows matching an explicit predicate, or
      matching the load's distinct partition values when no predicate is
      given, before inserting; with `partition_by` declared the delete is
      restricted to those partition values, and without `partition_by` it
      replaces the whole table;
    - `merge` upserts on `spec.primary_key`.
5.7 Relational writers MUST create a missing target table from
    `StreamSpec.schema` before writing and MUST NOT infer or add columns
    from the loaded data. The empty-load rules of 4.4 apply unchanged to
    every destination.
5.8 Relational writers MUST apply the row changes of one load atomically:
    deletes and inserts MUST commit together or not at all, so a failed
    load never leaves partially written rows. Database drivers MUST be
    imported lazily behind an optional extra (SQLite needs none), and
    connection settings MUST come from arguments, never hardcoded.

5.9 The Snowflake writer MUST implement `write_mode` natively: `append`
    inserts rows in paged multi-row statements; `overwrite_partition` deletes
    rows matching an explicit predicate, or the load's distinct partition
    values when no predicate is given (the whole table when `partition_by` is
    empty), before inserting; `merge` upserts on `spec.primary_key` with
    Snowflake's native `MERGE INTO`. A missing target table MUST be created
    from `StreamSpec.schema` with a declared Arrow-to-Snowflake type mapping
    and MUST NOT be inferred from the data; the empty-load rules of 4.4 apply
    unchanged. The deletes and inserts of one load MUST commit in a single
    transaction or roll back together, so a failed load never leaves
    partially written rows. The driver MUST be imported lazily behind the
    `snowflake` extra, and connection settings MUST come from arguments only.

5.10 The BigQuery writer MUST implement `write_mode` with load and DML jobs:
     `append` uses a write-append load job; `overwrite_partition` runs a DML
     delete job for an explicit predicate, truncate-load job(s) for the
     affected partitions when no predicate is given, and a whole-table
     truncate-load when `partition_by` is empty; `merge` stages the rows with
     a load job and upserts on `spec.primary_key` with one DML `MERGE` job. A
     missing target table MUST be created from `StreamSpec.schema` with a
     declared Arrow-to-BigQuery type mapping and partitioning from
     `spec.partition_by`, never inferred from the data; the empty-load rules
     of 4.4 apply at job granularity. The jobs of one load MUST run in order
     (delete before insert), each job applies atomically, and a failure
     leaves the affected partitions unchanged or cleared so re-running the
     load converges per 4.1. The client MUST be imported lazily behind the
     `bigquery` extra, with project/table/location from arguments and
     credentials from Application Default Credentials, never hardcoded.

5.11 The ClickHouse writer MUST implement `write_mode` natively: `append`
     inserts rows; `overwrite_partition` deletes matching rows with a
     synchronous mutation (`mutations_sync: 1`) for an explicit predicate
     and otherwise drops the load's partitions (`DROP PARTITION`) or the
     whole table when `partition_by` is empty, before inserting; `merge`
     upserts through a `ReplacingMergeTree` table ordered by
     `spec.primary_key`, deduplicating eventually — converged rows read back
     as one row per key, and reading with `FINAL` yields that dedup
     immediately. A missing target table MUST be created from
     `StreamSpec.schema` with a declared Arrow-to-ClickHouse type mapping
     and engine, order key, and partitioning derived from the spec, never
     inferred from the data; the empty-load rules of 4.4 apply at statement
     granularity. Each statement MUST apply atomically and every delete MUST
     complete synchronously before any insert; delete-then-insert is not
     transactional as a whole, so a failure leaves the affected partitions
     cleared rather than partially written and re-running the load converges
     per 4.1. The driver MUST be imported lazily behind the `clickhouse`
     extra, and the DSN MUST come from arguments only.

## 6. CLI adapters

6.1 Adapters wrapping third-party vendor CLIs MUST resolve the binary with
    `shutil.which` at call time (never at import time) and raise
    `FileNotFoundError` naming the missing binary.

6.2 Intermediate CLI dumps MUST live in a `tempfile.TemporaryDirectory` so
    scratch files are removed on success and failure.

6.3 Adapters MUST support an explicit subprocess timeout, and MUST include
    captured stderr when raising on a non-zero exit code.

## 7. Versioning

7.1 This document is BALT 0.4. During 0.x, additive contract changes increment
    the minor version; incompatible changes to §1–§4 increment the minor
    version too and MUST be called out in the changelog. Implementations MAY
    reject unknown minor versions at load time.

7.2 The package core MUST depend only on `pyarrow>=17.0.0`. Destination SDKs
    are optional extras (`balt-etl[iceberg]`, `balt-etl[delta]`, `balt-etl[all]`) and
    MUST NOT be imported by `balt`, `balt.contracts`, `balt.testing`, or
    connector modules.
