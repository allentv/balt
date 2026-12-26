# Design

## Context

`balt.writers` holds plain writer functions — no writer protocol in
`balt.contracts`, SPEC 5.1–5.8 define obligations for the existing
destinations. The BigQuery source connector
(`src/balt/connectors/bigquery/`) established the patterns reused here:
lazy SDK import behind the `bigquery` extra (ADR 0003's forcing case),
`dataset.table` / `project.dataset.table` table references, ADC
credentials, and an injectable client seam for tests. Its archived design
deferred `balt.writers.bigquery` explicitly and this change picks that up
(see proposal.md — Why). The load algorithm follows the relational
writers' shape (archived `2026-12-26-add-relational-writers` design), but
BigQuery's job model forces two spec-level differences: atomicity is
job-level, not transactional, and jobs (not statements) are the units the
§4.4 empty-load rules gate.

## Goals / Non-Goals

**Goals:**

- Same write-mode vocabulary and §4.4 semantics as every other writer,
  expressed with the cheapest native BigQuery job per mode (load jobs and
  DML query jobs only).
- An honest job-level atomicity definition written into the new
  `writers/bigquery` capability instead of inheriting §5.8's
  transactional promise that BigQuery cannot keep.
- Fake-client tests asserting job configs, job ordering, and DML text
  (house pattern: the connector's `client_factory`).

**Non-Goals:**

- No writer protocol/base class; no changes to existing writers or the
  BigQuery connector.
- No pandas — `load_table_from_dataframe` is rejected (Decision 3); no
  new extras or dependencies (ADR 0001: core stays `pyarrow` +
  `pydantic-settings`).
- No BigQuery Storage API, federated queries, BI Engine, table
  snapshots/clones, or `require_partition_filter` policy management.
- No `BALT_BIGQUERY_*` env reads — arguments only; credentials are ADC,
  exactly like the connector (credentials are never a setting there
  either).
- No live integration test — no BigQuery container exists (same posture
  as the connector); no compose service.

## Decisions

1. **Signature and client acquisition:**

   ```python
   write_bigquery(spec, result, *, table, predicate=None,
                  project=None, location=None)
   ```

   `table` is `dataset.table` or `project.dataset.table` (the
   `BigQueryStream` shape), parts validated `[A-Za-z_][A-Za-z0-9_]*`;
   `project`/`location` default the client (ADC project / job location);
   `predicate` is a raw SQL boolean fragment used only in
   `overwrite_partition` (caller owns its literals) — same rule as
   `write_delta`/`write_postgres`. The module-level `_client(project,
   location)` seam lazily imports `google.cloud.bigquery` and builds
   `Client(...)` from ADC; tests monkeypatch it, mirroring the
   connector's `client_factory`. Missing argument → `ValueError` naming
   it.

2. **Load path: Arrow → Parquet temp file → `load_table_from_file`**
   (this corrects the initial research note; verified against the
   installed SDK): `google-cloud-bigquery` 3.47.2 exposes only
   `load_table_from_dataframe`, `load_table_from_file`,
   `load_table_from_json`, `load_table_from_uri` — there is **no**
   `load_table_from_arrow` (confirmed by introspection of the installed
   client), and `load_table_from_dataframe` requires pandas, which the
   `bigquery` extra does not carry and which ADR 0001 keeps out of core.
   The writer materializes via `to_table` (all modes need the data for
   partition-distinct/empty-load decisions; a temp file makes batch
   streaming irrelevant), writes one Parquet file into a
   `tempfile.TemporaryDirectory` (cleaned on success and failure, per the
   repo's tempfile rule), and calls `load_table_from_file` with
   `source_format = PARQUET`, an explicit `job_config.schema` from the
   declared Arrow→BigQuery map (never autodetect), and the mode's write
   disposition. Rejected: `load_table_from_json` (slow, type lossy),
   CSV files (type lossy), building the REST upload by hand.

3. **Arrow → BigQuery type map** (declared, never inferred — SPEC 5.7):

   | Arrow | BigQuery |
   |---|---|
   | `int64` | `INTEGER` |
   | `bool` | `BOOLEAN` |
   | `float64` | `FLOAT` |
   | `string` | `STRING` |
   | `decimal(p,s)` | `NUMERIC(p,s)` |
   | `date32` | `DATE` |
   | `timestamp(tz=UTC)` | `TIMESTAMP` (UTC instants) |
   | `binary` | `BYTES` |

   Table creation uses `client.create_table(..., exists_ok=True)` with
   explicit `SchemaField`s and `TimePartitioning` on the first
   `spec.partition_by` column (day granularity — the windowed-load house
   case) when `partition_by` is declared. A pre-existing table whose
   schema lacks a declared column makes the load job's schema validation
   fail loudly (the spec's "database error surfaces" branch).

4. **Write mode → job mapping** (each row lists jobs, in order):

   | Mode | Jobs |
   |---|---|
   | `append` | one load job, `WRITE_APPEND` |
   | `overwrite_partition`, no predicate, partitioned | one `WRITE_TRUNCATE` load job per affected partition targeting the `table$YYYYMMDD` decorator when the partition column is day-partitionable; otherwise one delete-by-partition-values query job + one `WRITE_APPEND` load job |
   | `overwrite_partition` + predicate | one DML `DELETE ... WHERE <predicate>` query job, then one load job |
   | `overwrite_partition` unpartitioned | one `WRITE_TRUNCATE` load job on the base table (runs even when empty — truncation is the semantics) |
   | `merge` | one load job into a staging table (`<table>__balt_staging`, same dataset), then one DML `MERGE INTO ... USING <staging> ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT` on `spec.primary_key`; staging dropped best-effort in `finally` |

   The decorator path makes the common partition overwrite a **single**
   atomic job; the delete+load fallback keeps non-day partitioning
   correct. Identifiers in DML statements are backtick-quoted; load-job
   destinations use the dotted form.

5. **Atomicity is job-level** (the new SPEC.md subsection): BigQuery has
   no cross-job transaction, so the contract promises what the service
   actually offers — every data-changing job is atomic, jobs of one load
   are ordered (delete before insert), and a failure between jobs leaves
   affected partitions unchanged or cleared, never partially written;
   rerun converges per §4.1 (delete is idempotent, truncate-load
   replaces). Alternatives considered: (a) claim full load-level
   atomicity by staging everything and swapping — rejected: BigQuery has
   no atomic swap primitive for arbitrary predicates, so the claim would
   be false; (b) one multi-statement DML transaction wrapping
   delete+insert — rejected: still requires the staging load job, adds a
   transaction surface for little gain, and the honest job-level
   statement is simpler to test. `MERGE` keeps strong semantics because
   the target changes in exactly one job.

6. **Empty-load handling**: the writer derives the job plan from the
   materialized table (zero rows?) plus predicate/`partition_by`, then
   runs only the jobs §4.4 requires — no job is issued for an empty
   partitioned overwrite without predicate, the delete job still runs
   for an empty predicated overwrite, and the whole-table
   `WRITE_TRUNCATE` runs even for an empty unpartitioned load (if the
   installed client rejects a zero-row Parquet source for truncate, fall
   back to a DML `TRUNCATE TABLE` query job and record the chosen path in
   the module docstring).

7. **Tests**: monkeypatch `_client()` with a fake client recording
   `load_table_from_file` calls (job_config write disposition,
   destination, schema fields, source bytes are valid Parquet), `query`
   calls (DML text), `create_table` calls (schema + partitioning), and
   call order (each job "completes" before the next starts — the fake
   `.result()` gate). Cover: fresh-table creation, all mode job plans,
   §4.4 branches, job-level atomicity ordering, missing-argument errors,
   lazy import. No live BigQuery test (no container — same as the
   connector).

## Risks / Trade-offs

- **Weaker atomicity than relational writers** → mitigated by stating it
  explicitly in the spec (job-level), ordering jobs delete-first, and
  §4.1 rerun convergence; never a partially written partition.
- **Partition decorator assumptions** → only used when the partition
  column is day-partitionable; the delete+load fallback covers other
  cases, so behavior stays correct (just two jobs instead of one).
- **Staging table leftovers on a failed merge** → dropped best-effort in
  `finally`; a leftover staging table is inert and overwritten by the
  next merge load.
- **Temp Parquet files for very large loads** → bounded by
  `TemporaryDirectory` cleanup; per-load materialization is already the
  house posture for non-append modes.

## Migration / Follow-ups

Existing pipelines unaffected (purely additive). Possible follow-ups:
`load_table_from_json`-free streaming for huge appends (per-batch load
jobs), integration test against a BigQuery emulator if one reaches
parity.
