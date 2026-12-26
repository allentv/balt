# Proposal

## Why

balt reads BigQuery (the archived `add-bigquery-connector` change — the
forcing case for ADR 0003), but teams that use BigQuery as their serving
layer must hand-write the load back, duplicating the window/idempotency
semantics the contract already defines. The BigQuery connector's design
explicitly deferred this ("No `balt.writers.bigquery` destination;
destinations remain Iceberg/Delta/files"); this change picks that decision
up.

## What Changes

- Add `write_bigquery` in `src/balt/writers/bigquery.py`, a plain writer
  function alongside `write_iceberg`/`write_postgres` (no writer protocol):
  `write_bigquery(spec, result, *, table, predicate=None, project=None,
  location=None)` — `table` is `dataset.table` or
  `project.dataset.table`, mirroring `BigQueryStream`; credentials come
  from Application Default Credentials exactly like the read connector.
- `StreamSpec.write_mode` maps onto native BigQuery jobs: `append` loads
  with a write-append load job; `overwrite_partition` replaces matched data
  first — a DML delete job for an explicit predicate, partition-decorator
  truncate-load job(s) per affected partition when no predicate is given
  (whole-table truncate-load when unpartitioned) — then loads the new
  rows; `merge` upserts on `spec.primary_key` with a DML `MERGE` job
  against rows staged by a load job.
- Atomicity is defined as **job-level**, not transactional: BigQuery has
  no cross-job transaction, so every data-changing job is atomic, jobs of
  one load are ordered (delete before insert), and a failure between jobs
  leaves affected partitions cleared or unchanged — never partially
  written — with reruns converging per SPEC 4.1. This gets its own SPEC.md
  §5 subsection instead of inheriting §5.8's transactional promise.
- A missing table is created from `StreamSpec.schema` with a declared
  Arrow→BigQuery type mapping and partitioning derived from
  `spec.partition_by` (never inferred from data); the empty-load rules of
  SPEC 4.4 apply unchanged.
- The client loads lazily behind the existing `bigquery` extra
  (`google-cloud-bigquery>=3.0`) — no new extras; missing-extra errors
  name `balt-etl[bigquery]`; project/table/location come only from
  arguments and credentials are never hardcoded.
- **SPEC.md is affected**: a new §5 subsection for BigQuery writer
  obligations including the job-level atomicity definition (next free §5
  slot; §5.10 as of today — sibling writer changes are in flight, so
  renumber if another lands first) plus the §7.1 minor bump; §4's
  idempotency expectations are referenced, not changed.
- **`project.version` in pyproject.toml is affected**: §7.1 requires a
  minor bump for an additive contract change (0.3.0 → 0.4.0 for the first
  of the three writer changes to land; later landings bump from the
  then-current value).

## Capabilities

### New Capabilities

- `writers/bigquery` — the behavior contract for the BigQuery writer:
  write-mode mapping onto load/query jobs, table creation from the
  declared schema, empty-load semantics, job-level atomicity, and lazy
  client/ADC settings.

### Modified Capabilities

- None — `openspec/specs/writers/relational/spec.md` is unchanged;
  BigQuery's weaker atomicity model is specified in its own new capability
  rather than by weakening the relational requirement.

## Impact

- **SPEC.md: affected** — additive §5 subsection and the §7.1 minor bump.
- **Package version: affected** — 0.3.0 → 0.4.0 per §7.1.
- **Dependencies**: none new — reuses the existing `bigquery` extra; core
  stays `pyarrow` + `pydantic-settings` (ADR 0001); pandas is deliberately
  not pulled in (see design.md, Decision 3).
- **Files**: new `src/balt/writers/bigquery.py` and
  `tests/test_bigquery_writers.py`; `openspec/specs/writers/bigquery/spec.md`
  materializes at archive/sync time; SPEC.md and the pyproject version line
  change via tasks; `balt.writers` package docstring and root README gain
  the new writer.
- **Superseded deferral**: `openspec/changes/archive/2026-12-26-add-bigquery-connector/design.md`
  non-goal "No `balt.writers.bigquery` destination" is explicitly
  superseded by this change.
