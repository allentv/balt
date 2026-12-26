# Proposal

## Why

balt reads ClickHouse (the archived `add-clickhouse-connector` change) but
cannot write to it, even though ClickHouse is the cheapest idiomatic OLAP
sink for windowed streams: teams landing the same pipeline into
Iceberg/Delta or relational databases must hand-write the ClickHouse load,
duplicating the window/idempotency semantics the contract already defines.
No writer covers the OLAP class at all today.

## What Changes

- Add `write_clickhouse` in `src/balt/writers/clickhouse.py`, a plain
  writer function alongside `write_iceberg`/`write_postgres` (no writer
  protocol): `write_clickhouse(spec, result, *, dsn, table,
  predicate=None)` — the same `clickhouse://` DSN the ClickHouse connector
  already validates, passed to `clickhouse_connect.get_client(dsn=...)`.
- `StreamSpec.write_mode` maps onto native ClickHouse operations: `append`
  inserts rows (streaming per Arrow batch); `overwrite_partition` with an
  explicit predicate runs a synchronous `ALTER TABLE ... DELETE` mutation,
  without a predicate drops the load's partitions (`DROP PARTITION`) or
  the whole table when unpartitioned, before inserting; `merge` upserts on
  `spec.primary_key` through the engine — the table is created as
  `ReplacingMergeTree` ordered by the primary key, so deduplication is
  **eventual** (documented honestly in the spec: duplicates may be visible
  to immediate non-`FINAL` reads until background merges complete).
- Atomicity is defined at statement level, not transactionally:
  ClickHouse has no cross-statement transaction, so each mutation and each
  insert is atomic and deletes complete synchronously before inserts, but
  delete-then-insert as a whole is not atomic — a failure between them
  leaves partitions cleared, never partially written, and reruns converge
  per SPEC 4.1. This gets its own SPEC.md §5 subsection instead of
  inheriting §5.8's transactional promise.
- A missing table is created from `StreamSpec.schema` with a declared
  Arrow→ClickHouse type mapping, engine, order key, and partitioning
  derived from the spec (never inferred from data); the empty-load rules
  of SPEC 4.4 apply unchanged.
- The driver loads lazily behind the existing `clickhouse` extra
  (`clickhouse-connect>=1.14.0`) — no new extras; missing-extra errors
  name `balt-etl[clickhouse]`; the DSN comes only from arguments and
  credentials are never hardcoded.
- **SPEC.md is affected**: a new §5 subsection for ClickHouse writer
  obligations including eventual-merge and statement-level atomicity
  semantics (next free §5 slot; §5.11 as of today — sibling writer changes
  are in flight, so renumber if another lands first) plus the §7.1 minor
  bump.
- **`project.version` in pyproject.toml is affected**: §7.1 requires a
  minor bump for an additive contract change (0.3.0 → 0.4.0 for the first
  of the three writer changes to land; later landings bump from the
  then-current value).

## Capabilities

### New Capabilities

- `writers/clickhouse` — the behavior contract for the ClickHouse writer:
  write-mode mapping, engine-level merge semantics stated honestly,
  table creation from the declared schema, empty-load semantics,
  statement-level atomicity, and lazy driver/argument-only settings.

### Modified Capabilities

- None — `openspec/specs/writers/relational/spec.md` is unchanged;
  ClickHouse's engine semantics and non-transactional delete+insert are
  specified in their own new capability rather than by weakening the
  relational requirement.

## Impact

- **SPEC.md: affected** — additive §5 subsection and the §7.1 minor bump.
- **Package version: affected** — 0.3.0 → 0.4.0 per §7.1.
- **Dependencies**: none new — reuses the existing `clickhouse` extra;
  core stays `pyarrow` + `pydantic-settings` (ADR 0001).
- **Files**: new `src/balt/writers/clickhouse.py` and
  `tests/test_clickhouse_writers.py`; `openspec/specs/writers/clickhouse/spec.md`
  materializes at archive/sync time; SPEC.md and the pyproject version line
  change via tasks; `balt.writers` package docstring and root README gain
  the new writer.
- **No compose/integration test**: the integration stack
  (`compose.integration.yaml`) has no ClickHouse service — same posture as
  the MySQL/SQL Server writers (fake-client unit tests carry the proof).
