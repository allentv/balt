# Proposal

## Why

The Iceberg, Delta, and flat-file writers are the original three destinations
(`src/balt/writers/iceberg.py`, `delta.py`, `files.py`), yet they are the only
writers without a capability spec under `openspec/specs/writers/` — their
behavior lives only in code and as prose in SPEC.md §4.3, §4.4, §5.2–§5.4.
Every other writer destination (relational, Snowflake, BigQuery, ClickHouse)
is spec-covered, so this change closes the coverage gap and makes the existing
behavior reviewable and regression-checkable through `openspec validate`.

## What Changes

- Adds a behavior spec for the Iceberg writer: write modes as copy-on-write
  (never v2 equality deletes), table bootstrap from the declared schema with
  identity partitioning, empty-load rules, streaming vs. materialized write
  paths, catalog loading through `pyiceberg.catalog.load_catalog`, and the
  optional `iceberg` extra.
- Adds a behavior spec for the Delta writer: write modes onto delta-rs
  operations, first-load table bootstrap, empty-load rules, NULL-safe derived
  SQL predicates, verbatim `storage_options` forwarding, and the optional
  `delta` extra.
- Adds a behavior spec for the flat-file writers (Parquet, CSV, JSONL):
  schema-validated conversion before writing, hive partitioning, per-call
  file replacement, output encodings, and the `filesystem` hook for object
  storage.
- No code changes: the specs document current, tested behavior as-is.

## Capabilities

### New Capabilities

- `writers/iceberg`: behavior contract for loading streams into Iceberg tables
  via `write_iceberg`/`load_iceberg_catalog` (pyiceberg, copy-on-write).
- `writers/delta`: behavior contract for loading streams into Delta tables via
  `write_delta` (delta-rs, predicated overwrite and merge).
- `writers/files`: behavior contract for the Parquet, CSV, and JSONL writers
  in `balt.writers.files`.

### Modified Capabilities

None. Existing requirements in `writers/relational`, `writers/bigquery`,
`writers/clickhouse`, `writers/snowflake`, `release`, and
`stream-schema-projection` are unchanged.

## Impact

- **SPEC.md**: not affected. The protocol already specifies these writers'
  obligations (§4.3 copy-on-write, §4.4 empty-load rules, §5.1 adapted
  conversion, §5.2 Iceberg, §5.3 Delta, §5.4 file writers); this change only
  mirrors existing behavior into `openspec/specs/`, adding no new contract
  language.
- **pyproject.toml version**: not affected. No runtime behavior changes, so
  the 0.x additive-version rule (SPEC §7.1) does not trigger.
- **Code**: `src/` untouched; only `openspec/specs/writers/{iceberg,delta,files}/spec.md`
  are added when this change is archived.
- **Tests**: no new tests required; scenarios are grounded in the existing
  coverage (`tests/test_integration.py` round-trip, delta mode, and Iceberg
  contract tests).