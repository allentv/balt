# Proposal

## Why

balt can read Snowflake (the archived `add-snowflake-connector` change) but
cannot write to it: pipelines that land streams in Iceberg, Delta, or
relational sinks also need Snowflake serving tables, and today that load is
hand-written code outside balt, duplicating the window/idempotency semantics
the contract already defines. The Snowflake connector's design explicitly
deferred this ("No `balt.writers.snowflake` destination; destinations remain
Iceberg/Delta/files"); this change picks that decision up.

## What Changes

- Add `write_snowflake` in `src/balt/writers/snowflake.py`, a plain writer
  function alongside `write_iceberg`/`write_postgres` (no writer protocol):
  `write_snowflake(spec, result, *, account, user, password, database=None,
  schema=None, warehouse=None, role=None, table, predicate=None)` — the same
  discrete connection vocabulary the Snowflake connector already establishes.
- `StreamSpec.write_mode` maps onto native Snowflake SQL using the SPEC 5.6
  vocabulary: `append` inserts rows in paged multi-row `INSERT` statements;
  `overwrite_partition` deletes rows matching an explicit predicate, or the
  load's distinct partition values (whole table when unpartitioned) before
  inserting — the delete and all inserts of one load run in a single
  transaction; `merge` upserts on `spec.primary_key` with Snowflake's native
  `MERGE INTO`.
- A missing table is created from `StreamSpec.schema` with a declared
  Arrow→Snowflake type mapping (never inferred from data); the empty-load
  rules of SPEC 4.4 apply unchanged.
- The driver loads lazily behind the existing `snowflake` extra
  (`snowflake-connector-python>=3.0`) — no new extras; missing-extra errors
  name `balt-etl[snowflake]`; connection settings come only from arguments
  (writers never read env) and nothing is hardcoded.
- **SPEC.md is affected**: a new §5 subsection for Snowflake writer
  obligations (next free §5 slot; §5.9 as of today — sibling writer changes
  are in flight, so renumber if another lands first) plus the §7.1 minor
  bump. The change adds writer obligations, which is exactly the contract
  §5 owns.
- **`project.version` in pyproject.toml is affected**: §7.1 requires a
  minor bump for an additive contract change (0.3.0 → 0.4.0 for the first
  of the three writer changes to land; later landings bump from the
  then-current value).

## Capabilities

### New Capabilities

- `writers/snowflake` — the behavior contract for the Snowflake writer:
  write-mode mapping, table creation from the declared schema, empty-load
  semantics, transactional atomicity, and lazy driver/argument-only
  settings.

### Modified Capabilities

- None — `openspec/specs/writers/relational/spec.md` is unchanged; the
  Snowflake obligations live in their own new capability, and no existing
  requirement's behavior changes.

## Impact

- **SPEC.md: affected** — additive §5 subsection and the §7.1 minor bump.
- **Package version: affected** — 0.3.0 → 0.4.0 per §7.1.
- **Dependencies**: none new — reuses the existing `snowflake` extra; core
  stays `pyarrow` + `pydantic-settings` (ADR 0001); pandas is deliberately
  not pulled in (see design.md, Decision 3).
- **Files**: new `src/balt/writers/snowflake.py` and
  `tests/test_snowflake_writers.py`; `openspec/specs/writers/snowflake/spec.md`
  materializes at archive/sync time; SPEC.md and the pyproject version line
  change via tasks; `balt.writers` package docstring and root README gain
  the new writer.
- **Superseded deferral**: `openspec/changes/archive/2026-12-26-add-snowflake-connector/design.md`
  non-goal "No `balt.writers.snowflake` destination" is explicitly
  superseded by this change.
