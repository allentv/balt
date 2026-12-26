# Proposal

## Why

balt can load into Iceberg, Delta, and flat files, but teams repeatedly need
serving/operational layers loaded from the same pipelines: relational
databases (PostgreSQL, MySQL, SQL Server) and embedded analytical stores
(SQLite, DuckDB). Today those loads require hand-written load code outside
balt, duplicating window/idempotency semantics that the contract already
defines.

## What Changes

- Add five relational/embedded writers behind one shared semantic contract:
  - `write_sqlite` — stdlib `sqlite3`, no extra needed
  - `write_duckdb` — new `duckdb` optional extra
  - `write_postgres` — reuses the `postgres` extra (psycopg), per-batch
    `execute_values` fast path for streaming appends
  - `write_mysql` — reuses the `mysql` extra (PyMySQL)
  - `write_sqlserver` — reuses the `sqlserver` extra (python-tds)
- All five implement `StreamSpec.write_mode` per SPEC 5.6: `append`
  inserts; `overwrite_partition` deletes by explicit predicate or by the
  load's distinct partition values (whole table when unpartitioned);
  `merge` upserts on `spec.primary_key` using each database's native
  upsert (`ON CONFLICT`, `ON DUPLICATE KEY UPDATE`, `MERGE`).
- Missing target tables are created from `StreamSpec.schema` with a
  declared Arrow→SQL type mapping (never inferred from data); each load is
   transactional (delete+insert commit together or not at all); drivers
   load lazily per the ADR 0003 pattern.
- Empty-load rules of SPEC 4.4 apply unchanged: empty load + declared
  `partition_by` + no predicate = no-op; explicit predicate + empty load =
  delete only; unpartitioned `overwrite_partition` replaces the whole
  table.
- **SPEC.md is affected**: additive §5.6–§5.8 plus the §7.1 minor bump
  (BALT 0.2 → 0.3).
- **`project.version` in pyproject.toml is affected**: 0.2.0 → 0.3.0, as
  §7.1 requires for additive contract changes.
- Docs: `balt.writers` package docstring, root README feature line, and a
  per-writer README-equivalent note in each module docstring.

## Capabilities

### New Capabilities

- `writers/relational` — the shared behavior contract for relational and
  embedded writers: write-mode mapping, table creation from the declared
  schema, empty-load semantics, atomicity, lazy driver loading, and
  argument-only connection settings.

### Modified Capabilities

- None in `openspec/specs/` (no writer capability existed yet); SPEC.md
  itself gains §5.6–§5.8 and moves to BALT 0.3.

## Impact

- **SPEC.md: affected** — additive §5 (5.6–5.8) and version references
  0.2 → 0.3 (§7.1 mandates the minor bump for additive changes).
- **Package version: affected** — `0.2.0` → `0.3.0` in pyproject.toml.
- **Dependencies**: one new optional extra `duckdb = ["duckdb>=1.1"]`;
  `postgres`/`mysql`/`sqlserver` extras gain writer usage with no new
  wheels; SQLite uses only the standard library. No core dependency
  changes (core stays `pyarrow` + `pydantic-settings`).
- **Files**: new `src/balt/writers/{sqlite,duckdb,postgres,mysql,sqlserver}.py`,
  `tests/test_{sqlite,duckdb,postgres,mysql,sqlserver}_writers.py`,
  `openspec/specs/writers/relational/spec.md`, SPEC.md, pyproject.toml.
