# Tasks

## 1. Contract (integrator-owned)

- [x] 1.1 SPEC.md: add §5.6–§5.8 (relational writer obligations) and bump
      all BALT 0.2 references to BALT 0.3 per §7.1 — verify
      `grep -n "BALT 0" SPEC.md` shows only 0.3.
- [x] 1.2 pyproject.toml: version `0.2.0` → `0.3.0`, add
      `duckdb = ["duckdb>=1.1"]`, fold `duckdb` into `all` — verify
      `uv sync --all-extras` resolves and `python -c "import balt"` reports
      0.3.0.

## 2. SQLite and DuckDB writers

- [x] 2.1 Implement `src/balt/writers/sqlite.py` (`write_sqlite`) and
      `src/balt/writers/duckdb.py` (`write_duckdb`) per design.md:
      lazy driver import, CREATE-from-spec with the declared type map,
      mode logic incl. SPEC 4.4 empty-load rules, transactional
      commit/rollback, dialect paramstyle and upsert — verify with
      `pytest tests/test_sqlite_writers.py tests/test_duckdb_writers.py`.
- [x] 2.2 Write `tests/test_sqlite_writers.py` and `tests/test_duckdb_writers.py` as real end-to-end tests on
      `tmp_path` databases covering: fresh-table creation from the declared
      schema (types round-trip), append, partitioned overwrite (only the
      loaded partition deleted), unpartitioned overwrite (whole table
      replaced), explicit predicate with empty load (deletes, no insert),
      empty partitioned load (no-op), merge upsert (update + insert, no
      duplicates), rollback on mid-load failure (target unchanged), and a
      data-extra column never reaching the table — verify
      `pytest tests/test_sqlite_writers.py tests/test_duckdb_writers.py`
      passes.

## 3. PostgreSQL writer

- [x] 3.1 Implement `src/balt/writers/postgres.py` (`write_postgres`) per
      design.md: lazy psycopg import (no extra needed beyond the existing
      `postgres` extra), `dsn` parsing, per-batch `execute_values` fast
      path for unpartitioned append, materialized path otherwise — verify
      with `pytest tests/test_postgres_writers.py`.
- [x] 3.2 Write `tests/test_postgres_writers.py` with a fake psycopg
      connection recording SQL/params/commit/rollback covering: DDL from
      spec, mode SQL shapes (DELETE-by-partition-tuple, whole-table
      DELETE, ON CONFLICT upsert), 4.4 empty-load branches, atomicity
      (rollback called, commit not), missing dsn names the argument,
      lazy import — verify `pytest tests/test_postgres_writers.py`.

## 4. MySQL and SQL Server writers

- [x] 4.1 Implement `src/balt/writers/mysql.py` (`write_mysql`) and
      `src/balt/writers/sqlserver.py` (`write_sqlserver`) per design.md,
      including the PK-length mapping rule and the verified upsert
      dialects — verify with
      `pytest tests/test_mysql_writers.py tests/test_sqlserver_writers.py`.
- [x] 4.2 Write `tests/test_mysql_writers.py` and `tests/test_sqlserver_writers.py` with fake connections covering the
      same behavioral set as 3.2 plus: PK string columns created with the
      bounded types, MySQL UTC-naive datetime conversion, SQL Server
      `use_tz`/`autocommit` connection settings — verify
      `pytest tests/test_mysql_writers.py tests/test_sqlserver_writers.py`.

## 5. Integration and docs

- [x] 5.1 Update the `balt.writers` package docstring (new submodules,
      lazy-import contract) and the root README feature line — verify the
      documented import paths exist.
- [x] 5.2 Run the full contract gate and unit suite — verify
      `pytest -m "not integration"` passes with the new writer tests.

## 6. Verification gates

- [x] 6.1 `ruff check src tests` passes.
- [x] 6.2 `pyrefly check src tests` passes.
- [x] 6.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-relational-writers`) after
  review, and verify `openspec/specs/writers/relational/spec.md` exists
  afterwards.
