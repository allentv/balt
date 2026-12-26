# Design

## Context

`balt.writers` today holds `iceberg.py`, `delta.py`, and `files.py` as
plain functions (there is no writer protocol in `balt.contracts`), with
SPEC 5.1–5.4 defining per-writer obligations. The relational writers extend
§5 with new subsections 5.6–5.8 (see proposal.md); SPEC 4.4's empty-load
rules and `StreamSpec.write_mode` vocabulary carry over unchanged. The
source connectors for the same databases (`postgres`, `mysql`, `sqlserver`)
established the driver-extras and lazy-import patterns this work reuses.
See proposal.md for motivation.

## Goals / Non-Goals

**Goals:**

- One shared load algorithm with destination-specific SQL dialects, so all
  five writers behave identically under the contract.
- Real end-to-end tests for SQLite and DuckDB (embedded — no fakes needed);
  fake-connection tests for PostgreSQL/MySQL/SQL Server (house pattern:
  record SQL + params and assert statement shape and call order).

**Non-Goals:**

- No writer protocol/base class — writers stay plain functions like
  `write_iceberg`/`write_delta`.
  - No batch/upsert tuning (no COPY wire protocol, no bulk-merge hints) in
   this change. The PostgreSQL `execute_values` fast path was planned but
   **verified absent** in the installed psycopg 3.3.11 (`psycopg.extras`
   does not exist there), so `write_postgres` pages multi-row `VALUES`
   statements in-module at the same 100-row page size — recorded in the
   module docstring as required by this design.
- No integration-marked tests for the three server databases (the compose
  stack has no MySQL/SQL Server service; a Postgres-writer integration
  test is a possible follow-up).
- No changes to the existing Iceberg/Delta/file writers.

## Decisions

1. **Uniform signatures** — config is arguments only (writers have never
   read env; this avoids colliding with the source connectors' `BALT_*`
   DSN vars in pipelines that both read and write the same database):

   ```python
   write_sqlite(spec, result, *, path, table, predicate=None)
   write_duckdb(spec, result, *, path, table, predicate=None)
   write_postgres(spec, result, *, dsn, table, predicate=None)
   write_mysql(spec, result, *, dsn, table, predicate=None)
   write_sqlserver(spec, result, *, dsn, table, predicate=None)
   ```

   `table` is a 1–3 part relation validated `[A-Za-z_][A-Za-z0-9_]*` and
   quoted per dialect (backticks for MySQL, `[brackets]` for SQL Server,
   double quotes elsewhere) — same injection rule as the connectors.
   `predicate` is a raw SQL boolean fragment (like `write_delta`'s), used
   only in `overwrite_partition`; the caller owns its literals.

2. **Shared load algorithm** (each module implements it; duplication
   across five ~200-line modules is cheaper than a shared private helper
   that couples five specs):

   1. Import the driver lazily (`sqlite3` is stdlib but still imported
      inside the function for symmetry); open a connection.
   2. `CREATE TABLE IF NOT EXISTS <table> (<declared columns>)` from the
      Arrow schema — before any mode logic, so an empty load still leaves
      a correctly shaped table.
   3. Materialize the load via `as_batch_reader` (streaming per batch only
      for unpartitioned `append`, mirroring SPEC 5.2's rule; everything
      else uses `to_table` because partition-distinct derivation and
      empty-load decisions need the data first).
   4. Mode logic, then inserts, inside one transaction:
      - `append`: no delete.
      - `overwrite_partition` + `predicate`: `DELETE WHERE <predicate>`
        even when empty (SPEC 4.4).
      - `overwrite_partition` + `partition_by` + no predicate: empty load
        → no delete; otherwise delete the OR-of-ANDs of the load's
        distinct partition tuples.
      - `overwrite_partition` + no `partition_by`: `DELETE FROM` (whole
        table), including when empty.
      - `merge`: empty load → no delete, no insert; otherwise per-row
        native upsert on `spec.primary_key`.
   5. Commit; on any exception roll back and re-raise; close in `finally`.

3. **Arrow → SQL type mapping** (declared, never inferred — SPEC 5.7):

   | Arrow | SQLite | DuckDB | PostgreSQL | MySQL | SQL Server |
   |---|---|---|---|---|---|
   | `int64` | INTEGER | BIGINT | BIGINT | BIGINT | BIGINT |
   | `bool` | INTEGER | BOOLEAN | BOOLEAN | BOOLEAN | BIT |
   | `float64` | REAL | DOUBLE | DOUBLE PRECISION | DOUBLE | FLOAT(53) |
   | `string` | TEXT | VARCHAR | TEXT | TEXT | NVARCHAR(MAX) |
   | `decimal(p,s)` | TEXT | DECIMAL(p,s) | NUMERIC(p,s) | DECIMAL(p,s) | DECIMAL(p,s) |
   | `date32` | TEXT (ISO) | DATE | DATE | DATE | DATE |
   | `timestamp(tz=UTC)` | TEXT (ISO, UTC) | TIMESTAMPTZ | TIMESTAMPTZ | DATETIME(6) (UTC wall) | DATETIMEOFFSET(6) |
   | `binary` | BLOB | BLOB | BYTEA | BLOB | VARBINARY(MAX) |

   - SQLite/MySQL have no native tz or Decimal storage the drivers return
     faithfully; writers convert values themselves on the way out
     (timestamp → UTC `isoformat()` string for SQLite; aware datetime →
     UTC-naive for MySQL) instead of relying on deprecated driver
     adapters.
   - **Primary-key length rule**: MySQL `TEXT` and SQL Server
     `NVARCHAR(MAX)`/`VARBINARY(MAX)` cannot carry PRIMARY KEY/UNIQUE —
     when a `string`/`binary` column is part of `spec.primary_key` it maps
     to `VARCHAR(512)` (MySQL) / `NVARCHAR(400)` / `VARBINARY(800)`
     (SQL Server). Data beyond the bound fails loudly in strict mode; the
     limitation is documented in the module docstring and README-equivalents.
   - The `PRIMARY KEY (...)` table constraint is emitted **iff
    `write_mode == "merge"`** — upserts need a conflict/unique target, but
    append-only streams stay permissive (duplicate keys in an append are
    the caller's data, not a constraint violation to reject). An existing
    table without a matching unique key makes MySQL's
    `ON DUPLICATE KEY UPDATE` and SQLite/DuckDB/PostgreSQL's
  `ON CONFLICT` fail loudly rather than silently append duplicates.
   MySQL alone fails *open* here (no conflict target → plain inserts), so
   `write_mysql` runs a pre-flight `information_schema.statistics` check
   for a full-column unique index over exactly `spec.primary_key` and
   raises `ValueError` before any row change — restoring the loud-failure
   parity this decision requires; documented in the module docstring.

4. **Upsert dialects**: SQLite/DuckDB/PostgreSQL
   `INSERT ... ON CONFLICT (pk) DO UPDATE SET c = EXCLUDED.c` (DuckDB's
   support verified against the installed version during implementation);
   MySQL `INSERT ... ON DUPLICATE KEY UPDATE` (verify the non-deprecated
   alias form against installed PyMySQL/MySQL docs; record the choice);
   SQL Server `MERGE ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED
   THEN INSERT` inside the transaction.

5. **Paramstyle per dialect**: `%s` for PostgreSQL/MySQL/SQL Server
   (pytds rewrites to `@P1`), `?` for SQLite and DuckDB.

6. **Transactions**: rely on each driver's default non-autocommit mode and
   call `commit()`/`rollback()` explicitly (psycopg: default transaction;
   PyMySQL: `autocommit=False` default; pytds: `autocommit=False` — the
   source connector's `use_tz=timezone.utc` lesson applies to writes too;
   sqlite3: implicit transaction; DuckDB: verify autocommit default and
   use explicit `BEGIN`/`COMMIT` if needed). DDL (`CREATE TABLE IF
   NOT EXISTS`) runs before the transaction — acceptable: a failure after
   DDL leaves an empty correctly-shaped table, never partial rows (SPEC
   5.8 speaks of row changes).

7. **Connection arguments**: `dsn` parsed in-module with `urlparse`
   (MySQL/PostgreSQL reuse the `mysql://`/`postgres://` shapes from their
   source connectors; SQL Server reuses `sqlserver://` incl. the
   `cafile`/`validate_host`/`enc_login_only` query options); `path` for
   SQLite/DuckDB (`:memory:` works). Missing argument → `ValueError`
   naming it.

## Risks / Trade-offs

- **Five copies of one algorithm** — accepted (see Decision 2); each has
  its own spec and tests, and a shared base would create a second
  convention the AGENTS.md warns against.
- **MySQL/SQL Server PK length bounds** — a >512-char string key fails
  loudly rather than silently truncating; documented, correct for the
  realistic id case.
- **Fake-connection tests for the three servers** assert statement shape
  but not execution — same confidence level as every existing connector
  test; SQLite/DuckDB carry the behavioral proof.

## Migration / Follow-ups

Existing pipelines unaffected (purely additive). Possible follow-ups:
Postgres-writer integration test against the compose stack; COPY-based
bulk path if `execute_values` proves slow at scale.
