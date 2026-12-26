# Design

## Context

`balt.writers` holds plain writer functions (`iceberg.py`, `delta.py`,
`files.py`, and the relational five) — there is no writer protocol in
`balt.contracts`, and SPEC 5.1–5.8 define the obligations. The Snowflake
source connector (`src/balt/connectors/snowflake/`) established the
driver-extra, lazy-import, and discrete-connection-vocabulary patterns
this work reuses; its archived design deferred `balt.writers.snowflake`
explicitly and this change picks that up (see proposal.md — Why). SPEC
4.4's empty-load rules and the `StreamSpec.write_mode` vocabulary carry
over unchanged; the relational writers' load algorithm (archived
`2026-12-26-add-relational-writers` design, Decisions 1–2) is the template.

## Goals / Non-Goals

**Goals:**

- One load algorithm with Snowflake SQL dialects, so `write_snowflake`
  behaves identically to the relational writers under the contract:
  same write-mode mapping, same §4.4 branches, same failure semantics.
- Full transactional atomicity for every load (Snowflake supports real
  transactions, unlike BigQuery/ClickHouse — this writer does NOT need a
  weakened atomicity subsection).
- Real SQL-shape tests via a fake connection (house pattern: record
  statements, params, commit/rollback and assert shape and order).

**Non-Goals:**

- No writer protocol/base class — `write_snowflake` stays a plain
  function like `write_iceberg`/`write_postgres`.
- No pandas / `write_pandas`, no `PUT` + `COPY INTO` stage pipeline,
  no Snowpipe, streams/tasks, external tables, or staged files (see
  Decision 3).
- No `BALT_SNOWFLAKE_*` env reads — writers take arguments only, avoiding
  collisions with the connector's env vars in pipelines that both read
  and write (same rule as the relational writers).
- No live integration test — no public Snowflake container exists (same
  as the connector); no compose service.
- No changes to the Snowflake connector or the existing writers.

## Decisions

1. **Uniform signature, connection vocabulary copied from the
   connector** — Snowflake is the one house surface that never used a
   DSN, so the writer takes the connector's discrete keywords:

   ```python
   write_snowflake(spec, result, *, account, user, password,
                   database=None, schema=None, warehouse=None, role=None,
                   table, predicate=None)
   ```

   Alternative considered: `dsn` like `write_postgres`/`write_clickhouse`
   — rejected: `snowflake://` URLs would need percent-encoding of
   passwords and a new parsing convention the connector never established.
   `table` is `schema.table` or `database.schema.table` (the
   `SnowflakeStream` shape), parts validated `[A-Za-z_][A-Za-z0-9_]*` and
   double-quoted; `database`/`schema`/`warehouse`/`role` set session
   defaults that `table`'s qualifier can override. `predicate` is a raw
   SQL boolean fragment used only in `overwrite_partition` (caller owns
   its literals) — same rule as `write_delta`/`write_postgres`. Missing
   argument → `ValueError` naming it.

2. **Shared load algorithm** (same five steps as the relational design;
   duplication across writer modules is the established convention):

   1. Import `snowflake.connector` lazily inside `_driver()`; a missing
      extra raises `ImportError` naming `balt-etl[snowflake]`. Connect and
      get a cursor; `autocommit` is off by default in the connector.
   2. `CREATE TABLE IF NOT EXISTS` from the Arrow schema — before any
      mode logic, so an empty load still leaves a correctly shaped table.
      Snowflake DDL implicit-commits, so DDL sits outside the load
      transaction (identical posture to the relational writers: a failure
      after DDL leaves an empty correctly-shaped table, never partial
      rows).
   3. Materialize via `to_table` for every mode except unpartitioned
      `append`, which streams per batch from `as_batch_reader` (SPEC 5.2
      split; partition-distinct derivation and empty-load decisions need
      the data first).
   4. Mode logic + row changes inside one transaction:
      - `append`: paged multi-row `INSERT`.
      - `overwrite_partition` + predicate: `DELETE WHERE <predicate>` even
        when empty (§4.4).
      - `overwrite_partition` + `partition_by`, no predicate: empty →
        no delete; otherwise `DELETE` the OR-of-ANDs of the load's
        distinct partition tuples.
      - `overwrite_partition` unpartitioned: `DELETE FROM` whole table,
        including when empty.
      - `merge`: empty → nothing; otherwise one `MERGE INTO ... USING
        VALUES ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN
        INSERT` keyed on `spec.primary_key`.
   5. `commit()` on success; any exception → `rollback()` and re-raise;
      close cursor/connection in `finally`.

3. **Insert path: paged parameterized `INSERT`s — NOT `write_pandas`**
   (this corrects the initial research note; verified against the
   published artifacts): `snowflake-connector-python`'s PyPI metadata
   (5.4.0) declares pandas and pyarrow only under its own `pandas`/
   `pyarrow` extras, and `pandas_tools.write_pandas` imports pandas
   lazily — so `write_pandas` needs a pandas dependency. Adding pandas is
   forbidden here (no new extras/dependencies; ADR 0001 fixes core at
   `pyarrow` + `pydantic-settings`). The wheel ships no Arrow-native
   insert helper (no `insert_arrow`/`write_arrow`; `arrow*` modules are
   result-side only). Rejected alternatives: `write_pandas` (pandas
   dependency), `PUT` file + `COPY INTO` (stage/file lifecycle for
   marginal first-version gain — recorded as a possible throughput
   follow-up). Chosen: multi-row `INSERT ... VALUES` pages of 100 rows
   bound as parameter tuples, the exact shape the relational writers use;
   pyarrow supplies the batches, nothing else is needed.

4. **Arrow → Snowflake type map** (declared, never inferred — SPEC 5.7):

   | Arrow | Snowflake |
   |---|---|
   | `int64` | `NUMBER(38,0)` (`BIGINT` alias) |
   | `bool` | `BOOLEAN` |
   | `float64` | `FLOAT` (64-bit double) |
   | `string` | `VARCHAR` |
   | `decimal(p,s)` | `NUMBER(p,s)` |
   | `date32` | `DATE` |
   | `timestamp(tz=UTC)` | `TIMESTAMP_TZ` (UTC) |
   | `binary` | `BINARY` |

   `StreamSpec` already rejects non-UTC timestamps, so `TIMESTAMP_TZ`
   storage preserves the UTC convention without value conversion.
   **Constraint posture**: Snowflake's `PRIMARY KEY`/`UNIQUE` clauses are
   unenforced metadata, so unlike `ON CONFLICT` there is no conflict
   target to verify. The writer emits `PRIMARY KEY (...)` on `CREATE` iff
   `write_mode == "merge"` — documentation parity with the relational
   rule — but correctness never depends on it; `MERGE` derives loudness
   from Snowflake's own semantics (multiple source rows matching one
   target row fail the statement), which the module docstring records
   after implementation verifies it against the installed connector's
   docs.

5. **Transactions**: rely on the connector's default non-autocommit
   mode; explicit `commit()`/`rollback()` around step 4 exactly like the
   relational writers (psycopg/PyMySQL posture). `rollback()` on any
   exception — including a failed `MERGE` — restores §5.8 semantics.

6. **Tests**: monkeypatch the module's `_driver()` seam with a fake
   `snowflake` module exposing `connect` (returns a fake
   connection/cursor recording SQL, params, commit, rollback, close).
   Cover: DDL-from-spec, all four mode SQL shapes, the §4.4 empty-load
   branches, transactional atomicity (rollback called, commit not),
   missing-argument errors, and lazy import. No live-Snowflake test (no
   container exists — same posture as the connector).

## Risks / Trade-offs

- **Paged `INSERT` throughput vs `COPY INTO`** → accepted for v1; pages
  are bound parameters (no SQL string growth), and the `PUT`+`COPY INTO`
  path is an isolated follow-up if scale demands it.
- **Unenforced constraints** → merge correctness rests on `MERGE`
  semantics, not schema constraints; documented in the module docstring,
  loud-failure behavior verified at implementation time.
- **Fake-connection tests assert statement shape, not execution** → same
  confidence level as every existing connector/writer test; the algorithm
  is a proven copy of the relational one.

## Migration / Follow-ups

Existing pipelines unaffected (purely additive). Possible follow-ups:
`PUT`+`COPY INTO` bulk path; integration test if a Snowflake-like test
endpoint ever appears.
