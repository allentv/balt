# Design

## Context

`balt.writers` holds plain writer functions — no writer protocol in
`balt.contracts`, SPEC 5.1–5.8 define obligations for the existing
destinations. The ClickHouse source connector
(`src/balt/connectors/clickhouse/`) established the patterns reused here:
lazy `clickhouse-connect` import behind the `clickhouse` extra, a
validated `clickhouse://` DSN passed straight to
`clickhouse_connect.get_client(dsn=...)` (native DSN support, confirmed
in the installed 1.14.0), and DSN-from-arguments settings. No archived
design deferred a ClickHouse writer by name — the OLAP class simply had
no writer — but the relational writers' algorithm (archived
`2026-12-26-add-relational-writers` design) is the template, with two
engine-forced differences written into the new `writers/clickhouse`
capability: merge is eventual (ReplacingMergeTree), and atomicity is
statement-level (no cross-statement transactions).

## Goals / Non-Goals

**Goals:**

- Same write-mode vocabulary and §4.4 semantics as every other writer,
  expressed with native ClickHouse operations (`insert`, mutations,
  `DROP PARTITION`, `TRUNCATE`).
- An honest spec for what ClickHouse actually guarantees: eventual merge
  deduplication and statement-level atomicity, instead of pretending
  parity with transactional destinations.
- Fake-client tests asserting statement shape, settings, and ordering
  (house pattern).

**Non-Goals:**

- No writer protocol/base class; no changes to existing writers or the
  ClickHouse connector.
- No new extras or dependencies (ADR 0001: core stays `pyarrow` +
  `pydantic-settings`); `clickhouse-connect` carries no pandas.
- No distributed/Replicated engine variants (`ReplicatedMergeTree`,
  `ON CLUSTER`), materialized views, projections, or async mutations —
  single-node semantics only; replication is the caller's cluster setup.
- No `BALT_CLICKHOUSE_*` env reads — the DSN comes from arguments only.
- No live integration test — the compose stack has no ClickHouse service
  (same posture as the MySQL/SQL Server writers).

## Decisions

1. **Signature:**

   ```python
   write_clickhouse(spec, result, *, dsn, table, predicate=None)
   ```

   `dsn` is the connector's `clickhouse://user:password@host[:port][/database]`,
   validated in-module with the same `_validate_dsn` rule (reuse, don't
   fork a second convention), passed to
   `clickhouse_connect.get_client(dsn=dsn)`; `table` is a bare name or
   `database.table`, parts validated `[A-Za-z_][A-Za-z0-9_]*` and
   backtick-quoted; `predicate` is a raw SQL boolean fragment used only
   in `overwrite_partition` (caller owns its literals) — same rule as
   `write_delta`/`write_postgres`. Missing argument → `ValueError` naming
   it. The module-level `_client(dsn)` seam wraps the lazy import so
   tests monkeypatch one function (mirrors the relational `_driver()`
   seams).

2. **Table creation from the declared schema** with the declared
   Arrow→ClickHouse type map (never inferred — SPEC 5.7):

   | Arrow | ClickHouse |
   |---|---|
   | `int64` | `Int64` |
   | `bool` | `Bool` |
   | `float64` | `Float64` |
   | `string` | `String` |
   | `decimal(p,s)` | `Decimal(p, s)` |
   | `date32` | `Date` |
   | `timestamp(tz=UTC)` | `DateTime64(3, 'UTC')` |
   | `binary` | `String` (byte-preserving) |

   `CREATE TABLE IF NOT EXISTS` runs through `client.command(...)` before
   any mode logic (empty load still leaves a correctly shaped table;
   ClickHouse DDL is synchronous). Engine/order/partition clauses come
   from the spec:

   - `ENGINE = ReplacingMergeTree` **iff `write_mode == "merge"`**, else
     `MergeTree` — the exact analogue of the relational writers' "emit
     `PRIMARY KEY (...)` iff merge" rule: the engine exists only for the
     mode that needs it, append-only tables stay plain.
   - `ORDER BY` the `spec.primary_key` columns, or `tuple()` when empty
     (MergeTree requires an order key; an empty tuple is the documented
     no-op key).
   - `PARTITION BY` the first declared `partition_by` column when
     present. The partition key is fixed at creation; a pre-existing
     table created with different partitioning surfaces as an error on
     `DROP PARTITION`, which the module docstring documents as the
     caller's setup mismatch.

3. **Insert path**: unpartitioned `append` streams per Arrow batch from
   `as_batch_reader` (SPEC 5.2 split) via `client.insert_arrow(table,
   batch, ...)` — confirmed present in installed clickhouse-connect
   1.14.0, arrow-native, no pandas. Every other mode materializes via
   `to_table` first (distinct-partition derivation and empty-load
   decisions need the data), then one `insert_arrow` call.

4. **Write mode → operations**:

   | Mode | Operations (in order) |
   |---|---|
   | `append` | `insert_arrow` per batch (no deletes) |
   | `overwrite_partition` + predicate | `ALTER TABLE <t> DELETE WHERE <predicate>` with `settings={"mutations_sync": 1}`, then insert |
   | `overwrite_partition`, no predicate, partitioned | `ALTER TABLE <t> DROP PARTITION <literal>` per distinct partition value in the load (empty load → no drops), then insert |
   | `overwrite_partition` unpartitioned | `TRUNCATE TABLE <t>` (runs even when empty), then insert |
   | `merge` | empty → nothing; otherwise `insert_arrow` then engine-level dedup (Decision 5) |

   `mutations_sync=1` makes `ALTER ... DELETE` block until the mutation
   applies — deletes are deterministic and complete before the insert
   starts (the spec's "deletes finish before inserts" requirement).
   Partition literals are rendered from the Arrow-derived Python values
   per partition-column type (bare integers, quoted strings/dates); the
   rendering helper is pinned by tests against ClickHouse's literal
   grammar.

5. **Merge is eventual, stated honestly** — ClickHouse has no row-level
   upsert; `ReplacingMergeTree` ordered by `spec.primary_key` guarantees
   convergence to one row per key once background merges complete, and
   immediate readers use `FINAL`. Alternatives considered:

   - *Loud rejection* (`ValueError` for `merge`) — rejected: unlike
     MySQL's fail-open `ON DUPLICATE KEY` case (where the writer would
     silently violate the contract), here the engine genuinely supports
     merge idiomatically; rejecting it breaks write-mode parity for no
     correctness gain, and the eventual semantics are visible and
     documented rather than silent.
   - *Synchronous `OPTIMIZE TABLE ... FINAL` after each merge load* —
     rejected: it rewrites the whole table per load (unbounded OLAP cost
     on the destination class this writer targets) to buy a guarantee
     nobody in the ClickHouse ecosystem asks for.

   The spec therefore promises convergence, not instantaneous dedup, and
   the module docstring records the `FINAL`-read requirement.

6. **Atomicity is statement-level** — ClickHouse offers no
   cross-statement transaction on this path, so the contract promises
   what the engine gives: each mutation and each insert applies atomically
   as one statement, deletes are synchronous (Decision 4), and
   delete-then-insert as a whole is not atomic — a failure between them
   leaves partitions cleared, never partially written; rerun converges
   per §4.1 (delete operations are idempotent). Alternative considered:
   staging table + `ALTER TABLE ... REPLACE PARTITION`/`EXCHANGE TABLES`
   swap for per-partition atomic replacement — rejected for v1: roughly
   doubles the code paths and doubles storage to close a window §4.1
   already covers; recorded as a follow-up if the window ever matters.

7. **Empty-load handling**: the plan derives from the materialized table
   (zero rows?) plus predicate/`partition_by`, then executes only the
   §4.4-required statements: empty partitioned overwrite → no drop;
   empty predicated overwrite → mutation still runs; empty unpartitioned
   overwrite → `TRUNCATE` still runs; empty `append`/`merge` → no insert.

8. **Tests**: monkeypatch `_client()` with a fake client recording
   `command`/`insert_arrow` calls (SQL text, settings, partition
   literals, order). Cover: DDL-from-spec (engine iff merge, order key,
   partition clause, type map), all mode operation shapes, §4.4
   branches, synchronous-delete ordering, missing-argument errors, lazy
   import. No compose integration test (no ClickHouse service in
   `compose.integration.yaml`).

## Risks / Trade-offs

- **Eventual merge dedup surprises transactional users** → mitigated by
  the spec's explicit convergence + `FINAL` scenario and the module
  docstring; silent duplication (the MySQL failure mode) cannot happen
  because the engine guarantees convergence.
- **Non-atomic delete+insert window** → mitigated by synchronous
  mutations, delete-first ordering, and §4.1 rerun convergence; stated
  in the spec rather than papered over.
- **Fixed partition key at creation** → a mismatched pre-existing table
  fails loudly on `DROP PARTITION`; documented as caller setup, same
  class of error as the relational "declared column missing" branch.
- **`DROP PARTITION` value rendering** → type-aware helper pinned by
  tests; wrong rendering fails loudly (unknown partition), never
  silently drops the wrong data.

## Migration / Follow-ups

Existing pipelines unaffected (purely additive). Possible follow-ups:
partition-swap (`REPLACE PARTITION`) atomic path; integration test if a
ClickHouse service joins the compose stack.
