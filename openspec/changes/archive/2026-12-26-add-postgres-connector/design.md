# Design

## Context

See proposal.md — Why. Relevant constraints already in the repo:

- Core stays `pyarrow`-only; anything else goes behind an optional extra.
- AGENTS.md bans `duckdb` inside connector modules, so the `ATTACH ... (TYPE
  postgres)` trick proven in `tests/test_integration.py` cannot be the
  implementation.
- SPEC 1.2 fixes each stream to a declared `StreamSpec` schema; SPEC 3.3 bans
  wall-clock bounds; the contract gate (`tests/test_connector_contract_gate.py`)
  auto-discovers any connector class under `balt`.
- No `psql` binary exists on the development host, and CI runs integration
  tests on the host against compose.

## Goals / Non-Goals

**Goals:**

- One real connector that exercises the contract end to end: window
  semantics, zero-row streams, deterministic reruns, fail-loud drift behavior.
- Schema-drift rules that hold for every future connector, not just Postgres.

**Non-Goals:**

- Destination schema evolution (adding columns to Iceberg/Delta tables) —
  that is writer-layer behavior, unchanged here.
- Arbitrary user SQL, CDC, or logical replication: a stream is one relation +
  one timestamp column + the declared projection.
- Auto-migrating `StreamSpec` from the source schema (forbidden by SPEC 1.2).

## Decisions

### D1: psycopg 3 behind a `postgres` extra

Alternatives rejected: **duckdb** — banned in connector modules by AGENTS.md;
**psql CLI wrapping** — dep-free in theory, but `psql` is absent on the dev
host and CI runs on the host, so every environment would need
`postgresql-client` first; **ADBC** — native driver bundles, heavy for one
connector. psycopg gives parameterized predicates, real exception types, and
mocks cleanly (`monkeypatch` on `psycopg.connect`) the way `subprocess.run` is
mocked in `test_cli_example.py`. Cost: one optional dependency, added to
`dev` too so unit tests run under `mise run check`.

### D2: The spec is the projection list

`extract()` builds its `SELECT` from `spec.schema.names` — quoted identifiers
(`psycopg.sql.Identifier`), never `SELECT *`, never a projection derived from
introspecting the source. The declared schema is the single source of truth on
both sides of the boundary. Alternative rejected: `SELECT *` + post-validation
(added source columns would leak or force per-extract schema repair).

This decision is what makes the drift rules simple: projection drift cannot
happen silently because the connector never asks for columns the spec doesn't
declare.

### D3: Drift handling — fail loud, never substitute

- **Source adds a column**: unobservable — D2 never reads it. The stream is
  unchanged; adopting the column is a deliberate `StreamSpec` change in a
  connector version, then a destination-side schema evolution (out of scope).
- **Source drops or renames a column**: the parameterized query references the
  declared name; the driver raises `UndefinedColumn`. The connector wraps it
  with stream/column/relation context and raises. **Rejected**: a pre-flight
  `information_schema.columns` check — an extra round trip per extract for a
  driver error that already names the column precisely; wrapping adds context
  at zero cost. **Rejected**: NULL-filling the missing column — the output
  would satisfy schema equality, so neither the harness nor the writers could
  ever detect it; that is silent data loss.
- **Record-level sparsity is not drift**: a declared nullable field absent
  from some individual records (semi-structured sources) is a NULL value, not
  a missing column — only schema-level absence raises. Postgres cannot express
  the distinction (a column exists or it does not), but future JSON/API
  connectors must not implement "field missing in a record" as an error.
- **Source retypes a column**: batches are built with an explicit target
  schema (`pa.RecordBatch.from_pylist(rows, schema=spec.schema)`), so
  representable values coerce under Arrow's normal rules and the emitted type
  is always the declared one; unrepresentable values raise at construction.
  Emitted batches can therefore never violate SPEC 1.2 even when the source
  type drifted.

### D4: Server-side cursor for bounded memory

Per extract: one connection, a forward-only server-side cursor
(`DECLARE ... NO SCROLL`) over the parameterized query, `fetchmany(10_000)`
loops turned into `pa.RecordBatch` objects with the explicit spec schema, and
`close()` in `finally` for connection and cursor. Alternatives rejected:
`fetchall()` (unbounded memory on wide windows), client-side cursor default
(the whole result set ships to the client before the first batch). Batch size
is a constructor knob with default 10 000; not spec-level.

### D5: Deterministic order requires ORDER BY

The idempotency scenario in the delta (`identical batches in the same order`)
is only testable if the query carries a stable `ORDER BY`. The connector
appends `ORDER BY <primary-key columns>` when the spec declares a
`primary_key`, else orders by the timestamp column plus the first declared
column as tie-breakers. Cost: Postgres must sort (or use an index); bounded by
the window predicate. Without it, "identical rerun" assertions compare
arbitrary row orders.

### D6: Config shape

```python
PostgresStream(spec: StreamSpec, relation: str, time_column: str)
PostgresConnector(dsn: str | None = None, streams: tuple[PostgresStream, ...])
```

The caller declares each `StreamSpec` explicitly (AGENTS.md rule 2 — fixed
schemas, never introspected), gives the relation and the window column.
`extract()` resolves its `PostgresStream` by `spec.name`, else raises
`KeyError`-style error naming the unknown stream (harness only ever asks for
declared streams). Connectors needing constructor arguments get a factory
entry in `tests/test_connector_contract_gate.py`: the gate instantiates
through it, keeping fixtures and mocked drivers out of `src/` while still
running the full harness over the result.

## Risks / Trade-offs

- [NULL-fill would evade every existing check] → prohibition is normative in
  the `stream-schema-projection` spec delta, plus a unit test asserting the
  raise and asserting no batches were emitted.
- [psycopg absent in a minimal install] → lazy, error-wrapping import that
  names `pip install "balt[postgres]"`; covered by a unit test with the import
  blocked.
- [ORDER BY cost on large windows] → predicate-bounded sort; acceptable for
  correctness of reruns. Revisit only with measured evidence.
- [Identifier quoting bugs are SQL-injection shaped] → never format relation
  or column names into SQL strings; always `psycopg.sql.Identifier`.
- [Spec store is empty, so this change writes the first capability specs] →
  deltas are self-contained; archive will create `openspec/specs/connectors/postgres/`
  and `openspec/specs/stream-schema-projection/` fresh.

## Migration Plan

Additive only: new module, new extra, new spec text. No existing API changes,
so rollback is deleting `src/balt/connectors/` and the extra. Version bumps
0.1.0 → 0.2.0 per SPEC 7.1 at release time.

## Open Questions

None. (Default batch size and cursor naming are implementation details that
change no requirement, approach, or task breakdown.)
