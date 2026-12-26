# Proposal

## Why

balt can extract from relational sources (PostgreSQL, Redshift, MySQL,
SQL Server, BigQuery) but not from graph databases: teams running Neo4j
have no path into balt pipelines today and must export manually before
balt can load their node data.

## What Changes

- Add a `neo4j` source connector that extracts window-bounded,
  spec-projected node streams via the official Neo4j Python driver behind
  a lazy `neo4j` optional extra, configured through `BALT_NEO4J_URI`,
  `BALT_NEO4J_USER`, and `BALT_NEO4J_PASSWORD` (constructor `uri`/`auth`
  override the environment).
- Because Cypher has no SQL-style projection list and Neo4j properties are
  schemaless, extraction uses two queries per extract in one session: a
  validation query that reports declared columns missing from any node in
  the window (raising before any batch is emitted), then the main query
  projecting exactly the declared columns with a deterministic `ORDER BY`.
- Identifiers (label, time property, RETURN aliases) are Cypher-escaped by
  backtick quoting with embedded backticks doubled — injection-safe without
  restricting legal names.
- Add `Neo4jStream(spec, label, time_property)` bindings declared by the
  caller (never introspected) and `tests/test_neo4j_connector.py` covering
  the five mandated cases plus configuration, window parameters, batching,
  and `to_native()` temporal normalization.

## Capabilities

### New Capabilities

- `connectors/neo4j` — window-bounded extraction from Neo4j node labels:
  window semantics, configuration, zero-row streams, deterministic reruns,
  driver/query failure translation, and schema-drift rules (undeclared
  properties never read; a declared property missing on any node in the
  window raises before any batch).

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the new connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the `release` capability; this change only
  adds the optional `neo4j` extra (already declared in
  `pyproject.toml`) and the connector package itself.
- **Files:** new `src/balt/connectors/neo4j/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`) and
  `tests/test_neo4j_connector.py`, plus contract-gate factory registration
  by the integrator.
