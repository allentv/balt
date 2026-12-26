# Proposal

## Why

Qdrant is a widely deployed open-source vector database, but balt has no
vector-database source: teams storing records as Qdrant points (with
business attributes in the point payload) must export manually before balt
can load their data. This change adds a connector that extracts
window-bounded, fixed-schema record streams from a Qdrant collection's
payloads so pipelines can load Qdrant data into Iceberg, Delta, or flat
files.

## What Changes

- New connector package `src/balt/connectors/qdrant/` with the standard
  connector layout: `__init__.py` re-exporting `QdrantConnector` and
  `QdrantStream`, `connector.py`, `README.md`, `CHANGELOG.md` (no
  `schemas.py` — Qdrant collections are schemaless, so streams are
  caller-declared bindings following the neo4j/valkey pattern).
- `QdrantConnector(*, streams: tuple[QdrantStream, ...])` implements the
  structural Connector protocol with collection semantics: scroll the
  collection's points (payload only, vectors never fetched), place each
  record in the half-open window `[start, end)` on the stream's
  `time_field` per its `time_encoding`
  (`epoch_seconds` | `epoch_millis` | `iso8601`), and emit 10,000-row
  batches in the scroll API's point-id order for deterministic reruns. A
  point lacking the time field is excluded; an in-window record missing
  any other declared column raises before any batch is emitted. Only
  reads are performed — no collection or point is ever written.
- Configuration via `BALT_QDRANT_URL` (default
  `http://localhost:6333`) and optional `BALT_QDRANT_API_KEY`, each with a
  constructor override; config errors name the environment variable.
- The official Qdrant Python client (`qdrant-client`) ships behind a new
  `qdrant` optional extra added to `[project.optional-dependencies]`,
  `all`, and `dev`; missing-extra errors name `balt-etl[qdrant]`
  (ADR 0003).
- Unit tests in `tests/test_qdrant_connector.py` using
  `assert_connector_contract` with a faked client, covering the five
  required cases plus scroll pagination determinism, window encoding
  conversion, vector exclusion, configuration precedence, and batching,
  plus a `QdrantConnector` factory registered in the contract gate.

## Capabilities

### New Capabilities

- `connectors/qdrant` — window-bounded extraction from a Qdrant
  collection payload: window semantics and time encodings, payload-only
  projection, configuration, zero-row streams, deterministic reruns,
  read-only guarantees, client/connection failure translation, and
  schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the `qdrant` extra to `[project.optional-dependencies]`, `all`, and
  `dev` (dev ships every driver today) and the connector package.
- **Files:** new `src/balt/connectors/qdrant/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_qdrant_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `qdrant` extra lines
  in `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `qdrant-client` is a lazy optional extra.
