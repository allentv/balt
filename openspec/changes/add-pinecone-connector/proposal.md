# Proposal

## Why

Pinecone is a widely deployed managed vector database, but balt has no
Pinecone source: teams storing records (with business metadata alongside
their embeddings) must export manually before balt can load their data.
This change adds a connector that extracts window-bounded, fixed-schema
record streams from a Pinecone vector index so pipelines can load Pinecone
metadata into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/pinecone/` with the standard
  connector layout: `__init__.py` re-exporting `PineconeConnector`,
  `PineconeStream`, and `PineconeSettings`, plus `connector.py`,
  `README.md`, `CHANGELOG.md` (no `schemas.py` — streams are
  caller-declared bindings, following the neo4j/valkey pattern for
  arbitrary/schemaless sources).
- `PineconeConnector(index=None, *, api_key=None, environment=None,
  namespace=None, streams=...)` implements the structural Connector
  protocol: each `PineconeStream(spec, time_field, time_encoding, prefix)`
  binds a declared `StreamSpec` to a metadata time field
  (`epoch_seconds` | `epoch_millis` | `iso8601`) and an optional record-id
  prefix. Extraction enumerates the configured index/namespace with the
  official client's server-side metadata filter for the half-open window
  `[start, end)`, re-verifies the window client-side, keeps only the
  record id and declared metadata columns (vector values are excluded),
  sorts by record id, and emits 10,000-row batches deterministically.
  Extraction issues read-only calls only.
- Configuration via `BALT_PINECONE_API_KEY` (required),
  `BALT_PINECONE_INDEX` (required), `BALT_PINECONE_ENVIRONMENT` (optional
  control-plane endpoint), `BALT_PINECONE_NAMESPACE` (optional namespace)
  with constructor overrides; config errors name the environment variable.
- The official Pinecone Python SDK (`pinecone`, currently 11.1.0 — the
  successor to the deprecated `pinecone-client`) ships behind a new
  `pinecone` optional extra added to `[project.optional-dependencies]`,
  `all`, and `dev`; missing-extra errors name `balt-etl[pinecone]`
  (ADR 0003).
- Unit tests in `tests/test_pinecone_connector.py` using
  `assert_connector_contract` with a faked client, covering the five
  required cases plus pagination determinism, prefix scoping, window-filter
  construction, configuration precedence, and batching, plus a
  `PineconeConnector` factory registered in the contract gate.

## Capabilities

### New Capabilities

- `connectors/pinecone` — window-bounded extraction from a Pinecone vector
  index: window semantics and time encodings, server-side metadata
  filtering with client-side window verification, caller-declared
  projection over record metadata, configuration, zero-row streams,
  deterministic id-ordered reruns, read-only guarantees, and
  client/connection failure translation.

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
  the optional `pinecone` extra to `[project.optional-dependencies]`,
  `all`, and `dev` (dev ships every driver today) and the connector
  package.
- **Files:** new `src/balt/connectors/pinecone/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_pinecone_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `pinecone` extra lines
  in `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `pinecone` SDK is a lazy optional extra.
