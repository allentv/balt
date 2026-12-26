# Proposal

## Why

Chroma is a widely deployed open-source vector database, but balt has no
document/vector source: teams storing documents and metadata in Chroma
collections must export manually before balt can load their data. This
change adds a connector that extracts window-bounded, fixed-schema record
streams (documents + metadata, no embedding vectors) from a Chroma server
so pipelines can load Chroma data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/chromadb/` with the standard
  connector layout: `__init__.py` re-exporting `ChromadbConnector`,
  `ChromadbStream`, and `ChromadbSettings`, `connector.py`, `README.md`,
  `CHANGELOG.md` (no `schemas.py` — Chroma collections are schemaless, so
  streams are caller-declared bindings, following the neo4j/valkey pattern
  for arbitrary-source connectors).
- `ChromadbConnector(*, streams: tuple[ChromadbStream, ...])` implements
  the structural Connector protocol with collection semantics: page
  `list_collections`, select collections per each stream's
  `collection_pattern` (fnmatch, `None` = all), read records with
  `collection.get(include=["documents", "metadatas"])` paged by
  limit/offset, place each record in the half-open window `[start, end)`
  on the stream's `time_field` per its `time_encoding`
  (`epoch_seconds` | `epoch_millis` | `iso8601`), and emit 10,000-row
  batches in deterministic (collection, id) order. A record lacking the
  time field is excluded; an in-window record missing any other declared
  column raises before any batch is emitted. Read-only: the connector
  never creates, modifies, or deletes collections or records.
- Configuration via `BALT_CHROMADB_HOST`, `BALT_CHROMADB_PORT`,
  `BALT_CHROMADB_SSL`, `BALT_CHROMADB_TOKEN`, `BALT_CHROMADB_TENANT`,
  `BALT_CHROMADB_DATABASE` with constructor overrides; config errors name
  the environment variable.
- The official `chromadb` Python client (Chroma's package on PyPI, 1.5.9)
  ships behind a new `chromadb` optional extra added to
  `[project.optional-dependencies]`, `all`, and `dev`; missing-extra
  errors name `balt-etl[chromadb]` (ADR 0003).
- Unit tests in `tests/test_chromadb_connector.py` using
  `assert_connector_contract` with a faked client, covering the five
  required cases plus collection-pattern matching, (collection, id)
  ordering determinism, window encoding conversion, configuration
  precedence, and batching, plus a `ChromadbConnector` factory registered
  in the contract gate.

## Capabilities

### New Capabilities

- `connectors/chromadb` — window-bounded extraction from a Chroma server:
  window semantics and time encodings, collection selection, field
  projection, configuration, zero-row streams, deterministic reruns,
  client/connection failure translation, read-only access, and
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
  the optional `chromadb` extra to `[project.optional-dependencies]`,
  `all`, and `dev` (dev ships every driver today) and the connector
  package.
- **Files:** new `src/balt/connectors/chromadb/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_chromadb_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `chromadb` extra lines
  in `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `chromadb` client is a lazy optional extra (it pulls heavy transitive
  deps like onnxruntime, so it must never become a core dependency).
