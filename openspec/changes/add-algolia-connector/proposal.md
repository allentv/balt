# Proposal

## Why

Algolia is a widely used hosted search service, but balt has no search-index
source: teams whose records live in Algolia indexes must export manually
before balt can load their data. This change adds a connector that extracts
window-bounded, fixed-schema record streams from an Algolia index so
pipelines can load Algolia data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/algolia/` with the standard
  connector layout: `__init__.py` re-exporting `AlgoliaConnector` and
  `AlgoliaStream`, `connector.py`, `README.md`, `CHANGELOG.md` (no
  `schemas.py` — Algolia records are schemaless, so streams are
  caller-declared bindings following the neo4j/valkey pattern).
- `AlgoliaConnector(*, streams: tuple[AlgoliaStream, ...], ...)` implements
  the structural Connector protocol with index semantics: follow the
  cursor-based `browse` loop per stream's index (up to 1,000 records per
  request), narrow the browse to the window server-side with `numericFilters`
  when the time attribute is numeric, place each record in the half-open
  window `[start, end)` on the stream's `time_field` per its
  `time_encoding` (`epoch_seconds` | `epoch_millis` | `iso8601`), read only
  the declared attributes, sort records by `objectID` for deterministic
  output, and emit 10,000-row batches. A record in the window missing a
  declared column raises before any batch is emitted; a record missing the
  time attribute is excluded (NULL semantics).
- Configuration via `BALT_ALGOLIA_APP_ID`, `BALT_ALGOLIA_API_KEY`, and
  `BALT_ALGOLIA_INDEX` with constructor overrides; config errors name the
  environment variable that was missing or invalid.
- The official Algolia Python client (`algoliasearch`) ships behind a new
  `algolia` optional extra added to `[project.optional-dependencies]`,
  `all`, and `dev`; missing-extra errors name `balt-etl[algolia]` (ADR
  0003). The connector is strictly read-only: it issues `browse` requests
  only and never writes, clears, or deletes indexes or records.
- Unit tests in `tests/test_algolia_connector.py` using
  `assert_connector_contract` with a faked client, covering the five
  required cases plus cursor-loop pagination, numericFilters window
  narrowing, time-encoding conversion, deterministic objectID ordering,
  configuration precedence, read-only call surface, and batching, plus an
  `AlgoliaConnector` factory registered in the contract gate.

## Capabilities

### New Capabilities

- `connectors/algolia` — window-bounded extraction from an Algolia index:
  window semantics and time encodings, server-side window narrowing,
  schemaless projection rules, configuration, zero-row streams,
  deterministic reruns, read-only access, client failure translation, and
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
  the optional `algolia` extra to `[project.optional-dependencies]`, `all`,
  and `dev` (dev ships every driver today) and the connector package.
- **Files:** new `src/balt/connectors/algolia/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_algolia_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `algolia` extra lines
  in `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `algoliasearch` client is a lazy optional extra.
