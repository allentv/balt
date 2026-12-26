# Proposal

## Why

Elasticsearch is one of the most widely deployed document stores, but balt
has no document source: teams holding time-stamped events, logs, or records
in Elasticsearch indices must export them manually before balt can load the
data. This change adds a connector that extracts window-bounded,
fixed-schema record streams from index patterns so pipelines can load
Elasticsearch documents into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/elasticsearch/` with the
  standard connector layout: `__init__.py` re-exporting
  `ElasticsearchConnector` and `ElasticsearchStream`, `connector.py`,
  `README.md`, `CHANGELOG.md` (no `schemas.py` — streams are
  caller-declared bindings, the neo4j/valkey pattern for schemaless
  sources).
- `ElasticsearchConnector(*, streams: tuple[ElasticsearchStream, ...],
  url: str | None = None)` implements the structural Connector protocol
  with index-pattern semantics: open a point in time over the stream's
  index pattern, paginate with `search_after` sorted by the declared
  `time_field` ascending with a unique tiebreaker, apply a server-side
  half-open range query plus an exact client-side `[start, end)` filter per
  `time_encoding` (`epoch_seconds` | `epoch_millis` | `iso8601`), project
  `_source` to the declared columns only, then validate, deterministically
  sort, and emit 10,000-row batches.
- Configuration via `BALT_ELASTICSEARCH_URL` (default
  `http://localhost:9200`) with a constructor `url` override, plus optional
  `BALT_ELASTICSEARCH_API_KEY` or `BALT_ELASTICSEARCH_USERNAME` /
  `BALT_ELASTICSEARCH_PASSWORD` authentication; config errors name the
  environment variable.
- The official `elasticsearch` Python client (9.x line, currently 9.6.2)
  ships behind a new `elasticsearch` optional extra added to
  `[project.optional-dependencies]`, `all`, and `dev`; missing-extra
  errors name `balt-etl[elasticsearch]` (ADR 0003).
- Unit tests in `tests/test_elasticsearch_connector.py` using
  `assert_connector_contract` with a faked client, covering the five
  required cases plus pagination determinism, boundary filtering, source
  projection, configuration precedence, and batching, plus an
  `ElasticsearchConnector` factory registered in the contract gate.

## Capabilities

### New Capabilities

- `connectors/elasticsearch` — window-bounded extraction from Elasticsearch
  index patterns: window semantics and time encodings, caller-declared
  bindings, `_source` projection, point-in-time deterministic pagination,
  configuration, zero-row streams, and failure translation.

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
  the optional `elasticsearch` extra to `[project.optional-dependencies]`,
  `all`, and `dev` (dev ships every driver today) and the connector
  package.
- **Files:** new `src/balt/connectors/elasticsearch/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_elasticsearch_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `elasticsearch` extra
  lines in `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `elasticsearch` client is a lazy optional extra.
