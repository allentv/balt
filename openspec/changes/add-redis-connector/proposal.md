# Proposal

## Why

Redis is the most widely deployed open-source key-value store, but balt has
no Redis key-value source: teams storing records in a Redis keyspace
(session rows, feature flags, JSON documents) must export manually before
balt can load their data. This change adds a connector that extracts
window-bounded, fixed-schema record streams from a Redis keyspace so
pipelines can load Redis data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/redis/` with the standard
  connector layout: `__init__.py` re-exporting `RedisConnector` and
  `RedisStream`, `connector.py`, `README.md`, `CHANGELOG.md` (no
  `schemas.py` — streams are caller-declared bindings, the neo4j/valkey
  pattern for arbitrary/schemaless sources).
- `RedisConnector(*, streams: tuple[RedisStream, ...])` implements the
  structural Connector protocol with keyspace semantics: SCAN the keyspace
  per stream pattern, lexicographically sort the collected keys, dispatch
  each key by type (hash → declared fields; string → JSON object; other
  types excluded), place each record in the half-open window
  `[start, end)` on the stream's `time_field` per its `time_encoding`
  (`epoch_seconds` | `epoch_millis` | `iso8601`), and emit 10,000-row
  batches in deterministic key order. A key lacking the time field is
  excluded; an in-window record missing any other declared column raises
  before any batch is emitted.
- Configuration via `BALT_REDIS_URL` (default
  `redis://localhost:6379/0`) with a constructor `url` override; config
  errors name the environment variable.
- The official Redis Python client (`redis`, redis-py) ships behind a new
  `redis` optional extra added to `[project.optional-dependencies]`,
  `all`, and `dev`; missing-extra errors name `balt-etl[redis]` (ADR
  0003).
- Unit tests in `tests/test_redis_connector.py` using
  `assert_connector_contract` with a faked client, covering the five
  required cases plus SCAN/sort determinism, key-type dispatch, window
  encoding conversion, configuration precedence, and batching, plus a
  `RedisConnector` factory registered in the contract gate.
- By house precedent (postgres/redshift, and valkey design Decision 7) the
  connector is an **independent duplicate** of the shipped valkey
  connector: no shared base class, no shared helpers, no cross-imports
  between `balt.connectors.redis` and `balt.connectors.valkey`.

## Capabilities

### New Capabilities

- `connectors/redis` — window-bounded extraction from a Redis keyspace:
  window semantics and time encodings, key-type dispatch, configuration,
  zero-row streams, deterministic reruns, client/connection failure
  translation, and schema-drift rules.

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
  the optional `redis` extra to `[project.optional-dependencies]`, `all`,
  and `dev` (dev ships every driver today) and the connector package.
- **Files:** new `src/balt/connectors/redis/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_redis_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `redis` extra lines in
  `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `redis` client is a lazy optional extra.
