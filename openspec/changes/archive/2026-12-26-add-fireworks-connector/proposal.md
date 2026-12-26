# Proposal

## Why

Teams that run inference on Fireworks AI need their usage and cost data in the
lakehouse next to the rest of their spend, but balt has no connector for API
SaaS sources. This change adds the Fireworks connector, starting with the one
endpoint that carries the billing usage records.

## What Changes

- New connector package `src/balt/connectors/fireworks/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports
  `FireworksConnector`, implementing the structural Connector protocol.
- Three streams (`serverless_usage`, `dedicated_usage`, `training_usage`)
  extracted from a single endpoint:
  `GET /v1/accounts/{account_id}/billingUsage` with `startTime`/`endTime`
  (inclusive-start, exclusive-end — a direct match for `ExtractWindow`), the
  `usageType` parameter selecting each stream's slice, and an explicit `groupBy`
  per stream so row granularity is deterministic.
- The API caps `endTime - startTime` at 31 days; windows longer than that are
  split into consecutive ≤31-day sub-windows inside `extract()` and emitted as
  one deterministic stream.
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps); proto int64
  token counts arrive as strings and are parsed to `int64` at extraction.
- Configuration via constructor arguments falling back to
  `BALT_FIREWORKS_API_KEY` and `BALT_FIREWORKS_ACCOUNT_ID`, loaded through a
  `pydantic-settings` `BaseSettings` class (`FireworksSettings`); HTTP via
  the standard library.
- Unit tests in `tests/test_fireworks_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus the >31-day window split.

## Capabilities

### New Capabilities

- `connectors/fireworks`: window-bounded extraction of Fireworks account
  billing-usage buckets as fixed-schema streams, covering window semantics and
  31-day chunking, projection/schema drift, configuration, deterministic
  ordering, and API error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); window
  splitting is an internal transport detail that preserves the same observable
  semantics.
- **pyproject.toml version**: not bumped by this change; one feature release
  (0.2.0 → 0.3.0) covers all five connectors at release time.
- **Code**: new files only — `src/balt/connectors/fireworks/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_fireworks_connector.py`. `contracts.py`, `testing.py`, and
  writers are untouched; the contract gate discovers the connector
  automatically.
- **Dependencies**: `pydantic-settings>=2.6` added (env-var settings classes;
  core dependency rule amended 2026-12-26); HTTP remains standard library.
