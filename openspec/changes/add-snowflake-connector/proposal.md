# Proposal

## Why

balt can extract from PostgreSQL, Redshift, and BigQuery but not from
Snowflake, the warehouse many teams standardize on — Snowflake-hosted data
has no path into balt pipelines today, and operators must export manually
before balt can load them.

## What Changes

- Add a `snowflake` source connector that reuses the managed-warehouse
  house pattern (caller-declared `SnowflakeStream` bindings, spec-driven
  projection, parameterized half-open window predicate, deterministic
  `ORDER BY`, 10,000-row batches), with configuration through a
  `pydantic-settings` class reading `BALT_SNOWFLAKE_*` environment
  variables and constructor-argument overrides.
- The connector imports `snowflake-connector-python` lazily inside
  `src/balt/connectors/snowflake/connector.py` behind a new `snowflake`
  optional extra; a missing extra raises an `ImportError` naming
  `balt-etl[snowflake]`. This is already permitted by ADR 0003 (source
  connector SDKs inside one connector package, optional extra, lazy
  import) — no dependency-policy amendment is needed.
- Add `snowflake` to `[project.optional-dependencies]` and to the `all`
  extra in `pyproject.toml`; register the connector in the contract gate.
- Unit tests in `tests/test_snowflake_connector.py` using
  `assert_connector_contract` against a fake connection seam, covering the
  five required cases plus settings/env resolution, window
  parameterization, identifier validation, pagination-style batch
  round-fetching, and deterministic ordering, plus a
  `_snowflake_contract_case` factory in
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/snowflake` — window-bounded extraction from Snowflake
  tables: window semantics (exact half-open boundaries), configuration
  (settings class, constructor overrides, credential resolution),
  zero-row streams, deterministic reruns, optional-extra and connection
  failure translation, and schema-drift projection rules.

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
  adds optional extras (`snowflake`, extended `all`).
- **Dependency policy: not affected.** ADR 0003 already authorizes
  source-connector SDKs behind lazily imported optional extras; core
  dependencies stay `pyarrow` + `pydantic-settings` and the HTTP transport
  stays standard-library only.
- **Files:** new `src/balt/connectors/snowflake/` (`__init__.py`,
  `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_snowflake_connector.py`, contract-gate factory entry,
  `pyproject.toml` extras.
