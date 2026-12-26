# Proposal

## Why

balt can extract from PostgreSQL, Redshift, and BigQuery, but MySQL — one of
the most common relational sources in production — has no path into balt
pipelines today. Operators must export manually before balt can load the
tables into Iceberg, Delta, or flat files.

## What Changes

- Add a `mysql` source connector that reuses the `postgres`/`redshift` house
  pattern (caller-declared `MySQLStream` bindings, spec-driven projection,
  half-open window predicate, deterministic `ORDER BY`, 10,000-row batches)
  over the PyMySQL driver, with `BALT_MYSQL_DSN` configuration and lazy
  loading behind the `mysql` install extra
  (`pip install "balt-etl[mysql]"`).
- DSN format `mysql://user:password@host[:port][/database]` parsed with the
  standard library (`urllib.parse`), default port 3306, with an optional
  `?ssl=true` query parameter that enables TLS verification (documented in
  the connector README).
- Document the connector (install, configuration, streams, usage, DSN
  format) in `src/balt/connectors/mysql/README.md` and record the initial
  release in the package `CHANGELOG.md`.

The `mysql = ["PyMySQL>=1.1"]` extra and its entry in `all` are already
declared in `pyproject.toml`; this change does not modify them.

## Capabilities

### New Capabilities

- `connectors/mysql` — window-bounded extraction from MySQL tables: window
  semantics, configuration, zero-row streams, deterministic reruns,
  driver/connection failure translation, and schema-drift projection rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector is a
  conforming implementation of the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the new connector implements the
  existing contract.
- **Package version in pyproject.toml: not affected.** Version bumps happen
  through the `release` capability; the `mysql` extra already exists, so this
  change adds no dependency metadata at all.
- **Files:** new `src/balt/connectors/mysql/` (connector, README, CHANGELOG)
  and `tests/test_mysql_connector.py`. The contract-gate factory entry in
  `tests/test_connector_contract_gate.py` is registered by the integrator
  after this change lands; root `README.md` and `docs/adr/` are unchanged.
