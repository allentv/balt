# Proposal

## Why

balt can extract from PostgreSQL and Redshift but not from Microsoft SQL
Server, one of the most common relational sources in production — operators
must export manually before balt can load SQL Server tables into Iceberg,
Delta, or flat files.

## What Changes

- Add a `sqlserver` source connector that reuses the `postgres`/`redshift`
  house pattern (caller-declared `SqlServerStream` bindings, spec-driven
  projection, half-open window predicate, deterministic `ORDER BY`,
  10,000-row batches) over the python-tds (`pytds`) driver, with
  `BALT_SQLSERVER_DSN` configuration and lazy loading behind the
  `sqlserver` install extra (`pip install "balt-etl[sqlserver]"`).
- DSN format `sqlserver://user:password@host[:port][/database]` parsed with
  the standard library (`urllib.parse`), default port 1433, optional
  database path, plus optional TLS query parameters (`cafile`,
  `validate_host`, `enc_login_only`) passed through to the driver so
  encryption-requiring hosts such as Azure SQL are reachable (documented in
  the connector README).
- Document the connector (install, configuration, streams, usage, DSN
  format, TLS note) in `src/balt/connectors/sqlserver/README.md` and record
  the initial release in the connector's `CHANGELOG.md`.

The `sqlserver = ["python-tds>=1.15"]` extra and its entry in `all` are
already declared in `pyproject.toml`; this change does not modify them.

## Capabilities

### New Capabilities

- `connectors/sqlserver` — window-bounded extraction from SQL Server
  tables: window semantics, configuration, zero-row streams, deterministic
  reruns, driver/connection failure translation, and schema-drift
  projection rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector is
  a conforming implementation of the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the new connector implements
  the existing contract.
- **Package version in pyproject.toml: not affected.** Version bumps happen
  through the `release` capability; the `sqlserver` extra already exists, so
  this change adds no dependency metadata at all.
- **Files:** new `src/balt/connectors/sqlserver/` (`__init__.py`,
  `connector.py`, `README.md`, `CHANGELOG.md`) and
  `tests/test_sqlserver_connector.py`. The contract-gate factory entry in
  `tests/test_connector_contract_gate.py` is added separately by the
  integrator.
