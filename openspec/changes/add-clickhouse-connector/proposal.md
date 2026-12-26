# Proposal

## Why

ClickHouse is one of the most widely deployed OLAP databases, but balt has
no ClickHouse source: teams storing events, metrics, and fact tables in
ClickHouse must export manually before balt can load their data. This change
adds a connector that extracts window-bounded, fixed-schema record streams
from ClickHouse tables so pipelines can load ClickHouse data into Iceberg,
Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/clickhouse/` with the standard
  layout: `__init__.py` re-exporting `ClickHouseConnector` and
  `ClickHouseStream`, `connector.py`, `README.md`, `CHANGELOG.md` (no
  `schemas.py` — ClickHouse tables are caller-specific, so streams are
  caller-declared bindings, the postgres/mysql/redshift pattern for
  arbitrary SQL relations).
- `ClickHouseConnector(*, streams: tuple[ClickHouseStream, ...])`
  implements the structural Connector protocol with SQL semantics: each
  `ClickHouseStream(spec, relation, time_column)` binds one relation to one
  `StreamSpec`; extraction runs a read-only `SELECT` projecting exactly the
  declared columns (never `SELECT *`), filters rows with a parameterized
  half-open `[start, end)` predicate on `time_column` bounded solely by
  `ExtractWindow`, orders rows deterministically, and streams 10,000-row
  `pa.RecordBatch` objects matching `spec.schema`.
- Configuration via a constructor `dsn` override falling back to
  `BALT_CLICKHOUSE_DSN`, loaded through a pydantic-settings `BaseSettings`
  class with a `BALT_CLICKHOUSE_*` prefix; missing or invalid DSN errors
  name the environment variable.
- The official ClickHouse Python driver (`clickhouse-connect`) ships behind
  a new `clickhouse` optional extra added to
  `[project.optional-dependencies]`, `all`, and `dev`; missing-extra
  errors name `balt-etl[clickhouse]` (ADR 0003).
- Unit tests in `tests/test_clickhouse_connector.py` using
  `assert_connector_contract` with a faked client, covering the five
  required cases plus query composition, configuration precedence,
  read-only statement enforcement, and batching, plus a
  `ClickHouseConnector` factory registered in the contract gate.

## Capabilities

### New Capabilities

- `connectors/clickhouse` — window-bounded extraction from ClickHouse
  tables: window semantics, configuration, zero-row streams, deterministic
  reruns, read-only queries, client/connection failure translation, and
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
  the optional `clickhouse` extra to `[project.optional-dependencies]`,
  `all`, and `dev` (dev ships every driver today) and the connector
  package.
- **Files:** new `src/balt/connectors/clickhouse/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_clickhouse_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `clickhouse` extra
  lines in `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `clickhouse-connect` client is a lazy optional extra.
