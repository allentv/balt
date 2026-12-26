# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
`postgres`/`redshift`/`mysql`/`sqlserver` exemplars establish the
relational extraction pattern for SQL sources: caller-declared
`Stream` bindings (spec + relation + time column), spec-driven projection,
parameterized half-open windows, deterministic `ORDER BY`, 10,000-row
batches, and driver-error translation — this connector follows that shape.

Driver facts verified against official sources:

- **`clickhouse-connect` 1.14.0** is the current stable release
  (2026-12-01, https://github.com/ClickHouse/clickhouse-connect/releases/tag/v1.14.0;
  https://pypi.org/project/clickhouse-connect — the "ClickHouse Database
  Core Driver for Python, Pandas, and NumPy", published by
  clients@clickhouse.com; 1.15.0rc2 is only a release candidate). It is
  Apache-2.0, `python_requires=">=3.10,<3.16"`, with runtime dependencies
  `certifi` and `urllib3>=1.26`
  (https://github.com/ClickHouse/clickhouse-connect/blob/v1.14.0/setup.py),
  so it resolves under this repo's Python floor and adds no core dependency.
- The official API used here: `clickhouse_connect.get_client(dsn=...)`
  builds an HTTP client from a connection URL — credentials are
  percent-decoded, a database comes from the URL path, ports 443/8443
  select HTTPS, default HTTP port is 8123
  (https://clickhouse.com/docs/integrations/language-clients/python/driver-api
  and `clickhouse_connect/driver/__init__.py::_parse_connection_params`).
- Streaming: `Client.query_rows_stream(query, parameters=..., settings=...,
  query_tz=...)` returns a one-shot `StreamContext` that yields rows one at
  a time; `stream.source.column_names` exposes the result columns; the
  context must be opened with `with` and closes the response even on
  exceptions (https://clickhouse.com/docs/integrations/language-clients/python/advanced-querying#streaming-queries).
- Parameter binding: ClickHouse server-side binding via
  `{name:Type}` placeholders (including `{name:DateTime64(6, 'UTC')}` and
  quoted timezone declarations) with a Python `parameters` dict — the
  driver formats aware datetimes into the placeholder's declared timezone
  (https://clickhouse.com/docs/integrations/language-clients/python/driver-api#parameters-argument).
- Errors: `clickhouse_connect.driver.exceptions` carries the DB-API
  hierarchy; `Error` subclasses expose `.code` (numeric ClickHouse error
  code) and `.name` (symbolic name). Server HTTP errors are raised as
  `DatabaseError`, transport/network failures as `OperationalError`, and a
  dropped connection mid-stream as `StreamFailureError`
  (https://clickhouse.com/docs/integrations/language-clients/python/driver-api#exceptions;
  `clickhouse_connect/driver/_backend/httpcommon.py::build_http_error`).
- Error codes used for schema-drift translation, from ClickHouse's
  `ErrorCodes.cpp` / `error-codes.tsv`: **16 `NO_SUCH_COLUMN_IN_TABLE`**,
  **47 `UNKNOWN_IDENTIFIER`** (selecting a dropped column raises this at
  query start), **60 `UNKNOWN_TABLE`**
  (https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/ErrorCodes.cpp).
- The comparison driver, **`clickhouse-driver` 0.2.11** (2026-07-17,
  https://pypi.org/project/clickhouse-driver), is a community native-TCP
  client; its `Client.execute` materializes full result sets (streaming
  needs `execute_with_progress` callbacks), and it has no DSN factory.
- Local verification on this repo's stack: pyarrow 27.0.0
  `RecordBatch.from_pylist(..., schema=...)` accepts both naive-UTC and
  tz-aware `datetime` values and normalizes them onto
  `pa.timestamp("us", tz="UTC")` fields, so driver datetime output lands on
  spec-declared UTC fields without a conversion layer.

## Goals / Non-Goals

**Goals:**

- A `ClickHouseConnector` with `name = "clickhouse"` and
  `ClickHouseStream(spec, relation, time_column)` bindings, behaviorally
  isomorphic to the postgres/mysql connectors (same spec obligations, same
  error wording shape, same eager error timing from `extract()`).
- Window bounds from `ExtractWindow` only, bound as typed UTC query
  parameters into a read-only `SELECT`; deterministic row order; streaming
  10,000-row batches; zero-batch guarantee for missing declared columns.
- Tests green with the client entirely faked (no server required).

**Non-Goals:**

- No ClickHouse-specific features: materialized views, `system.*`
  introspection, CDC/replacing-queue tailing, shard/cluster (`ON CLUSTER`)
  awareness, compression/credential options beyond the DSN.
- No `schemas.py`: like postgres/redshift/mysql, streams are
  caller-declared (ClickHouse tables are customer-specific); no
  module-level `StreamSpec` constants.
- No shared base class or shared module with any other connector — the
  protocol is structural (Decision 3).
- No `LIMIT/OFFSET` pagination, no connection reuse across extracts
  (Decision 6), no write path of any kind (read-only `SELECT`).

## Decisions

1. **Package layout mirrors the SQL exemplars**: a new
   `src/balt/connectors/clickhouse/` folder with `__init__.py`
   re-exporting only `ClickHouseConnector` and `ClickHouseStream`,
   `connector.py`, `README.md`, `CHANGELOG.md`. No `schemas.py`: the
   schema-as-code rule (AGENTS.md) offers two declared patterns, and
   ClickHouse is an arbitrary-relation source — the caller chooses which
   `db.table` and which columns matter, exactly like postgres/redshift
   (and unlike buildkite/github's fixed API object shapes, where
   module-level `StreamSpec` constants in `schemas.py` fit). Schemas are
   therefore declared by the caller's `StreamSpec` binding and never
   introspected from `system.columns`.
2. **Driver: `clickhouse-connect`, not `clickhouse-driver` and not a
   hand-rolled HTTP client.** It is the official ClickHouse-maintained
   core driver, current stable 1.14.0 with active releases, speaks the
   HTTP interface without native-protocol parsing, offers exactly the API
   surface this connector needs (`get_client(dsn=...)`,
   `query_rows_stream`, typed server-side binding, `.code`/`.name` error
   attributes), and streams lazily by design. `clickhouse-driver` 0.2.11
   is community-maintained with a July 2026 release, materializes results
   through `execute()`, and lacks DSN parsing. A raw stdlib HTTP client
   would re-implement result formats, compression, TLS, and error parsing
   (ADR 0003 prefers an optional extra over hand-rolled protocol code).
   The client is imported lazily inside `_driver()`; `ImportError` names
   `pip install "balt-etl[clickhouse]"`, and the `clickhouse` extra is
   declared in `[project.optional-dependencies]`, `all`, and `dev`.
3. **Structural protocol, independent duplicate.** The connector satisfies
   `Connector` structurally (`name`, `streams()`, `extract()`); no base
   class, no registry, no cross-imports from postgres/mysql — the house
   precedent (`postgres`/`redshift`, re-affirmed by valkey Decision 7) is
   independent duplication over shared helpers, so each spec stays
   independently evolvable.
4. **Config: `ClickHouseSettings` (pydantic-settings) + constructor
   override.** `dsn` constructor argument → `ClickHouseSettings().dsn`
   (env prefix `BALT_CLICKHOUSE_`, field description names
   `BALT_CLICKHOUSE_DSN`) → `ValueError` naming `BALT_CLICKHOUSE_DSN` when
   neither is set. The DSN format is
   `clickhouse://user:password@host[:port][/database]`; the connector
   validates scheme and hostname with `urllib.parse.urlparse` (invalid DSN
   errors name `BALT_CLICKHOUSE_DSN`) and then hands the URL to
   `get_client(dsn=...)`, whose parser percent-decodes credentials and
   derives the database from the path. TLS is selected by port 8443/443
   (the driver maps those to HTTPS automatically); documented in README.
   Core dependencies stay `pyarrow` + `pydantic-settings`.
5. **Query composition copies the mysql pattern.** Backtick-quote every
   projected column from `spec.schema.names` (doubling embedded
   backticks), split the relation on `.` with every part validated against
   `[A-Za-z_][A-Za-z0-9_]*` (one part allowed — the DSN's database
   applies), quote `time_column`, and emit:
   `SELECT {projection} FROM {relation} WHERE {time_column} >= {window_start:DateTime64(6, 'UTC')} AND {time_column} < {window_end:DateTime64(6, 'UTC')} ORDER BY {order_by}`
   with `parameters={"window_start": window.start, "window_end":
   window.end}` (server-side binding: tz-aware UTC instants preserved to
   microsecond precision regardless of server timezone; never string
   interpolation). `ORDER BY` uses `spec.primary_key`, falling back to
   `(time_column, first-column tie-breaker)` with `dict.fromkeys`
   de-duplication — the mysql/postgres deterministic-order rule. Only
   `SELECT` statements are ever composed.
6. **Streaming and batching: `query_rows_stream` with eager first-row
   priming; no LIMIT pagination.** `extract()` connects, enters the
   `StreamContext` under an `ExitStack`, and pulls the first row before
   returning the iterator — this makes server errors (missing column,
   missing table) surface from `extract()` itself, isomorphic to
   psycopg/pymysql raising at `execute()` inside `extract()`, and
   guarantees zero batches were produced. Subsequent rows stream lazily;
   rows are zipped with `source.column_names` into dicts and buffered into
   slices of exactly `_BATCH_ROWS = 10_000` before
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)`, so batch
   boundaries are deterministic even though ClickHouse block sizes are
   not ("should not be treated as stable" per driver docs). A
   `settings={"max_block_size": 10_000}` hint aligns server blocks with
   the batch size. `LIMIT/OFFSET` pagination is **not** warranted: the
   Native-format HTTP stream already delivers rows with bounded memory in
   one pass, whereas `LIMIT n OFFSET m` would re-run the scan per page and
   break single-pass streaming; postgres/mysql do not paginate either.
   `query_tz="UTC"` normalizes bare `DateTime` columns to UTC on the
   driver side; typed non-UTC columns arrive tz-aware and pyarrow
   normalizes them onto `tz="UTC"` spec fields (verified locally, see
   Context).
7. **Error translation, eager where the house pattern is eager.**
   Ordering inside `extract()`: unknown stream → `KeyError` listing
   declared streams; missing DSN → `ValueError` naming
   `BALT_CLICKHOUSE_DSN`; invalid DSN → `ValueError` naming
   `BALT_CLICKHOUSE_DSN`; missing extra → `ImportError` naming
   `balt-etl[clickhouse]` — all before any connection. Client creation
   failures (`exceptions.Error` from `get_client`) →
   `ConnectionError("clickhouse connection failed: ...")` chained (mirrors
   `psycopg.Error` → `ConnectionError`). Query execution (first-row
   priming): server `DatabaseError` with `exc.code` in `{16, 47, 60}` →
   `ValueError("stream ...: relation ... is missing a declared column
   (dropped or renamed?): ...")` chained, naming stream and relation with
   the driver message naming the column; any other driver error
   re-raises. A `StreamFailureError` mid-stream propagates (its message
   carries the underlying failure). The stream context and client are
   closed on every path — priming errors, mid-consumption errors, and
   normal completion (`ExitStack` + `finally`).
8. **Tests fake the client seam.** `tests/test_clickhouse_connector.py`
   monkeypatches `clickhouse_connect.get_client` with an in-memory fake
   returning a `StreamContext`-shaped iterator (context manager with
   `.source.column_names`) plus a `close()` recorder, so the five
   mandated cases plus query-composition, config-precedence,
   read-only-`SELECT`, and `_BATCH_ROWS=2` batching tests run without a
   server; server errors are real `exceptions.DatabaseError` instances
   constructed with `code=`/`name=`. The contract gate registers a
   `_clickhouse_contract_case` factory the same way
   (`tests/test_connector_contract_gate.py::_mysql_contract_case` is the
   template).

## Risks / Trade-offs

- **Client creation is expensive** (connection + server metadata round
  trip per driver docs), and this connector creates one per `extract()` —
  accepted for parity with postgres/mysql per-extract connection
  lifecycles and leak-free cleanup; pooling/reuse across extracts is a
  possible follow-up.
- **Server-side binding requires a server that supports bound query
  parameters** (standard on all supported ClickHouse versions; the driver
  documents it as the recommended mode for `SELECT`).
- **`ORDER BY` sorts the full window server-side**: same cost model as
  the postgres/mysql exemplars; the tie-breaker column keeps reruns
  byte-identical, which is worth more than an unstable cheaper order.
- **Block sizes vary** despite `max_block_size`; mitigated by
  re-slicing rows into exact 10,000-row batches client-side.
- **Timezone interpretation of stored values** (bare `DateTime` columns
  render in server/session timezone) is normalized through
  `query_tz="UTC"` + Arrow conversion; operators needing a non-UTC source
  zone declare `DateTime('Zone')` columns, which the driver honors
  transparently.
- **No live integration test**: same seam as mysql/postgres — no
  ClickHouse Compose service is added; the contract gate plus the mocked
  five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator adds the
`clickhouse` extra to `pyproject.toml`, registers the contract-gate
factory, and archives the change.
