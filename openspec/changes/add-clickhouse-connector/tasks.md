# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/clickhouse/` with `__init__.py`
      re-exporting `ClickHouseConnector`, `ClickHouseStream`, plus
      `README.md`/`CHANGELOG.md` matching the mysql connector layout (no
      `schemas.py` — streams are caller-declared bindings per design.md
      Decision 1) — verify the package imports (`python -c "from
      balt.connectors.clickhouse import ClickHouseConnector,
      ClickHouseStream"`).
- [ ] 1.2 Declare `ClickHouseStream(spec, relation, time_column)` and the
      constructor `ClickHouseConnector(*, streams: tuple[ClickHouseStream,
      ...])` with a name→stream index — verify with tests: unknown extract
      stream names raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution, lazy driver, and client lifecycle
      per design.md Decisions 2/4/7: `ClickHouseSettings`
      (`pydantic-settings`, env prefix `BALT_CLICKHOUSE_`, field
      description naming `BALT_CLICKHOUSE_DSN`), constructor `dsn`
      override winning over environment, missing DSN raising `ValueError`
      naming `BALT_CLICKHOUSE_DSN`, DSN scheme/host validation raising
      `ValueError` naming `BALT_CLICKHOUSE_DSN`, lazy `clickhouse_connect`
      import raising `ImportError` naming `balt-etl[clickhouse]`,
      `get_client(dsn=...)` failures translated to chained
      `ConnectionError("clickhouse connection failed: ...")`, client and
      stream closed on every path — verify with tests: env-only DSN
      resolution, constructor overrides env, no DSN raises naming
      `BALT_CLICKHOUSE_DSN`, malformed DSN raises naming
      `BALT_CLICKHOUSE_DSN`, missing extra names `balt-etl[clickhouse]`,
      unreachable host preserves the original failure.
- [ ] 2.2 Implement the extraction pipeline per design.md Decisions 5/6:
      backtick-quoted spec-driven projection (never `SELECT *`),
      dot-split relation validation against `[A-Za-z_][A-Za-z0-9_]*`,
      server-side bound parameters
      `{window_start:DateTime64(6, 'UTC')}` / `{window_end:DateTime64(6, 'UTC')}`
      fed only from `window.start`/`window.end`, `ORDER BY`
      `spec.primary_key` falling back to `(time_column, first column)`,
      read-only `SELECT` only, eager first-row priming translating server
      codes `{16, 47, 60}` to `ValueError` naming stream/relation/column
      (chained, zero batches) with other driver errors re-raised, rows
      zipped with `source.column_names` into exact `_BATCH_ROWS = 10_000`
      slices via `pa.RecordBatch.from_pylist(..., schema=spec.schema)`,
      `query_tz="UTC"` — verify with tests: half-open boundary rows,
      historical window, executed statement is a `SELECT` with bounds
      passed as parameters (not interpolated), source gained column leaves
      batches unchanged, missing declared column raises from `extract()`
      naming stream/column with zero batches, batching at
      `_BATCH_ROWS = 2` flushes multiple batches, empty window yields zero
      batches.
- [ ] 2.3 Write `tests/test_clickhouse_connector.py` with a fake
      `get_client` returning a `StreamContext`-shaped iterator covering
      the five required cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun,
      error handling for missing extra/bad DSN/connection failure, schema
      drift: added source field leaves the stream unchanged and declared
      column missing from the source raises with zero batches) plus query
      composition, config precedence, read-only enforcement, and batching
      — verify `pytest tests/test_clickhouse_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register a `ClickHouseConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching
      `clickhouse_connect.get_client` with a populated fake (template:
      `_mysql_contract_case`) — verify the gate collects
      `ClickHouseConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `clickhouse = ["clickhouse-connect>=1.14.0"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"clickhouse-connect>=1.14.0"` to `dev` in `pyproject.toml` —
      verify the file parses and the extra name matches the missing-extra
      error.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/clickhouse/README.md` (install
      `pip install "balt-etl[clickhouse]"`, `BALT_CLICKHOUSE_DSN`, DSN
      format `clickhouse://user:password@host[:port][/database]` with
      TLS via ports 8443/443, stream binding with `relation`/
      `time_column`, read-only + half-open window semantics, usage
      snippet with `ExtractWindow`) and seed `CHANGELOG.md` with the
      initial revision entry — verify the README's usage snippet imports
      names that exist and names the env var implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
