# Tasks

## 1. Package scaffolding

- [x] 1.1 Create `src/balt/connectors/sqlserver/` with `__init__.py`
      re-exporting only `SqlServerConnector` and `SqlServerStream`, plus a
      `README.md`/`CHANGELOG.md` matching the redshift connector layout —
      verify the package imports (`python -c "from balt.connectors.sqlserver
      import SqlServerConnector"`).

## 2. Connector implementation

- [x] 2.1 Implement `SqlServerStream` and `SqlServerConnector` in
      `connector.py`: lazy pytds import naming `balt-etl[sqlserver]`,
      `BALT_SQLSERVER_DSN` fallback with stdlib DSN parsing (default port
      1433, TLS query parameters), bracket-quoted spec-driven projection
      with validated relation ids, `%s`-parameterized half-open window,
      `use_tz`/`autocommit` connect options, 10,000-row batches, and error
      translation per design.md — verify with
      `pytest tests/test_sqlserver_connector.py`.
- [x] 2.2 Write `tests/test_sqlserver_connector.py` covering the five
      required cases (populated window, empty window, idempotent rerun,
      error handling, schema drift) plus config/DSN resolution, batch
      round-fetching, and relation/DSN validation, monkeypatching
      `pytds.connect` — verify `pytest tests/test_sqlserver_connector.py`
      passes.

## 3. Documentation

- [x] 3.1 Expand `src/balt/connectors/sqlserver/README.md` (install,
      configuration, streams, usage, DSN format, Azure SQL TLS note) and
      record the initial release in the connector's `CHANGELOG.md` — verify
      the README's usage snippet imports names that exist.

## 4. Verification gates

- [x] 4.1 `ruff check src tests` passes.
- [x] 4.2 `pyrefly check src tests` passes.
- [x] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Register a contract-gate factory for `SqlServerConnector` in
  `tests/test_connector_contract_gate.py`, then archive the change
  (`openspec archive add-sqlserver-connector`) after implementation review,
  and verify `openspec/specs/connectors/sqlserver/spec.md` exists
  afterwards.
