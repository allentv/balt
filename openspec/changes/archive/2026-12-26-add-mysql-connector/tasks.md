# Tasks

## 1. Package scaffolding

- [x] 1.1 Create `src/balt/connectors/mysql/` with `__init__.py`
      re-exporting `MySQLConnector` and `MySQLStream`, plus a
      `README.md`/`CHANGELOG.md` matching the postgres/redshift connector
      layout — verify the package imports (`python -c "from
      balt.connectors.mysql import MySQLConnector"`).
- [x] 1.2 Confirm the pre-declared `mysql = ["PyMySQL>=1.1"]` extra covers
      the lazy driver import — verify by inspecting `[project.optional-dependencies]`
      in `pyproject.toml` (no edit needed by this change).

## 2. Connector implementation

- [x] 2.1 Implement `MySQLStream` and `MySQLConnector` in `connector.py`:
      lazy pymysql import naming `balt-etl[mysql]`, `BALT_MYSQL_DSN`
      fallback with `urllib.parse` DSN parsing (default port 3306,
      `?ssl=true` → `ssl.create_default_context()`), validated `db.table`
      relation, spec-driven backtick-quoted projection, parameterized
      half-open window, `cursorclass=pymysql.cursors.DictCursor`, 10,000-row
      `fetchmany` batches, error translation per design.md — verify with
      `pytest tests/test_mysql_connector.py`.
- [x] 2.2 Write `tests/test_mysql_connector.py` covering the five required
      cases (populated window, empty window, idempotent rerun, error
      handling, schema drift) plus config/DSN resolution, window
      parameterization, batch round-fetching, DSN/`ssl=true` parsing,
      relation validation, and value/type handling, monkeypatching
      `pymysql.connect` — verify `pytest tests/test_mysql_connector.py`
      passes.

## 3. Docs

- [x] 3.1 Write `src/balt/connectors/mysql/README.md` (install,
      configuration, streams, usage snippet, DSN format incl. the `ssl=true`
      TLS mapping) and `CHANGELOG.md` (Unreleased: initial release) — verify
      the usage snippet imports names that exist.

## 4. Verification gates

- [x] 4.1 `ruff check src tests` passes.
- [x] 4.2 `pyrefly check src tests` passes.
- [x] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- The contract-gate factory entry in `tests/test_connector_contract_gate.py`
  is registered by the integrator once this change lands.
- Archive the change (`openspec archive add-mysql-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/mysql/spec.md` exists afterwards.
