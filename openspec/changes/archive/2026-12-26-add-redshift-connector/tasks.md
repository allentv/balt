# Tasks

## 1. Package scaffolding

- [x] 1.1 Create `src/balt/connectors/redshift/` with `__init__.py`
      re-exporting `RedshiftConnector`, `RedshiftStream`, and a
      `README.md`/`CHANGELOG.md` matching the postgres connector layout —
      verify the package imports (`python -c "from balt.connectors.redshift
      import RedshiftConnector"`).
- [x] 1.2 Add the `redshift = ["psycopg[binary]>=3.1"]` extra and extend
      `all` in `pyproject.toml` — verify with `uv pip install -e ".[redshift]"`
      or by inspecting the resolved metadata.

## 2. Connector implementation

- [x] 2.1 Implement `RedshiftStream` and `RedshiftConnector` in
      `connector.py`: lazy psycopg import naming `balt-etl[redshift]`,
      `BALT_REDSHIFT_DSN` fallback, spec-driven projection with
      `psycopg.sql`, parameterized half-open window, named cursor,
      10,000-row batches, error translation per design.md — verify with
      `pytest tests/test_redshift_connector.py`.
- [x] 2.2 Write `tests/test_redshift_connector.py` covering the five
      required cases (populated window, empty window, idempotent rerun,
      error handling, schema drift) plus config/DSN resolution and batch
      round-fetching, mocking `psycopg.connect` — verify
      `pytest tests/test_redshift_connector.py` passes.

## 3. Gate, docs, and integration

- [x] 3.1 Register a `_redshift_contract_case` factory in
      `tests/test_connector_contract_gate.py` so the structural gate runs
      `assert_connector_contract` against `RedshiftConnector` — verify
      `pytest tests/test_connector_contract_gate.py` passes with
      `RedshiftConnector` in the parametrized ids.
- [x] 3.2 Expand `src/balt/connectors/redshift/README.md` (install,
      configuration, streams, usage, sslmode note for cloud deployments)
      and record the change in `CHANGELOG.md` — verify the README's usage
      snippet imports names that exist.
- [x] 3.3 Document managed-Postgres DSN recipes (RDS, Cloud SQL, Azure
      Database for PostgreSQL) in `src/balt/connectors/postgres/README.md`
      — docs-only, no behavior change; verify the DSN formats match
      psycopg's `postgres://` URI form.

## 4. Verification gates

- [x] 4.1 `ruff check src tests` passes.
- [x] 4.2 `pyrefly check src tests` passes.
- [x] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-redshift-connector`) after
  implementation review, and verify `openspec/specs/connectors/redshift/spec.md`
  exists afterwards.
