# Tasks

## 1. Package scaffolding

- [x] 1.1 Create `src/balt/connectors/snowflake/` with `__init__.py`
      re-exporting `SnowflakeConnector`, `SnowflakeSettings`,
      `SnowflakeStream`, plus `README.md`/`CHANGELOG.md` matching the
      bigquery connector layout — verify the package imports without the
      extra installed (`python -c "from balt.connectors.snowflake import
      SnowflakeConnector, SnowflakeSettings, SnowflakeStream"`).
- [x] 1.2 Add the `snowflake = ["snowflake-connector-python>=3.0"]`
      extra and extend `all` in `pyproject.toml` — verify the metadata
      resolves (`python -c "import tomllib; tomllib.load(open('pyproject.toml','rb'))"`).

## 2. Connector implementation

- [x] 2.1 Implement `SnowflakeSettings`, `SnowflakeStream`, and
      `SnowflakeConnector` in `connector.py` per design.md: lazy SDK
      import naming `balt-etl[snowflake]`, `BALT_SNOWFLAKE_*` settings
      with constructor overrides, validated double-quoted identifiers,
      parameterized half-open window with tz-aware UTC bindings,
      `ORDER BY` determinism, 10,000-row batches, error chaining and
      drift translation, injectable `connect=` seam — verify with
      `pytest tests/test_snowflake_connector.py`.
- [x] 2.2 Write `tests/test_snowflake_connector.py` covering the five
      required cases (populated window, empty window, idempotent rerun,
      error handling, schema drift) plus settings/env resolution,
      constructor override, window parameterization, identifier
      validation, deterministic ordering, and batch round-fetching with
      a fake connection — verify `pytest tests/test_snowflake_connector.py`
      passes.

## 3. Gate and docs

- [x] 3.1 Register a `_snowflake_contract_case` factory in
      `tests/test_connector_contract_gate.py` using the injected fake
      connect seam — verify `pytest tests/test_connector_contract_gate.py`
      passes with `SnowflakeConnector` in the parametrized ids.
- [x] 3.2 Write `src/balt/connectors/snowflake/README.md` (install
      `balt-etl[snowflake]`, `BALT_SNOWFLAKE_*` settings, timestamp
      column guidance, stream binding, usage snippet) and record
      `CHANGELOG.md` — verify the snippet's names and env vars match the
      implementation.

## 4. Verification gates

- [x] 4.1 `ruff check src tests` passes.
- [x] 4.2 `pyrefly check src tests` passes.
- [x] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-snowflake-connector`) after
  implementation review, and verify
  `openspec/specs/connectors/snowflake/spec.md` exists afterwards.
