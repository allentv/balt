# Tasks

## 1. Dependency policy amendment

- [x] 1.1 Write `docs/adr/0003-cloud-sdks-in-connectors.md` amending ADR
      0001: cloud SDKs are forbidden in core modules but permitted inside
      a single `balt/connectors/<name>/` package behind an optional extra
      with a lazy import — verify the ADR states the amendment and
      consequences.
- [x] 1.2 Update the AGENTS.md connector boundary to match ADR 0003 —
      verify the wording names the allowed locus (one connector package,
      optional extra, lazy import) and keeps core modules forbidden.

## 2. Package scaffolding

- [x] 2.1 Create `src/balt/connectors/bigquery/` with `__init__.py`
      re-exporting `BigQueryConnector`, `BigQuerySettings`,
      `BigQueryStream`, plus `README.md`/`CHANGELOG.md` — verify the
      package imports without the extra installed.
- [x] 2.2 Add the `bigquery = ["google-cloud-bigquery>=3.0"]` extra and
      extend `all` in `pyproject.toml` — verify the metadata resolves.

## 3. Connector implementation

- [x] 3.1 Implement `BigQuerySettings`, `BigQueryStream`, and
      `BigQueryConnector` in `connector.py`: lazy SDK import naming
      `balt-etl[bigquery]`, settings/constructor/ADC resolution,
      backtick-quoted validated identifiers, parameterized half-open
      window with TIMESTAMP query parameters, `ORDER BY` determinism,
      10,000-row batches, error chaining and drift translation, injectable
      `client_factory` seam — verify with
      `pytest tests/test_bigquery_connector.py`.
- [x] 3.2 Write `tests/test_bigquery_connector.py` covering the five
      required cases (populated window, empty window, idempotent rerun,
      error handling, schema drift) plus settings/env resolution, window
      parameterization, identifier validation, and batch round-fetching
      with a fake client — verify `pytest tests/test_bigquery_connector.py`
      passes.

## 4. Gate and docs

- [x] 4.1 Register a `_bigquery_contract_case` factory in
      `tests/test_connector_contract_gate.py` using the injected fake
      client — verify `pytest tests/test_connector_contract_gate.py`
      passes with `BigQueryConnector` in the parametrized ids.
- [x] 4.2 Write `src/balt/connectors/bigquery/README.md` (install,
      ADC/`GOOGLE_APPLICATION_CREDENTIALS`, `BALT_BIGQUERY_*` settings,
      stream binding, usage snippet) and record `CHANGELOG.md` — verify
      the snippet's names and env vars match the implementation.

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes.
- [x] 5.2 `pyrefly check src tests` passes.
- [x] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-bigquery-connector`) after
  implementation review, and verify `openspec/specs/connectors/bigquery/spec.md`
  exists afterwards.
