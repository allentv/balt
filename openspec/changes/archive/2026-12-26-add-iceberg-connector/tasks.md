# Tasks

## 1. Connector implementation

- [x] 1.1 Create `src/balt/connectors/iceberg/` with `__init__.py`
      re-exporting `IcebergConnector`, `IcebergStream`, plus `README.md`
      and `CHANGELOG.md` (house layout) — verify the package imports
      without pulling pyiceberg into `sys.modules`.
- [x] 1.2 Implement `IcebergConnector` in `connector.py` per design.md:
      lazy pyiceberg import naming `balt-etl[iceberg]`, name resolution
      (constructor → `BALT_ICEBERG_CATALOG` → ValueError), identifier
      validation, schema-level drift check before scan, half-open
      expression filter, `selected_fields` projection, UTC normalization,
      client-side deterministic sort, 10,000-row batches, chained error
      translation — verify with `pytest tests/test_iceberg_connector.py`.

## 2. Tests

- [x] 2.1 Write `tests/test_iceberg_connector.py` with the fake-catalog
      seam covering the five mandated cases (populated window passes
      `assert_connector_contract`, empty window zero-row, idempotent rerun
      identical batches, error handling: missing extra + missing table +
      request failure chained, schema drift: gained column unchanged /
      declared missing raises with zero scans) plus: env/constructor
      catalog-name resolution, missing name ValueError, half-open filter
      structure and literal micros, `selected_fields` exactness, unknown
      stream KeyError, batching at `_BATCH_ROWS`, UTC normalization of
      tz-less timestamp columns, incompatible retyped values raising —
      verify `pytest tests/test_iceberg_connector.py` passes.

## 3. Gate and docs

- [x] 3.1 Register an `_iceberg_contract_case` factory in
      `tests/test_connector_contract_gate.py` (fake catalog seam) — verify
      `pytest tests/test_connector_contract_gate.py` passes with
      `IcebergConnector` among the parametrized ids.
- [x] 3.2 Write `src/balt/connectors/iceberg/README.md` (install,
      configuration incl. `BALT_ICEBERG_CATALOG` and pyiceberg env
      properties, stream binding, usage snippet, timestamp-column note)
      and `CHANGELOG.md` — verify the snippet's names exist.

## 4. Verification gates

- [x] 4.1 `ruff check src tests` passes.
- [x] 4.2 `pyrefly check src tests` passes.
- [x] 4.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change (`openspec archive add-iceberg-connector`) after
  review, and verify `openspec/specs/connectors/iceberg/spec.md` exists
  afterwards.
