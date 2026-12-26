# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/dbt/` with `__init__.py`
      re-exporting `DbtConnector`, plus `README.md`/`CHANGELOG.md` matching
      the buildkite connector layout — verify the package imports
      (`python -c "from balt.connectors.dbt import DbtConnector"`), and
      confirm `src/balt/__init__.py`, `contracts.py`, and `testing.py` are
      untouched (AGENTS.md: no new imports in core files; this connector
      imports only stdlib `json`/`pathlib`, pyarrow, and pydantic-settings —
      no duckdb, no cloud SDK, no optional extra).
- [ ] 1.2 Declare `schemas.py` with module-level frozen `StreamSpec`
      constants `RUNS_SPEC` and `MODELS_SPEC` (buildkite pattern — fixed
      artifact structure, declared schema-as-code): every timestamp field
      `tz="UTC"`, `partition_by=("event_date",)`,
      `write_mode="overwrite_partition"`, primary keys
      `("invocation_id", "unique_id")` and `("unique_id", "generated_at")`,
      columns exactly as design.md decision 3 — verify with tests: both
      specs construct, and `DbtConnector(...).streams()` returns them
      unchanged.
- [ ] 1.3 Implement `DbtSettings` (`pydantic-settings`, prefix
      `BALT_DBT_`, field `target_path` default `target`) and the constructor
      `DbtConnector(*, target_path: str | None = None, ...)` with
      constructor-over-env-over-default precedence — verify with tests: env
      only, constructor overrides env, default used when neither is set.

## 2. Connector implementation

- [ ] 2.1 Implement artifact discovery per design.md decision 5: `rglob` for
      the exact standard filenames (`run_results.json`, `manifest.json`)
      under the resolved target path, files sorted by POSIX relative path;
      a non-existent target path raises naming `BALT_DBT_TARGET_PATH`, a
      stream with no matching artifact raises `FileNotFoundError` naming the
      artifact, the stream, and `BALT_DBT_TARGET_PATH` — verify with tests:
      default `target` used when unset, missing dir names the env var,
      missing artifact names stream and env var, multi-directory fixtures
      are discovered in path order.
- [ ] 2.2 Implement parsing and projection: stdlib `json.load` per artifact
      (malformed JSON → `ValueError` naming the file, chained to
      `JSONDecodeError`), `runs` rows from `metadata` + `results[]`
      (`completed_at` = last timing step, `started_at` = first), `models`
      rows from `nodes` filtered to `resource_type == "model"` with
      `materialized` read from `config.materialized` and epoch-seconds
      `created_at` converted via `datetime.fromtimestamp(v, UTC)` — verify
      with tests: non-model nodes excluded, ISO-8601 `Z` timestamps parse to
      tz-aware UTC, `created_at` epoch conversion, JSON `null` accepted for
      nullable columns.
- [ ] 2.3 Implement windowing, drift validation, and emission per design.md
      decision 4: half-open `[start, end)` on `completed_at`/`generated_at`
      only (never wall-clock), missing/NULL time field excluded, absent
      declared column raises naming stream/column with zero batches, rows
      ordered by (relative path, primary key, array index), then
      `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
      10,000 rows — verify with tests: boundary records kept/dropped,
      historical window unaffected by now, unknown stream name lists
      `runs`/`models`, batching at `_BATCH_ROWS=2` flushes multiple
      batches, ordering stable across reruns.
- [ ] 2.4 Write `tests/test_dbt_connector.py` with sanitized fixture
      artifacts written to `tmp_path` (no dbt installation, no network)
      covering the five required cases (populated window via
      `assert_connector_contract`, empty window yielding zero spec-exact
      batches, idempotent rerun of the same `ExtractWindow`, error handling
      for missing target path / missing artifact / malformed JSON, schema
      drift: added artifact field leaves the stream unchanged and a
      declared column missing from an in-window record raises with zero
      batches) plus window boundaries for both streams, non-model
      exclusion, and multi-artifact path ordering — verify
      `pytest tests/test_dbt_connector.py` passes.

## 3. Contract gate

- [ ] 3.1 Register a `_dbt_contract_case` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`: write one spec-exact
      `run_results.json` row (completed inside
      `[2026-01-01T00:00Z, 2026-01-01T01:00Z)`) and one spec-exact
      `manifest.json` model row (`generated_at` inside the same window)
      into a temp directory, then construct `DbtConnector(target_path=...)`
      pointing at it — verify the gate collects `DbtConnector` and its
      canonical-window contract passes.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/dbt/README.md` (no extra to install —
      stdlib + core deps only; `BALT_DBT_TARGET_PATH` with the `target`
      default; the two streams, their window fields and derived
      `event_date`; usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the README's
      usage snippet imports names that exist and names the env var
      implemented in task 1.3.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
