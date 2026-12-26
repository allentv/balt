# Proposal

## Why

dbt teams want their pipeline and transformation metadata — run outcomes and
model definitions — loaded alongside their business data, but balt has no dbt
source: every dbt project already writes fixed-schema JSON artifacts
(`run_results.json`, `manifest.json`) into its `target/` directory on every
invocation, so balt can extract window-bounded record streams from files that
already exist, with no service credentials and no new dependency.

## What Changes

- New connector package `src/balt/connectors/dbt/` with the standard layout:
  `__init__.py` re-exporting `DbtConnector`, `connector.py`, `schemas.py`
  (module-level frozen `StreamSpec` constants — the buildkite pattern, because
  dbt artifacts have fixed JSON structure), `README.md`, `CHANGELOG.md`.
- `DbtConnector(*, target_path: str | None = None)` implements the structural
  Connector protocol with two fixed streams read from local dbt artifacts:
  - `runs` — one row per node execution from every `run_results.json` beneath
    the target path, windowed half-open `[start, end)` on the execution's
    `completed_at` (last `timing` step), with `status`, `execution_time`,
    `message`, `failures`, `dbt_version`, artifact `generated_at`, and a
    derived `event_date` partition column.
  - `models` — one row per `resource_type == "model"` node from every
    `manifest.json` beneath the target path, windowed on the manifest's
    `metadata.generated_at`, projecting `unique_id`, `name`, `package_name`,
    `database`, `schema`, `alias`, `path`, `original_file_path`,
    `materialized`, `created_at`, and a derived `event_date`.
- Reading is stdlib (`json`, `pathlib`) plus pyarrow — the connector is
  **dependency-free**: no optional extra, no dbt or dbt Cloud SDK, nothing new
  in `pyproject.toml` (duckdb is never touched; AGENTS.md).
- Configuration via `BALT_DBT_TARGET_PATH` (default `target`) with a
  constructor `target_path` override; config errors name the environment
  variable.
- Deterministic output: artifact files sorted by relative path, rows ordered
  by primary key within each artifact (`invocation_id` + `unique_id` for
  `runs`, `unique_id` per manifest snapshot for `models`), fixed 10,000-row
  batches.
- Unit tests in `tests/test_dbt_connector.py` using
  `assert_connector_contract` against sanitized artifact fixtures written to a
  temp directory (no dbt installation, no live service), covering the five
  required cases plus multi-artifact ordering, resource-type filtering, and
  time-conversion boundaries, plus a `DbtConnector` factory registered in the
  contract gate.

## Capabilities

### New Capabilities

- `connectors/dbt` — window-bounded extraction from local dbt artifacts:
  window semantics on artifact timestamps, fixed projection of `runs` and
  `models`, configuration, zero-row streams, deterministic reruns, artifact
  failure translation, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and stream-schema-projection
  rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract (window semantics, projection, and
  failure obligations are reused, not modified).
- **Package version in pyproject.toml: not affected.** Version bumps happen
  through the release workflow, and this change adds no dependency at all —
  core stays `pyarrow` + `pydantic-settings`, so `pyproject.toml` itself is
  untouched (no optional extra is needed for a stdlib file reader).
- **Files:** new `src/balt/connectors/dbt/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_dbt_connector.py`, and the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`.
