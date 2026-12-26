# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `buildkite`
exemplar establishes the fixed-schema pattern: module-level frozen
`StreamSpec` constants in `schemas.py`, windowed rows projected onto exactly
the declared columns, deterministic ordering, `overwrite_partition` keyed on a
derived `event_date`. The `google_play_console` connector establishes parsing
sanitized JSON payloads with pyarrow batches in tests. This connector applies
both to dbt's JSON artifacts.

Verified dbt facts (official sources):

- **Artifacts live in `target/`.** "By default, artifacts are written to the
  `/target` directory of your dbt project", reconfigurable with the
  `target-path` flag; every artifact carries a `metadata` block with
  `dbt_version`, `dbt_schema_version`, `generated_at` ("Timestamp in UTC when
  this artifact was produced"), `invocation_id`, and `env`
  (https://docs.getdbt.com/reference/artifacts/dbt-artifacts and
  https://docs.getdbt.com/reference/global-configs/json-artifacts).
- **`run_results.json`, current schema v6**
  (https://docs.getdbt.com/reference/artifacts/run-results-json,
  https://schemas.getdbt.com/dbt/run-results/v6.json): top-level `metadata`,
  `args`, `elapsed_time`, and `results[]`. Each result (`RunResultOutput`)
  has `unique_id`, `status` (string enum), `thread_id`, `execution_time`
  (number), `timing[]` (`TimingInfo`: `name`, `started_at`, `completed_at`,
  both nullable strings), `message` (nullable string), `failures` (nullable
  integer), `compiled` (nullable boolean), `relation_name` (nullable string),
  and `adapter_response` (object). Produced by `run`, `build`, `test`,
  `compile`, `docs generate`, `seed`, `snapshot`, `retry`, and related
  commands.
- **`manifest.json`, current schema v12** (dbt v1.9–v2.0,
  https://docs.getdbt.com/reference/artifacts/manifest-json,
  https://schemas.getdbt.com/dbt/manifest/v12.json): top-level `metadata`
  plus a `nodes` dictionary keyed by `unique_id`. Every node requires
  `database`, `schema`, `name`, `resource_type`, `package_name`, `path`,
  `original_file_path`, `unique_id`, `fqn`, `alias`, `checksum`; `database`
  is nullable, `resource_type` is a constant per node kind, `created_at` is a
  **number (epoch seconds)**, and `config.materialized` is a string.
- **Rejected alternative — dbt Cloud API.** Verified to exist and be
  usable: `GET /api/v2/accounts/{account_id}/runs/` (OpenAPI `operationId:
  List Runs`, `limit`/`offset`, `created_at__range`/`finished_at__range`
  filters — https://github.com/dbt-labs/dbt-cloud-openapi-spec), artifact
  download via `GET /api/v2/accounts/{id}/runs/{id}/artifacts/{path}`, and
  `GET /api/v4/accounts/{account_id}/runs` mapped from `dbt-cloud run list`
  (coverage matrix in https://pypi.org/project/dbt-cloud-cli/), authenticated
  with a service token through `Authorization: Token <token>`
  (https://docs.getdbt.com/dbt-cloud/api-v2). The API returns *metadata about
  runs*, but the per-node execution detail this connector projects is only in
  the artifacts themselves — the same files dbt already writes locally.

Because the artifacts are fixed-schema JSON on local disk, the connector
reads them with stdlib `json`/`pathlib` plus pyarrow: no dbt package import,
no HTTP, no optional extra, no transport seam.

## Goals / Non-Goals

**Goals:**

- A `DbtConnector` with `name = "dbt"` exposing two fixed streams — `runs`
  (from `run_results.json`) and `models` (from `manifest.json`) — with
  frozen `StreamSpec` constants in `schemas.py` (buildkite pattern: the
  files have fixed structure, so schemas are declared, never inferred).
- Half-open UTC windows on verified artifact timestamps (`completed_at` for
  `runs`, `metadata.generated_at` for `models`), deterministic output, and
  the zero-batch schema-drift guarantee.
- Zero new dependencies: stdlib + pyarrow + pydantic-settings only; tests run
  against sanitized fixture artifacts with no dbt installation and no
  network.

**Non-Goals:**

- No dbt Cloud/API access, no service tokens, no HTTP transport in this
  connector (see Decisions 1 and 8).
- No `catalog.json` stream: the catalog is produced only by
  `dbt docs generate` (https://docs.getdbt.com/reference/artifacts/catalog-json)
  and duplicates warehouse table/column statistics already reachable through
  the warehouse connectors.
- No invocation of the `dbt` CLI, no project parsing, no schema
  introspection — the connector only reads artifacts as files.
- No duckdb anywhere (AGENTS.md), no shared base class or helpers with any
  other connector — the protocol is structural (Decision 9).

## Decisions

1. **Local artifacts over the dbt Cloud API.** Both options were verified;
   the artifacts win on every house axis: (a) they are dependency-free
   (stdlib `json` + `pathlib` + pyarrow) versus an API connector that would
   need credentials (`BALT_DBT_API_TOKEN`), a stdlib transport seam,
   pagination, and rate-limit handling for the *same* per-node detail — the
   run-list endpoints return run/job metadata, while `results[]` detail
   lives in `run_results.json`, downloadable only per-run through the API;
   (b) artifacts are produced by every dbt invocation regardless of
   CLI-versus-platform, so the connector serves both populations; (c) no
   secrets means no config-error surface beyond a directory path. The Cloud
   API remains a plausible later connector, not a mode of this one.
2. **Package layout follows the buildkite pattern.**
   `src/balt/connectors/dbt/` with `__init__.py` re-exporting only
   `DbtConnector`, plus `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. `schemas.py` declares `RUNS_SCHEMA`/`RUNS_SPEC` and
   `MODELS_SCHEMA`/`MODELS_SPEC` as module-level frozen `StreamSpec`
   constants — fixed artifact structure justifies declared schema-as-code
   (AGENTS.md "Schema Definition"), exactly like postgres/buildkite.
   Both streams use `write_mode="overwrite_partition"` with
   `partition_by=("event_date",)` so reruns and backfills are idempotent
   without equality deletes; `primary_key` documents identity
   (`("invocation_id", "unique_id")` for `runs`, `("unique_id",
   "generated_at")` for `models`, since archived manifests of different
   generations may share a `unique_id`).
3. **Declared streams and columns.**
   `runs` (one row per `results[]` entry): `invocation_id`, `unique_id`,
   `status`, `thread_id`, `execution_time` (float64), `started_at` (first
   timing step), `completed_at` (last timing step, the window field),
   `message`, `failures`, `compiled`, `relation_name`, `dbt_version`,
   `generated_at`, `event_date` (UTC date of `completed_at`).
   `models` (one row per manifest node with `resource_type == "model"`):
   `unique_id`, `name`, `package_name`, `database`, `schema`, `alias`,
   `path`, `original_file_path`, `materialized` (from `config.materialized`),
   `created_at` (epoch seconds → UTC timestamp), `generated_at` (the
   artifact's `metadata.generated_at`, the window field), `event_date` (UTC
   date of `generated_at`). Every `pa.field` timestamp uses `tz="UTC"`;
   nullable-by-schema fields (`database`, `message`, `failures`, `compiled`,
   `relation_name`, `started_at`) accept JSON `null`; a *absent* declared
   key raises per Decision 4.
4. **Window placement and drift validation are decided before emission.**
   Phase 1 discovers and parses every artifact file; phase 2 converts each
   record's time field (`fromisoformat` on the ISO-8601 `Z` strings, naive
   interpreted as UTC, tz-aware normalized to UTC;
   `datetime.fromtimestamp(v, UTC)` for the numeric `created_at`), applies
   the half-open `start <= t < end` test, and excludes records with a
   missing/NULL time field (SQL NULL semantics); phase 3 validates that every
   in-window record carries all declared columns — absent key or NULL both
   raise `ValueError` naming stream and column, before any batch (the valkey/
   neo4j zero-batch guarantee); phase 4 emits `pa.RecordBatch.from_pylist`
   slices of `_BATCH_ROWS = 10_000`. Unknown stream names raise listing
   `runs` and `models`. No wall-clock time is read anywhere in `extract()`.
5. **Discovery and deterministic ordering.** The configured target path is
   walked with `pathlib` `rglob` for the exact standard filenames —
   `run_results.json` for `runs`, `manifest.json` for `models` — so a plain
   `target/` yields one file and archived per-run subdirectories yield many.
   Files are sorted by their POSIX relative path; rows within a file are
   sorted by primary key with the original array index as a stable
   tie-breaker. The total order (relative artifact path, primary key, index)
   makes reruns against unchanged files byte-identical; `overwrite_partition`
   reconciles changed files on retry.
6. **Configuration: `DbtSettings` (`pydantic-settings`) + constructor
   override.** `target_path` constructor argument → `BALT_DBT_TARGET_PATH` →
   default `target` (the documented default directory, resolved relative to
   the working directory). A target path that does not exist is a config
   error, so its message names `BALT_DBT_TARGET_PATH`. A missing artifact
   file for a declared stream raises `FileNotFoundError` naming the artifact,
   the stream, and `BALT_DBT_TARGET_PATH` (distinguishing wrong config from a
   genuinely empty window). A JSON decode failure raises `ValueError` naming
   the file, chained to `json.JSONDecodeError`. There is no connection or
   subprocess here, so there is no `ConnectionError` translation layer to
   add.
7. **No optional extra, no `pyproject.toml` change.** ADR 0003 governs
   *SDK* connectors; reading files needs no SDK, so importing nothing beyond
   the core dependencies is strictly better: nothing to lazy-import, no
   `ImportError` to raise, nothing to declare. Cloud SDKs and duckdb stay out
   of `src/balt/__init__.py`, `contracts.py`, and `testing.py` by
   construction — this connector adds imports only inside its own package.
8. **The transport seam stays out.** Other connectors inject a `transport`
   callable because they speak HTTP; this connector's only I/O is the
   filesystem, and tests exercise it by writing sanitized fixture JSON into
   a temp directory — the same seam style (fake the boundary), one level
   down. No `urllib`, no timeouts, no status codes to translate.
9. **Independent duplication, house precedent.** No cross-imports with any
   other connector package and no shared "artifact reader" helper —
   postgres/redshift and valkey/redis show independent duplication is
   preferred over coupling behind the structural protocol.
10. **Tests and contract gate.** `tests/test_dbt_connector.py` writes
    sanitized fixtures (a `run_results.json` with boundary-timestamped
    results, a `manifest.json` with model + test + seed nodes) under
    `tmp_path` and covers the five mandated cases plus: both streams'
    window boundaries, non-model node exclusion, multi-artifact path
    ordering, epoch `created_at` conversion, constructor-vs-env precedence,
    missing artifact / malformed JSON errors, and batching at
    `_BATCH_ROWS=2`. The contract gate registers a `_dbt_contract_case`
    factory that writes one spec-exact row inside the canonical window
    `[2026-01-01T00:00Z, 2026-01-01T01:00Z)` into both artifacts under a
    temp directory and points the connector at it.

## Risks / Trade-offs

- **Full-file parsing in memory**: `manifest.json` can reach tens of MB for
  large projects. Accepted: bounded by artifact size (dbt itself materializes
  the manifest), same trade-off as the hubspot dedupe pass, and phase-order
  validation requires the whole window anyway.
- **Artifact schema versions drift** (run-results v6, manifest v12 today;
  dbt versions artifacts in minor releases). The connector reads only the
  verified fields and fails loudly — an absent declared column raises naming
  stream/column with zero batches rather than silently NULL-filling — so
  drift surfaces as a test-visible error, not corruption. Supporting a future
  column is a schema edit, not a redesign.
- **`models` windows on `generated_at` are snapshot-scoped**: all model rows
  of one manifest share the artifact timestamp, so a window selects whole
  manifest generations (all-in or all-out per file). This is correct for a
  slowly-changing project-metadata snapshot; per-model change tracking would
  need a different time field and is out of scope.
- **Recursive discovery** scans the whole target tree (including `compiled/`,
  `run/`): limited to exact standard filenames and cheap relative to dbt's
  own output sizes; callers with huge trees can point `target_path` at the
  directory holding the artifacts.
- **No live dbt invocation in tests**: same seam as every other connector —
  sanitized fixtures plus the contract gate are the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory and archives the change. A dbt Cloud API connector,
if ever wanted, would be a separate capability with its own credentials.
