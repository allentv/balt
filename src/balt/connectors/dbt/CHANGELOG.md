# Changelog — dbt connector

Notable changes to `balt.connectors.dbt`, newest first.

## [Unreleased]

### Added

- Initial implementation: `DbtConnector(name="dbt")` extracting the
  fixed-schema `runs` stream (one row per `results[]` entry of every
  `run_results.json` beneath the target path, windowed half-open on the last
  timing step's `completed_at`) and `models` stream (one row per
  `resource_type == "model"` manifest node, windowed on
  `metadata.generated_at`), discovered recursively under
  `BALT_DBT_TARGET_PATH` (constructor `target_path` override, default
  `target`), with deterministic artifact/row ordering, `event_date`-keyed
  `overwrite_partition` writes, and zero-batch schema-drift validation.
  Reads artifacts with stdlib `json`/`pathlib` plus pyarrow — no extra
  dependency, no dbt package, no HTTP.
