# dbt connector

Extract dbt's pipeline metadata into your warehouse or object store by reading
the fixed-schema JSON artifacts dbt already writes on every invocation — no
dbt installation, no service credentials, no network calls, and no extra
dependency to install. `DbtConnector` walks a project's target directory,
projects `run_results.json` and `manifest.json` onto two declared streams
(`runs`, `models`), and windows them half-open on verified artifact
timestamps.

## Artifacts and window mapping

The connector discovers every artifact with the standard name at or beneath
the configured target path (`pathlib.rglob`, ordered by relative POSIX path),
so a plain `target/` directory yields one file per stream and archived
per-run subdirectories yield many. Only `run_results.json` and
`manifest.json` are ever read; `catalog.json`, compiled SQL, and everything
else in the tree is ignored.

| Stream  | Artifact          | Window field                              | Inclusion rule                          |
| ------- | ----------------- | ----------------------------------------- | --------------------------------------- |
| `runs`  | `run_results.json` | `completed_at` of the last `timing` step | `start <= completed_at < end` (half-open) |
| `models` | `manifest.json`   | `metadata.generated_at`                   | `start <= generated_at < end` (half-open) |

Bounds derive solely from `ExtractWindow.start`/`end` — never the wall clock —
and are re-checked client-side per record after parsing (naive timestamps are
interpreted as UTC, `Z` strings normalized to UTC). A record whose time value
is missing or NULL is excluded from every window, exactly as a SQL range
predicate would exclude a NULL time column. All artifacts are parsed,
windowed, and drift-validated before the first batch exists, so an error
never emits a partial stream.

## Artifact reference

- dbt artifacts overview: https://docs.getdbt.com/reference/artifacts/dbt-artifacts
- `run_results.json` (schema v6): https://docs.getdbt.com/reference/artifacts/run-results-json
- `manifest.json` (schema v12): https://docs.getdbt.com/reference/artifacts/manifest-json

## Configuration

There is no authentication: the connector's only I/O is the filesystem,
using the standard library (`json`, `pathlib`) plus pyarrow. The target
directory comes from the constructor's `target_path` argument, falling back
to the `BALT_DBT_TARGET_PATH` environment variable, then to the documented
dbt default directory `target` (resolved against the working directory).
Configuration errors — a target path that does not exist, or a stream whose
artifact file is absent — name the environment variable.

## Environment variables

Environment loading goes through `DbtSettings` (a `pydantic-settings`
`BaseSettings` class) whose field description names the variable, so
`DbtSettings()` reads it directly. An explicit constructor argument always
wins over the environment.

| Variable             | Purpose                                             | Required                | Constructor override |
| -------------------- | --------------------------------------------------- | ----------------------- | -------------------- |
| `BALT_DBT_TARGET_PATH` | Directory searched recursively for dbt artifacts   | No (default: `target`)  | `target_path`        |

## Streams

### `runs`

One row per `results[]` entry of every `run_results.json` beneath the target
path. Columns dbt always populates are declared `nullable=False`, so a NULL
or absent declared column raises naming the stream and column with zero
batches emitted (never silently NULL-filled); source fields not declared are
dropped.

| Column           | Type                    | Source field                                  |
| ---------------- | ----------------------- | --------------------------------------------- |
| `invocation_id`  | `string`                | `metadata.invocation_id`                      |
| `unique_id`      | `string`                | `unique_id`                                   |
| `status`         | `string`                | `status`                                      |
| `thread_id`      | `string`                | `thread_id`                                   |
| `execution_time` | `float64`               | `execution_time`                              |
| `started_at`     | `timestamp[us, tz=UTC]` | first `timing[]` step's `started_at` (nullable) |
| `completed_at`   | `timestamp[us, tz=UTC]` | last `timing[]` step's `completed_at` (window field) |
| `message`        | `string`                | `message` (nullable)                          |
| `failures`       | `int64`                 | `failures` (nullable)                         |
| `compiled`       | `bool`                  | `compiled` (nullable)                         |
| `relation_name`  | `string`                | `relation_name` (nullable)                    |
| `dbt_version`    | `string`                | `metadata.dbt_version`                        |
| `generated_at`   | `timestamp[us, tz=UTC]` | `metadata.generated_at`                       |
| `event_date`     | `date32`                | derived: UTC date of `completed_at`           |

### `models`

One row per manifest node with `resource_type == "model"` — tests, seeds,
snapshots, and every other node kind are excluded. Because all model rows of
one manifest share the artifact's generation timestamp, a window selects
whole manifest generations (all-in or all-out per file).

| Column              | Type                    | Source field                          |
| ------------------- | ----------------------- | ------------------------------------- |
| `unique_id`         | `string`                | `unique_id`                           |
| `name`              | `string`                | `name`                                |
| `package_name`      | `string`                | `package_name`                        |
| `database`          | `string`                | `database` (nullable)                 |
| `schema`            | `string`                | `schema`                              |
| `alias`             | `string`                | `alias`                               |
| `path`              | `string`                | `path`                                |
| `original_file_path`| `string`                | `original_file_path`                  |
| `materialized`      | `string`                | `config.materialized`                 |
| `created_at`        | `timestamp[us, tz=UTC]` | `created_at` (epoch seconds → UTC)    |
| `generated_at`      | `timestamp[us, tz=UTC]` | `metadata.generated_at` (window field) |
| `event_date`        | `date32`                | derived: UTC date of `generated_at`   |

Load shape for both streams: `write_mode="overwrite_partition"` keyed on
`partition_by=("event_date",)`, so callers pass
`ExtractWindow(partition_column="event_date")` and re-extraction overwrites
exactly the touched partitions. Rows are ordered by primary key within each
artifact (`invocation_id`, `unique_id` for `runs`; `unique_id`,
`generated_at` for `models`) after artifact path order, so reruns against
unchanged files emit byte-identical batches.

## Usage

```python
from datetime import datetime, timezone

from balt import ExtractWindow
from balt.connectors.dbt import DbtConnector

connector = DbtConnector(target_path="path/to/dbt/target")  # or BALT_DBT_TARGET_PATH
batches = connector.extract(
    "runs",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="event_date",
    ),
)
for batch in batches:
    print(batch.num_rows)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (config resolution, artifact discovery,
  windowing, drift validation, batching)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_dbt_connector.py`.
