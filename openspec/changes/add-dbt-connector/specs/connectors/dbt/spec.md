# connectors/dbt Delta Spec

## Purpose

Extract fixed-schema, window-bounded record streams (`runs`, `models`) from
the JSON artifacts dbt writes to a project's `target/` directory, so balt
pipelines can load dbt run history and model metadata into Iceberg, Delta, or
flat files under the same projection, window, and failure obligations as the
other connectors.

## ADDED Requirements

### Requirement: Window bounds drive every extraction

The connector SHALL derive extraction bounds solely from the `ExtractWindow`
argument and select records whose declared time value falls in the half-open
interval `[start, end)`. The connector MUST NOT read wall-clock time when
deriving window bounds.

#### Scenario: Half-open window filtering

- **WHEN** extracting `runs` with window `[10:00, 12:00)` against executions completed at 09:59, 10:00, 11:59, and 12:00
- **THEN** only the 10:00 and 11:59 executions are emitted

#### Scenario: Boundary records are decided by the timestamp value

- **WHEN** a record's timestamp equals the window start or the window end
- **THEN** the record at the start is emitted and the record at the end is not

#### Scenario: Historical window is independent of the current time

- **WHEN** extracting a window entirely in the past on a later day
- **THEN** the result contains exactly the records inside that historical window

### Requirement: Each stream windows on a declared artifact timestamp

The `runs` stream SHALL window on the execution's `completed_at` (the
`completed_at` of the last `timing` step of a result) and the `models`
stream SHALL window on the artifact's `metadata.generated_at`. Both values
SHALL be normalized to tz-aware UTC, and a record whose time value is
missing or NULL SHALL be excluded from every window, exactly as a NULL time
column would be excluded by a SQL range predicate.

#### Scenario: Result lacking completion timing is excluded

- **WHEN** a `run_results.json` entry has no timing step with a `completed_at` value
- **THEN** the entry is skipped and no batch contains it

#### Scenario: Manifest generation time selects model rows

- **WHEN** extracting `models` against a manifest generated outside the window
- **THEN** none of that manifest's model rows are emitted

### Requirement: Fixed streams are projected onto declared schemas

Each stream SHALL have a fixed, module-level declared schema: `runs` projects
the node-execution fields of `run_results.json` entries plus artifact
`dbt_version`/`generated_at` and a derived `event_date`; `models` projects
manifest nodes with `resource_type == "model"` only. Source fields not
declared MUST NOT appear in the output, and a declared column absent from any
in-window record SHALL raise an error identifying the stream and the column
before any batch is emitted.

#### Scenario: Source gained fields leave the stream unchanged

- **WHEN** an artifact entry carries fields not present in the declared schema
- **THEN** emitted batches carry only the declared fields

#### Scenario: Non-model manifest nodes are excluded

- **WHEN** a manifest contains tests, seeds, sources, and macros alongside models
- **THEN** only `resource_type == "model"` nodes appear in the `models` stream

#### Scenario: Declared column missing raises with zero batches

- **WHEN** a declared column (other than the time field) is absent from an in-window record
- **THEN** extraction raises naming the stream and the column and zero batches are emitted

#### Scenario: Unknown stream name

- **WHEN** extract is called with a stream name other than `runs` or `models`
- **THEN** the connector raises an error listing the declared stream names

### Requirement: Artifact files are discovered beneath the target path

The connector SHALL read every artifact file with the standard name
(`run_results.json` for `runs`, `manifest.json` for `models`) at or beneath
the configured target path. Multiple artifacts, such as archived per-run
subdirectories, SHALL all be read, ordered by their relative path.

#### Scenario: Multiple artifacts are read in path order

- **WHEN** the target path contains several archived `run_results.json` files in subdirectories
- **THEN** their rows are emitted ordered by relative artifact path, then primary key

#### Scenario: Standard artifact names only

- **WHEN** the target path contains other files such as `catalog.json` or compiled SQL
- **THEN** those files are never read as `runs` or `models` artifacts

### Requirement: Re-extraction of unchanged artifacts is deterministic

Rows SHALL be ordered by the stream's primary key within each artifact
(`invocation_id` then `unique_id` for `runs`; `unique_id` for `models`), so
repeated extraction of unchanged artifacts produces byte-identical batches in
the same order.

#### Scenario: Idempotent rerun

- **WHEN** the same window is extracted twice against unchanged artifact files
- **THEN** both runs emit the same batches in the same order

### Requirement: Configuration comes from an argument or environment

The target directory SHALL come from a constructor `target_path` argument or
the `BALT_DBT_TARGET_PATH` environment variable, defaulting to `target` when
neither is provided. Configuration errors — including a target path that does
not exist or a stream whose artifact file is absent — SHALL name the
environment variable.

#### Scenario: Target path provided via environment

- **WHEN** the connector is constructed without a target path and `BALT_DBT_TARGET_PATH` is set
- **THEN** extraction reads artifacts beneath that directory

#### Scenario: Constructor overrides environment

- **WHEN** a target path is passed to the constructor while `BALT_DBT_TARGET_PATH` is also set
- **THEN** the constructor path is used

#### Scenario: Invalid configuration names the environment variable

- **WHEN** the resolved target path does not exist
- **THEN** the raised error names `BALT_DBT_TARGET_PATH`

### Requirement: Zero-row windows yield a valid empty stream

When the window matches no records, extraction SHALL complete successfully
and the result SHALL be a stream whose schema equals `StreamSpec.schema` with
zero record batches.

#### Scenario: Empty window

- **WHEN** extracting a window containing no matching artifact records
- **THEN** the extract completes without error and yields zero batches with the declared schema

### Requirement: Artifact read failures raise actionable errors

A target path whose artifacts cannot be read for a declared stream SHALL
raise an error naming the missing artifact file and the stream. JSON decode
failures SHALL name the offending file. Errors SHALL preserve the underlying
failure where an exception is wrapped for diagnosis.

#### Scenario: Artifact file missing

- **WHEN** the target path exists but contains no `run_results.json` for the `runs` stream
- **THEN** extraction raises an error naming `run_results.json`, the stream, and `BALT_DBT_TARGET_PATH`

#### Scenario: Malformed artifact raises

- **WHEN** an artifact file under the target path is not valid JSON
- **THEN** extraction raises naming the file and emits zero batches
