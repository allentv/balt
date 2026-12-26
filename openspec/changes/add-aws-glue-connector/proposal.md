# Proposal

## Why

Teams running AWS Glue want their Data Catalog — databases, tables, column
schemas, partitions — mirrored into the lakehouse as queryable Arrow rows,
so governance, lineage, and catalog-audit pipelines can treat catalog
metadata like any other governed dataset. balt has no Glue source today, and
the scope here is explicitly the *metadata* catalog: the table data itself
lives in S3 and is covered by other connectors.

## What Changes

- Add an `aws_glue` source connector that extracts window-bounded,
  fixed-schema metadata streams from the Glue Data Catalog — four streams:
  `databases`, `tables`, `columns`, and `partitions` — using only read APIs
  (`GetDatabases`, `GetTables`, `GetPartitions`); the connector never reads
  table data from S3 and never creates, updates, or deletes catalog objects.
- Fixed module-level `StreamSpec` constants in the connector's
  `schemas.py` (the postgres house pattern): Glue's API shapes are stable
  and identical across accounts, so schemas are declared schema-as-code and
  validated by `StreamSpec` at construction.
- Per-stream window mapping on catalog timestamps, all derived solely from
  `ExtractWindow` (half-open `[start, end)`, never wall clock):
  `databases` on `create_time`, `tables` on `update_time` (table-definition
  change, so edits propagate), `columns` on the owning table's
  `update_time`, and `partitions` on `creation_time` — each stream defaults
  to `write_mode="overwrite_partition"` keyed on its window column.
- Optional scoping: constructor `catalog_id`/`databases` arguments with
  `BALT_AWS_GLUE_CATALOG_ID`/`BALT_AWS_GLUE_REGION` environment fallbacks;
  unset values defer to the AWS SDK's standard region/credential chain — no
  balt credential variables.
- The `boto3` SDK behind a lazy optional extra (`aws-glue =
  ["boto3>=1.44"]`, added to `all` and `dev` in `pyproject.toml`), with
  missing-extra errors naming `balt-etl[aws-glue]`; a hand-rolled stdlib
  SigV4 signer was considered and rejected (recorded in design.md).
- `tests/test_aws_glue_connector.py` covering the five mandated cases plus
  pagination, the partition fan-out, per-stream window columns, and
  read-only API usage against a faked Glue client, plus an
  `_aws_glue_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/aws-glue` — window-bounded extraction of Glue Data Catalog
  metadata as fixed streams: the four streams and their window columns,
  pagination, read-only/metadata-only guarantees, configuration and scoping,
  zero-row windows, deterministic reruns, SDK failure translation, and
  schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the optional `aws-glue` extra (and its `all`/`dev` references) to
  `pyproject.toml` and the connector package itself.
- **Files:** new `src/balt/connectors/aws_glue/` (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_aws_glue_connector.py`, an `_aws_glue_contract_case` factory
  in `tests/test_connector_contract_gate.py`, and the `aws-glue` extra in
  `pyproject.toml`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  `boto3` enters only as the optional `aws-glue` extra.
