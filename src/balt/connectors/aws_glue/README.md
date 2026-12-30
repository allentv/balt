# AWS Glue connector

Extracts fixed-schema, window-bounded streams of AWS Glue **Data Catalog
metadata** — databases, tables, column schemas, and partitions — into Arrow
record batches, so governance, lineage, and catalog-audit pipelines can treat
the catalog like any other governed dataset in Iceberg, Delta, or flat files.
The scope is metadata only: the table data itself lives in S3 and is covered
by other connectors.

## Install

The SDK is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[aws-glue]"
```

## API reference and window mapping

Extraction reads exactly three catalog APIs, each followed across every
`NextToken` page:

- [`GetDatabases`](https://docs.aws.amazon.com/glue/latest/webapi/API_GetDatabases.html)
  → the `databases` stream
- [`GetTables`](https://docs.aws.amazon.com/glue/latest/webapi/API_GetTables.html)
  (once per in-scope database) → the `tables` stream and, flattened from the
  same responses, the `columns` stream
- [`GetPartitions`](https://docs.aws.amazon.com/glue/latest/webapi/API_GetPartitions.html)
  (once per table in every in-scope database) → the `partitions` stream

Window bounds derive solely from the `ExtractWindow` — never from the wall
clock — and are enforced client-side as the half-open interval `[start, end)`
on each stream's own catalog timestamp, regardless of how the API pages:

| Stream | Window column | Rationale |
| ------ | ------------- | --------- |
| `databases` | `create_time` | `Database` carries no update timestamp at all |
| `tables` | `update_time` | schema edits, relocations, and parameter changes bump it, so recent windows converge to the current catalog |
| `columns` | the owning table's `update_time` | a column change is a table change |
| `partitions` | `creation_time` | when the partition was added |

A row at exactly `start` is kept; a row at exactly `end` is dropped. Note
that `partitions` costs one `GetPartitions` call per table — bound the fan-out
with the `databases` scope on large catalogs.

## Read-only, metadata-only guarantee

The connector issues only `GetDatabases`, `GetTables`, and `GetPartitions`:
it never creates, updates, or deletes any catalog object, and it never reads
table data from S3 or anywhere else. Only metadata fields returned by the
catalog APIs are emitted.

## Configuration

Environment loading goes through `AWSGlueSettings` (a `pydantic-settings`
`BaseSettings` class) whose field descriptions name each variable, so
`AWSGlueSettings()` reads them directly. A constructor argument always wins
over the environment. Credentials are deliberately **not** a balt setting —
they resolve through the AWS SDK's standard credential chain (environment,
shared config/SSO, container/instance providers, assume-role); see the
[boto3 credentials guide](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html).

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_AWS_GLUE_REGION` | Region hosting the Glue endpoint; when unset, the AWS SDK's standard region chain is tried, and an unresolvable region raises an error naming this variable | Yes, unless the SDK chain resolves one | `region=` |
| `BALT_AWS_GLUE_CATALOG_ID` | Data Catalog id to extract; when unset, the account's own catalog | No | `catalog_id=` |
| `BALT_AWS_GLUE_DATABASES` | Comma-separated database names limiting the `tables`, `columns`, and `partitions` streams; when unset, every database is in scope — a scoped database that does not exist raises an error naming it | No | `databases=(...)` |

## Streams

Schemas are declared schema-as-code in `schemas.py` (module-level frozen
`StreamSpec` constants, `tz="UTC"` on every timestamp field) — never
introspected from the catalog. Each stream defaults to
`write_mode="overwrite_partition"` keyed on its own window column, so reruns
and backfills replay cleanly. Map-like catalog fields (`parameters`,
`partition_values`) are emitted as compact, key-sorted JSON.

- **`databases`** — `name`, `description`, `location_uri`, `parameters`,
  `catalog_id`, `create_time`.
- **`tables`** — `database_name`, `name`, `description`, `owner`,
  `parameters`, `table_type`, `location`, `create_time`, `update_time`,
  `last_access_time`, `last_analyzed_time`.
- **`columns`** — one row per column: `database_name`, `table_name`,
  `column_name`, `data_type`, `comment`, `ordinal`, `is_partition_key`
  (storage-descriptor columns by ordinal first, then partition keys),
  windowed on the owning table's `update_time`.
- **`partitions`** — `database_name`, `table_name`, `partition_values`,
  `location`, `parameters`, `creation_time`, `last_access_time`,
  `last_analyzed_time`.

Projection follows the declared schema exactly: response fields that are not
declared are dropped, and a declared field missing from every row of a
successful extraction raises before any batch is emitted (a field absent from
only some rows emits `NULL`). `last_access_time`/`last_analyzed_time` are
documented by AWS as unreliable and are exposed only as nullable
informational columns, never used for windowing.

## Usage

```python
from datetime import UTC, datetime

from balt.contracts import ExtractWindow
from balt.connectors.aws_glue import AWSGlueConnector

connector = AWSGlueConnector(
    region="us-east-1",                      # or BALT_AWS_GLUE_REGION
    databases=("analytics", "staging"),      # or BALT_AWS_GLUE_DATABASES
)
batches = connector.extract(
    "tables",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="update_time",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `schemas.py` — fixed `pa.Schema`/`StreamSpec` declarations
- `connector.py` — implementation (settings, lazy boto3, read-only flows,
  pagination, drift validation, deterministic ordering)
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_aws_glue_connector.py`.
