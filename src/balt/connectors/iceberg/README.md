# Iceberg connector

Extracts fixed-schema, window-bounded streams from Iceberg tables into
Arrow record batches, so lakehouse data can be restated or fanned out
through balt pipelines. Works against any Iceberg catalog: REST catalogs
(Amazon S3 Tables, AWS Glue, Lakekeeper, Apache Polaris) and SQL catalogs.

## Install

The engine is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[iceberg]"
```

## Configuration

- Constructor: `IcebergConnector(catalog_name=..., catalog_config=...,
  streams=(...))`
- Catalog name: constructor argument, else `BALT_ICEBERG_CATALOG`; missing
  both raises `ValueError` naming the variable.
- Catalog properties: the `catalog_config` dict (`{"type": "rest", "uri":
  ..., ...}`), matching the writer's config-as-data pattern. With no dict,
  pyiceberg's own `PYICEBERG_CATALOG__<NAME>__<KEY>` environment
  variables apply. Credentials are never passed through balt — REST
  tokens, `AWS_*`, and `GOOGLE_APPLICATION_CREDENTIALS` integrations flow
  through pyiceberg's mechanisms (see `ARCHITECTURE.md` for S3 Tables).

## Streams

Streams are declared by the caller, never introspected: each
`IcebergStream(spec, table, time_column)` binds one fixed `StreamSpec` to
one table identifier (`table` or `namespace.table`, parts matching
`[A-Za-z_][A-Za-z0-9_]*`) and one timestamp column.

The scan projects exactly the columns in `spec.schema` (never `*`) and
filters the window column with a half-open `[start, end)` Iceberg
expression. Declared columns are verified against the table's Iceberg
schema *before* scanning — a dropped or renamed column raises immediately
with zero batches. `time_column` must be a timestamp-typed Iceberg column.

Rows are normalized to the declared schema, UTC-anchored (Iceberg stores
UTC wall time even on timezone-less `timestamp` columns), and sorted by
`spec.primary_key` (falling back to the time column) so reruns against an
unchanged snapshot produce identical batches.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.iceberg import IcebergConnector, IcebergStream

connector = IcebergConnector(
    "s3tables",
    {"type": "rest", "uri": "https://s3tables.<region>.amazonaws.com/iceberg"},
    streams=(
        IcebergStream(spec=spec, table="analytics.events", time_column="event_ts"),
    ),
)
batches = connector.extract(
    "events",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, filter/projection
  composition, normalization, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/iceberg/spec.md`;
unit tests live in `tests/test_iceberg_connector.py`.
