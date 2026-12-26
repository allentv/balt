# BigQuery connector

Extracts fixed-schema, window-bounded streams from Google BigQuery tables
into Arrow record batches, so balt pipelines can load query results into
Iceberg, Delta, or flat files.

## Install

The client SDK is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[bigquery]"
```

## Configuration

- Constructor: `BigQueryConnector(project=..., location=..., streams=(...))`
- Environment: `BALT_BIGQUERY_PROJECT` (default project for queries) and
  `BALT_BIGQUERY_LOCATION` (job region, e.g. `US`, `europe-west1`); a
  constructor value overrides the environment.
- Credentials: Application Default Credentials — set
  `GOOGLE_APPLICATION_CREDENTIALS` to a service-account key file, use
  `gcloud auth application-default login`, or run on a GCP service with
  attached credentials. Credentials are never passed through balt.

## Streams

Streams are declared by the caller, never introspected: each
`BigQueryStream(spec, table, time_column)` binds one fixed `StreamSpec` to
one source table and one timestamp column. `table` is `dataset.table`
(resolved against the configured project) or `project.dataset.table` to
override the project per stream; each part must match
`[A-Za-z_][A-Za-z0-9_]*`.

The query selects exactly the columns in `spec.schema` (never `SELECT *`),
binds the window as TIMESTAMP query parameters over the half-open interval
`[start, end)`, and orders by `spec.primary_key` (falling back to the time
column) for deterministic reruns. The query cache is disabled so every run
reads the source.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.bigquery import BigQueryConnector, BigQueryStream

connector = BigQueryConnector(
    streams=(
        BigQueryStream(spec=spec, table="analytics.events", time_column="event_ts"),
    )
)
batches = connector.extract(
    "events",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

Note: comparing a `DATE` partition column against the TIMESTAMP window
parameters is fine — BigQuery coerces `DATE` to `TIMESTAMP` for the
comparison.

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (settings, query composition, batching,
  error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/bigquery/spec.md`;
unit tests live in `tests/test_bigquery_connector.py`.
