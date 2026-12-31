# Google Cloud Storage connector

Extracts fixed-schema, window-bounded record streams from datasets (Parquet,
JSONL, CSV) living in a Google Cloud Storage bucket into Arrow record batches,
so balt pipelines can load object-store data into Iceberg, Delta, or flat
files.

## Install

The client is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[google-cloud-storage]"
```

## Configuration

- Constructor: `GoogleCloudStorageConnector(bucket=..., prefix=..., project=...,
  credentials_path=..., streams=(...))`
- Environment:

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_GCS_BUCKET` | Bucket to list and read | Yes, unless `bucket=` is passed | `bucket` |
| `BALT_GCS_PREFIX` | Base prefix every stream prefix is composed under | No (default `""`) | `prefix` |
| `BALT_GCS_PROJECT` | Quota/billing project for the storage client | No | `project` |
| `BALT_GCS_CREDENTIALS` | Path to a service-account JSON key file | No | `credentials_path` |

Constructor arguments always win over the environment; missing or invalid
configuration raises a `ValueError` naming the offending `BALT_GCS_*`
variable. When `BALT_GCS_CREDENTIALS` is unset the client falls back to
Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS`, the
gcloud user file, or the GCP metadata server). Listing, download, and
credential failures raise a chained `ConnectionError` that preserves the
original SDK error.

## Streams

Streams are declared by the caller, never introspected: each
`GoogleCloudStorageStream(spec, format, prefix="", suffix=None)` binds one
fixed `StreamSpec` to one blob selection rule.

- `format` is one of `parquet`, `jsonl`, or `csv` (headered, comma-delimited
  UTF-8) — declared, never sniffed from bytes; a blob that does not parse as
  the declared format raises naming the blob.
- `prefix` composes under the configured `BALT_GCS_PREFIX`, so
  `prefix="events/"` lists exactly `BALT_GCS_PREFIX + "events/"`.
- `suffix` defaults to the format's conventional extension (`.parquet`,
  `.jsonl`, `.csv`), which keeps marker blobs (`_SUCCESS`, `_committed`)
  out of the parse path.

### Window semantics

Window membership is decided by the blob's `updated` metadata timestamp
alone: a blob is selected iff `start <= updated < end` (half-open, tz-aware
UTC, bounds taken only from `ExtractWindow` — never the wall clock). Records
of a selected blob are emitted whole even when their in-record timestamps
fall outside the window, and a blob without a determinable `updated`
timestamp is excluded entirely. Out-of-window blobs cost only the listing.

Selected blobs are downloaded, parsed, validated, and projected onto the
declared schema before the first batch is emitted, so schema drift raises
with zero batches: a declared column missing from a blob raises naming the
stream, the column, and the blob; source columns that are not declared are
dropped. Blobs are processed in deterministic lexicographic name order, so
reruns of the same window against an unchanged bucket produce byte-identical
batches (reconciled downstream via `overwrite_partition`).

## Usage

```python
from datetime import UTC, datetime

import pyarrow as pa
from balt import ExtractWindow, StreamSpec
from balt.connectors.google_cloud_storage import (
    GoogleCloudStorageConnector,
    GoogleCloudStorageStream,
)

spec = StreamSpec(
    name="events",
    schema=pa.schema(
        [
            pa.field("id", pa.string()),
            pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        ]
    ),
    primary_key=("id",),
)

connector = GoogleCloudStorageConnector(
    streams=(
        GoogleCloudStorageStream(spec=spec, format="jsonl", prefix="events/"),
    ),
)
batches = connector.extract(
    "events",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, client factory, blob
  selection, format parsing, projection, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/google-cloud-storage/spec.md`; unit tests live in
`tests/test_google_cloud_storage_connector.py`.
