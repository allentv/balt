# Azure Blob connector

Extracts fixed-schema, window-bounded streams from the Parquet, JSONL, and
CSV datasets stored in an Azure Blob container into Arrow record batches, so
balt pipelines can load object-store dumps (landing-zone exports, scheduled
flat-file deliveries) into Iceberg, Delta, or flat files.

## Install

The Azure SDK is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[azure-blob-storage]"
```

## Authentication and configuration

- Constructor: `AzureBlobConnector(streams=..., account_url=..., container=..., account_key=...)`
- Environment (loaded through `AzureBlobSettings`, a `pydantic-settings`
  `BaseSettings` class whose field descriptions name each variable):

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_AZURE_BLOB_ACCOUNT_URL` | Storage account URL, e.g. `https://myaccount.blob.core.windows.net` | Yes, unless `account_url=` is passed | `account_url` |
| `BALT_AZURE_BLOB_CONTAINER` | Container holding the datasets | Yes, unless `container=` is passed | `container` |
| `BALT_AZURE_BLOB_ACCOUNT_KEY` | Account key for `AzureNamedKeyCredential` auth | No | `account_key` |

An explicit constructor argument always wins over the environment, and a
missing required value raises an error naming the offending variable. The
account key is optional: embed a SAS token in the account URL
(`https://account.blob.core.windows.net?sv=...&sig=...`) and the client
authenticates with the URL alone (a public container needs neither).

## Streams

Streams are declared by the caller, never introspected: each
`AzureBlobStream(spec, prefix, format)` binds one fixed `StreamSpec` to one
blob prefix and one file format.

- `prefix` scopes the listing — only blobs whose name starts with it are
  ever considered.
- `format` is exactly one of `parquet`, `jsonl` (newline-delimited JSON),
  or `csv` (pyarrow defaults: comma, header row); a blob that does not
  parse as the declared format raises rather than guessing.

### Window semantics

Windowing is blob-granular: bounds come solely from `ExtractWindow` and
select every blob under the prefix whose service-reported `last_modified`
falls in the half-open, tz-aware UTC interval `[start, end)`. A selected
blob is read in full; a skipped blob is never downloaded. A whole dump is
written as an immutable unit, so blob time ≈ data time — record-level
event-time filtering inside a dump is out of scope.

### Projection and schema drift

Each selected blob is downloaded once into a temporary directory, then
every declared column is verified present across **all** selected blobs
before the first batch is emitted:

- a declared column missing from any blob raises naming the stream, the
  column, and the blob, with **zero batches** emitted (never NULL-filled);
- source fields not declared in the schema are never read and never
  appear in the output;
- a null cell inside a present column is data and is emitted.

Parsing then streams with pyarrow's batch-wise readers (Parquet row groups
with column projection, CSV record batches, JSONL parsed once per pass);
naive source timestamps are interpreted as UTC and everything is cast to
the declared schema. Output is deterministic: lexicographic blob order,
in-file source order, fixed 10,000-row batches spanning blob boundaries —
an unchanged container yields byte-identical batches on rerun.

### Reserved `blob_last_modified` column

When the declared schema contains `blob_last_modified` (a tz-aware UTC
timestamp), the connector fills it from the blob's service-reported
modification time for every record — the file's own value of that name, if
any, is ignored; when undeclared, nothing is synthesized. It gives callers
window provenance and an idempotency key: for datasets with no date column,
declare it and set `partition_by=("blob_last_modified",)` (reruns rewrite
exactly the affected partitions); otherwise declare the dataset's own date
column as `event_date` per house convention.

## Usage

```python
import pyarrow as pa
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.azure_blob_storage import AzureBlobConnector, AzureBlobStream
from balt.contracts import StreamSpec

spec = StreamSpec(
    name="orders",
    schema=pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("event_date", pa.date32()),
            pa.field("event_ts", pa.timestamp("us", tz="UTC")),
        ]
    ),
    primary_key=("id",),
    partition_by=("event_date",),
)

connector = AzureBlobConnector(
    streams=(
        AzureBlobStream(spec=spec, prefix="dumps/orders/", format="parquet"),
    ),
    # or rely on BALT_AZURE_BLOB_ACCOUNT_URL / BALT_AZURE_BLOB_CONTAINER /
    # BALT_AZURE_BLOB_ACCOUNT_KEY; the constructor arguments win.
)

batches = connector.extract(
    "orders",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## Failures

Missing extra → `ImportError` naming `balt-etl[azure-blob-storage]`;
listing/download failures → chained `ConnectionError` preserving the
original service error; a missing container or blob → `FileNotFoundError`
naming it (the container error also names `BALT_AZURE_BLOB_CONTAINER`).
Configuration errors are eager (raised from `extract()`); service errors
surface during consumption.

## Layout

- `__init__.py` — public re-exports only (no `schemas.py`: streams are
  caller-declared bindings)
- `connector.py` — implementation (settings resolution, three-phase
  extract: stage → validate → emit, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/azure-blob-storage/spec.md`; unit tests live in
`tests/test_azure_blob_storage_connector.py`.
