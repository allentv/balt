# Pinecone connector

Extracts window-bounded, fixed-schema streams from a Pinecone vector index's
record metadata into Arrow record batches, so balt pipelines can load
vector-database records (business metadata stored alongside embeddings) into
Iceberg, Delta, or flat files. Vector values are never emitted — only the
record id and the columns you declare.

## Install

The official SDK is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[pinecone]"
```

## Configuration

- Constructor: `PineconeConnector(index=..., api_key=..., environment=...,
  namespace=..., streams=(...))`
- Environment (loaded by `PineconeSettings`, used when the constructor omits
  the argument; constructor arguments always win):

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_PINECONE_API_KEY` | API key for every control-plane and data-plane call | Yes, unless `api_key=` is passed | `api_key` |
| `BALT_PINECONE_INDEX` | Name of the single vector index this connector reads | Yes, unless `index=` is passed | `index` |
| `BALT_PINECONE_ENVIRONMENT` | Optional control-plane endpoint passed as `Pinecone(host=...)`; unset talks to the public API | No | `environment` |
| `BALT_PINECONE_NAMESPACE` | Index namespace to enumerate; empty selects the default namespace | No | `namespace` |

Missing configuration raises a `ValueError` naming the exact `BALT_PINECONE_*`
variable; an index the service does not know raises an error naming
`BALT_PINECONE_INDEX` and preserving the original failure; connection,
timeout, and API failures raise a chained `ConnectionError`.

## Streams

Streams are declared by the caller, never introspected: each
`PineconeStream(spec, time_field, time_encoding, prefix=None)` binds one fixed
`StreamSpec` to one metadata time field and an optional record-id prefix.

- The schema must declare a string `id` column and a tz-aware timestamp
  `time_field` column; anything else is rejected at construction.
- `time_encoding` is one of `epoch_seconds`, `epoch_millis`, `iso8601`; every
  value is normalized to tz-aware UTC and tested against the half-open window
  `[start, end)`.

Extraction issues one server-side metadata filter per window: for the epoch
encodings a widened `"$and"` of `$gte`/`$lt` (number ranges only — `floor` on
the start, `ceil` on the end so the filter can only admit a superset), and for
`iso8601` a `$exists` presence check (the filter language has no string
ranges). The client-side half-open check is always authoritative: a record at
the window start is emitted, a record at the window end is not, a record
missing the time field is excluded like a SQL `NULL`, and bounds come only
from the `ExtractWindow` — never the wall clock.

Records are enumerated with `fetch_by_metadata` (read-only), deduplicated by
record id across overlapping pages, and emitted sorted by record id in fixed
10,000-row batches, so an unchanged index yields byte-identical batches on
rerun. The whole window materializes before the first batch: a declared
column missing (or NULL) on any in-window record raises naming the stream and
the columns with zero batches emitted, and metadata fields that are not
declared columns never appear in the output. Extraction performs read-only
calls only (`Pinecone(...)`, `pc.index(name=...)`,
`index.fetch_by_metadata(...)`, `index.close()`).

One connector instance covers one index and one namespace; construct one
connector per source. A `prefix` scopes a stream to a record family
(client-side — the filter language matches metadata, never ids).

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.pinecone import PineconeConnector, PineconeStream

connector = PineconeConnector(
    "product-vectors",
    streams=(
        PineconeStream(
            spec=spec,
            time_field="updated_at",
            time_encoding="epoch_millis",
            prefix="product#",
        ),
    ),
)
batches = connector.extract(
    "products",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, client lifecycle,
  window filter, projection, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/pinecone/spec.md`;
unit tests live in `tests/test_pinecone_connector.py`.
