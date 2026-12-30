# Qdrant connector

Extracts fixed-schema, window-bounded streams from a Qdrant collection's
point payloads into Arrow record batches, so balt pipelines can load
vector-database data (session rows, document attributes, business metadata
stored alongside embeddings) into Iceberg, Delta, or flat files.

## Install

The client is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[qdrant]"
```

## Configuration

- Constructor: `QdrantConnector(url=..., api_key=..., streams=(...))`
- Environment:
  - `BALT_QDRANT_URL` — the server URL, used when the constructor omits
    `url`; defaults to `http://localhost:6333` when neither the
    constructor nor the environment sets one.
  - `BALT_QDRANT_API_KEY` — optional API key (Qdrant Cloud / secured
    servers), used when the constructor omits `api_key`.

Unusable URLs raise a `ValueError` naming `BALT_QDRANT_URL`;
transport and server-command failures raise a chained `ConnectionError`
(`qdrant connection failed: ...` / `qdrant command failed: ...`) that
preserves the original client error.

## Streams

Streams are declared by the caller, never introspected: each
`QdrantStream(spec, collection, time_field, time_encoding)` binds one fixed
`StreamSpec` to one collection and one payload window field. `time_encoding`
is one of `epoch_seconds`, `epoch_millis`, or `iso8601`; every value is
normalized to tz-aware UTC and tested against the half-open window
`[start, end)`. `time_field` must be declared as a tz-aware UTC timestamp
column in the schema — the converted instant is what gets emitted.

Extraction scrolls the collection in the API's ascending point-id order,
paginating on `next_page_offset`, so an unchanged collection yields identical
batches on rerun. Projection and validation are two-phase over the
materialized window: a declared column missing (or NULL) on any in-window
record raises naming the stream and the column before any batch is emitted,
and payload fields that are not declared never appear in the output. A point
whose `time_field` is missing or NULL is excluded, like a SQL `NULL` time
column outside a range predicate.

Guarantees:

- **Payload-only** — `with_vectors=False` on every scroll; stored vectors
  are never transferred or emitted, and the point id is only an ordering
  token, never a record column.
- **Read-only** — only `scroll` and `close` are ever called; no collection
  or point is created, updated, or deleted.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.qdrant import QdrantConnector, QdrantStream

connector = QdrantConnector(
    streams=(
        QdrantStream(
            spec=spec,
            collection="sessions",
            time_field="event_ts",
            time_encoding="epoch_millis",
        ),
    )
)
batches = connector.extract(
    "sessions",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, scroll pipeline,
  window conversion, validation, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/qdrant/spec.md`;
unit tests live in `tests/test_qdrant_connector.py`.
