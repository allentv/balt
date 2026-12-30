# Algolia connector

Extracts fixed-schema, window-bounded streams from an Algolia index into
Arrow record batches, so balt pipelines can export search-index data
(records kept in Algolia indexes) into Iceberg, Delta, or flat files.
Extraction is strictly read-only: the connector only ever issues `browse`
requests and never writes, clears, or deletes indexes or records.

## Install

The official Algolia client is an optional extra and is imported lazily on
first extract:

```bash
pip install "balt-etl[algolia]"
```

Using the connector without the extra raises an `ImportError` naming
`balt-etl[algolia]`.

## Configuration

- Constructor: `AlgoliaConnector(streams=(...), app_id=..., api_key=..., index=...)`
- Environment (read through `AlgoliaSettings`, a `pydantic-settings`
  `BaseSettings` class whose field descriptions name each variable):

| Variable                 | Purpose                                                    | Required | Constructor override     |
| ------------------------ | ---------------------------------------------------------- | -------- | ------------------------ |
| `BALT_ALGOLIA_APP_ID`    | Algolia application ID                                     | yes      | `app_id=...`             |
| `BALT_ALGOLIA_API_KEY`   | API key; only the `browse` access-control permission is needed | yes  | `api_key=...`            |
| `BALT_ALGOLIA_INDEX`     | Default index when a stream and the constructor omit one   | no¹      | `index=...`             |

¹ A stream's index resolves `stream.index` → constructor `index` →
`BALT_ALGOLIA_INDEX`; when the whole chain is empty the raised error names
`BALT_ALGOLIA_INDEX`. Configuration errors are raised before any client is
built or network request made, and always name the `BALT_ALGOLIA_*`
environment variable involved. Host-reachability failures surface as a
chained `ConnectionError` (`algolia connection failed: ...`) and API errors
(missing `browse` ACL, nonexistent index) as `algolia browse failed: ...`,
both preserving the original exception as `__cause__`.

## Streams

Streams are declared by the caller, never introspected from the index:
each `AlgoliaStream(spec, time_field, time_encoding, index=None)` binds one
fixed `StreamSpec` to one index and one window attribute.

- `time_encoding` is one of `epoch_seconds`, `epoch_millis`, or `iso8601`;
  every value is normalized to tz-aware UTC and tested against the half-open
  window `[start, end)`. `time_field` should be declared as a tz-aware UTC
  timestamp column — the converted instant is what gets emitted.
- For the two epoch encodings the browse request pushes the window down
  server-side as `numericFilters` (`<field> >= start` ANDed with
  `<field> < end`), so pages outside the window are never transferred;
  `iso8601` attributes cannot narrow numerically and are filtered
  client-side after a full browse. The client-side half-open check is always
  authoritative. The epoch values must be stored as numbers (Algolia's
  natural epoch representation) for the server-side narrowing to match them.
- Only the declared columns are requested (`attributesToRetrieve`) and read
  from each record; source fields that are not declared never appear in the
  output. `objectID` is read only for deterministic ordering (records are
  materialized, sorted lexicographically by `objectID`, and emitted in that
  order — browse's own ranking order is discarded) and error messages.
- Extraction is two-phase over the materialized window: a declared column
  missing (or NULL) on any in-window record raises naming the stream and the
  column before any batch is emitted — records are never NULL-filled. A
  record lacking the time attribute is excluded, like a SQL `NULL` time
  column outside a range predicate.
- Batches are cut every 10,000 rows; zero-row windows yield a valid empty
  stream with `spec.schema`.

API reference:
[browse](https://www.algolia.com/doc/libraries/sdk/methods/search/browse),
[REST browse](https://www.algolia.com/doc/rest-api/search/browse),
[numericFilters](https://www.algolia.com/doc/api-reference/api-parameters/numericFilters).

## Usage

```python
from balt import ExtractWindow
from balt.connectors.algolia import AlgoliaConnector, AlgoliaStream

connector = AlgoliaConnector(
    streams=(
        AlgoliaStream(
            spec=spec,
            time_field="published_at",
            time_encoding="epoch_millis",
            index="products",
        ),
    ),
)
batches = connector.extract(
    "products",
    ExtractWindow(start=..., end=..., partition_column="published_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, browse pipeline,
  window conversion, sorting, batching, error translation)
