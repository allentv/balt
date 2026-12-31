# Elasticsearch connector

Extracts fixed-schema, window-bounded streams from Elasticsearch index
patterns into Arrow record batches, so balt pipelines can load document data
(events, logs, time-stamped records) into Iceberg, Delta, or flat files.

## Install

The client is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[elasticsearch]"
```

The extra tracks the official `elasticsearch` client's current major (9.x,
which talks to Elasticsearch 9.x/10.x servers; the legacy 8.x server line
would need the separate `elasticsearch8` package and is not supported).

## Configuration

- Constructor: `ElasticsearchConnector(streams=(...), url=...)`
- Environment:
  - `BALT_ELASTICSEARCH_URL` — the cluster URL, used when the constructor
    omits `url`; defaults to `http://localhost:9200` when neither the
    constructor nor the environment sets one. Must be an `http(s)://`
    address; invalid URLs raise a `ValueError` naming
    `BALT_ELASTICSEARCH_URL`.
  - `BALT_ELASTICSEARCH_API_KEY` — optional API-key authentication, passed
    to the client as `api_key=...`.
  - `BALT_ELASTICSEARCH_USERNAME` / `BALT_ELASTICSEARCH_PASSWORD` —
    optional basic authentication, passed as `basic_auth=(...)`; used only
    when no API key is configured.

Connection failures raise a chained `ConnectionError("elasticsearch
connection failed: ...")` and server-side PIT/search failures raise
`ConnectionError("elasticsearch search failed: ...")`, both preserving the
original client exception as `__cause__`.

## Streams

Streams are declared by the caller, never introspected: each
`ElasticsearchStream(spec, index, time_field, time_encoding)` binds one fixed
`StreamSpec` to one index name or pattern (for example `logs-*`) and one
window field. `time_encoding` is one of `epoch_seconds`, `epoch_millis`, or
`iso8601`; every value is normalized to tz-aware UTC and tested against the
half-open window `[start, end)`. `time_field` must be one of the declared
schema columns — the converted instant is what gets emitted.

Extraction opens a point in time over the index pattern and pages with
`search_after` ordered by `time_field` ascending plus the implicit
`_shard_doc` tiebreaker, so refreshes during extraction neither skip nor
duplicate documents. A server-side range query on `time_field` narrows
recall (bounds in the stream's declared encoding — floored/ceiled outward
for the epoch encodings, exact ISO 8601 UTC strings otherwise), and the
exact half-open predicate is re-applied client-side after conversion, so
boundary documents are always decided by the exact filter. Emission order
is a deterministic total order — converted time first, document `_id` as
tiebreaker — in 10,000-row batches, so re-extracting the same window
against an unchanged index yields identical batches.

Document retrieval is restricted to the declared columns: source fields that
are not declared never appear in the output or widen the schema, and a
declared non-time column that is absent or NULL on any in-window document
raises naming the stream and the column before any batch is emitted. A
document whose `time_field` is missing or NULL is excluded, like a SQL
`NULL` time column outside a range predicate.

### Mapping requirements

- `time_field` must be single-valued and sortable — a `date`,
  `date_nanos`, or numeric field, or a `keyword` field whose values share
  one uniform ISO 8601 format. Multi-valued or object fields fail the
  server-side sort with an actionable error; inconsistent string formats
  can over-include server-side but are trimmed by the exact client-side
  filter.
- The index must keep `_source` enabled: extraction reads `_source`, and
  `_source`-disabled indices fail the declared-column validation rather
  than silently emitting empty rows.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.elasticsearch import ElasticsearchConnector, ElasticsearchStream

connector = ElasticsearchConnector(
    streams=(
        ElasticsearchStream(
            spec=spec,
            index="logs-*",
            time_field="@timestamp",
            time_encoding="iso8601",
        ),
    ),
)
batches = connector.extract(
    "logs",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, PIT pagination,
  window conversion and projection, deterministic batching, error
  translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/elasticsearch/spec.md`; unit tests live in
`tests/test_elasticsearch_connector.py`.
