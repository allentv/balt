# Valkey connector

Extracts fixed-schema, window-bounded streams from a Valkey keyspace into
Arrow record batches, so balt pipelines can load key-value data (session
rows, feature flags, JSON documents) into Iceberg, Delta, or flat files.

## Install

The client is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[valkey]"
```

## Configuration

- Constructor: `ValkeyConnector(url=..., streams=(...))`
- Environment:
  - `BALT_VALKEY_URL` — the server URL, used when the constructor omits
    `url`; defaults to `valkey://localhost:6379/0` when neither the
    constructor nor the environment sets one. Schemes: `valkey://` (TCP),
    `valkeys://` (TLS), `unix://`.

Invalid URLs raise a `ValueError` naming `BALT_VALKEY_URL`; connection and
command failures raise a chained `ConnectionError` that preserves the
original client error.

## Streams

Streams are declared by the caller, never introspected: each
`ValkeyStream(spec, pattern, time_field, time_encoding)` binds one fixed
`StreamSpec` to one key pattern and one window field. `time_encoding` is
one of `epoch_seconds`, `epoch_millis`, or `iso8601`; every value is
normalized to tz-aware UTC and tested against the half-open window
`[start, end)`. `time_field` must be declared as a tz-aware UTC timestamp
column in the schema — the converted instant is what gets emitted.

Keys are collected with SCAN, deduplicated, and sorted lexicographically,
so an unchanged keyspace yields identical batches on rerun. Each key is
then dispatched on its Valkey type:

| Key type     | Handling                                                              |
| ------------ | --------------------------------------------------------------------- |
| `hash`       | Read with `hmget`, only the declared columns (plus `time_field`)      |
| `string`     | Parsed as a JSON object; only the declared columns are kept           |
| anything else (`list`, `set`, `zset`, `stream`, …) | Excluded without reading its value |

Extraction is two-phase over the materialized window: a declared column
missing (or NULL) on any in-window record raises naming the stream and the
column before any batch is emitted, and source fields that are not declared
never appear in the output. A key lacking `time_field` is excluded, like a
SQL `NULL` time column outside a range predicate.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.valkey import ValkeyConnector, ValkeyStream

connector = ValkeyConnector(
    streams=(
        ValkeyStream(
            spec=spec,
            pattern="session:*",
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
- `connector.py` — implementation (config resolution, keyspace pipeline,
  window conversion, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/valkey/spec.md`;
unit tests live in `tests/test_valkey_connector.py`.
