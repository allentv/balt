# Chromadb connector

Extracts fixed-schema, window-bounded record streams (documents and
metadata, never embedding vectors) from a Chroma server's collections into
Arrow record batches, so balt pipelines can load vector-database content
into Iceberg, Delta, or flat files.

## Install

The client is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[chromadb]"
```

## Configuration

- Constructor: `ChromadbConnector(host=..., port=..., ssl=..., token=...,
  tenant=..., database=..., streams=(...))`
- Environment (loaded through `ChromadbSettings`, a `pydantic-settings`
  `BaseSettings` class; an explicit constructor argument always wins):

| Variable | Purpose | Default |
| -------- | ------- | ------- |
| `BALT_CHROMADB_HOST` | Chroma server host | `localhost` |
| `BALT_CHROMADB_PORT` | Chroma server port | `8000` |
| `BALT_CHROMADB_SSL` | Use `https://` for the connection | `false` |
| `BALT_CHROMADB_TOKEN` | Auth token sent via the `X-Chroma-Token` header | unset (no auth) |
| `BALT_CHROMADB_TENANT` | Tenant to read from | server default |
| `BALT_CHROMADB_DATABASE` | Database to read from | server default |

Invalid values raise a `ValueError` naming the offending `BALT_CHROMADB_*`
variable; connection and read failures raise a chained `ConnectionError`
that preserves the original client error and emits zero batches.

## Streams

Streams are declared by the caller, never introspected: each
`ChromadbStream(spec, time_field, time_encoding, collection_pattern=None)`
binding fixes one `StreamSpec` to one collection glob and one window field.

- `collection_pattern` — case-sensitive glob (`fnmatch.fnmatchcase`)
  matched against collection names; `None` (the default) reads every
  collection on the configured tenant/database. Collections matching no
  stream's pattern are never read; matching collections merge into the
  stream in deterministic collection-name order.
- `time_encoding` — one of `epoch_seconds`, `epoch_millis`, `iso8601`;
  every value is normalized to tz-aware UTC and tested against the
  half-open window `[start, end)`. `time_field` should be declared as a
  tz-aware UTC timestamp column in the schema. A record lacking the field
  is excluded (SQL `NULL` semantics); an unparseable value raises naming
  the stream, collection, and record id.

### Column projection

Only declared columns are emitted; reserved names resolve from record
context and shadow metadata keys of the same name:

| Declared column | Resolves to                                     |
| --------------- | ----------------------------------------------- |
| `collection`    | the matched collection name                     |
| `id`            | the record id                                   |
| `document`      | the record document                             |
| anything else   | the metadata key of that name                   |

An in-window record missing (or NULL in) any declared column raises
naming the stream and the column **before any batch is emitted** — NULL
filling never happens. Undeclared source fields never appear in output.

Embeddings are never requested, transferred, or emitted: reads use
`collection.get(include=["documents", "metadatas"])` only. Records are
sorted by `(collection, id)` and emitted in 10,000-row batches, so an
unchanged source yields byte-identical batches on rerun. The connector is
read-only: it never creates, modifies, or deletes collections or records.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.chromadb import ChromadbConnector, ChromadbStream

connector = ChromadbConnector(
    streams=(
        ChromadbStream(
            spec=spec,               # StreamSpec with the declared columns
            time_field="event_ts",
            time_encoding="iso8601",
            collection_pattern="docs_*",
        ),
    )
)
batches = connector.extract(
    "documents",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-export only (no `schemas.py`: Chroma
  collections are schemaless, so streams are caller-declared bindings)
- `connector.py` — implementation (settings resolution, lazy client,
  collection selection, window conversion, projection, batching)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/chromadb/spec.md`;
unit tests live in `tests/test_chromadb_connector.py`.