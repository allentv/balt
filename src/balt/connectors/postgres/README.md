# Postgres connector

Extracts fixed-schema, window-bounded streams from PostgreSQL tables into
Arrow record batches, so balt pipelines can load relational tables into
Iceberg, Delta, or flat files.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[postgres]"
```

## Configuration

- Constructor: `PostgresConnector(dsn=..., streams=(...))`
- Environment: `BALT_POSTGRES_DSN` — used when the constructor omits `dsn`;
  a constructor value overrides the environment.

## Streams

Streams are declared by the caller, never introspected: each
`PostgresStream(spec, relation, time_column)` binds one fixed `StreamSpec` to
one source relation and one timestamp column. The query selects exactly the
columns in `spec.schema` (never `SELECT *`) and filters `time_column` with
the half-open window `[start, end)` in ascending order.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.postgres import PostgresConnector, PostgresStream

connector = PostgresConnector(
    streams=(
        PostgresStream(spec=spec, relation="public.events", time_column="event_ts"),
    )
)
batches = connector.extract(
    "events",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, query composition,
  batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/postgres/spec.md`;
unit tests live in `tests/test_postgres_connector.py`.
