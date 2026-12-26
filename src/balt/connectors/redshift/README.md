# Redshift connector

Extracts fixed-schema, window-bounded streams from Amazon Redshift tables
into Arrow record batches, so balt pipelines can load relational tables into
Iceberg, Delta, or flat files.

Redshift speaks the PostgreSQL wire protocol, so this connector reuses the
psycopg driver. Managed-Postgres databases (RDS, Aurora, Cloud SQL, Azure
Database for PostgreSQL) do **not** need this connector — use the
`postgres` connector with their DSN.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[redshift]"
```

## Configuration

- Constructor: `RedshiftConnector(dsn=..., streams=(...))`
- Environment: `BALT_REDSHIFT_DSN` — used when the constructor omits `dsn`;
  a constructor value overrides the environment.

A Redshift DSN looks like:

```
redshift://user:password@cluster-name.abc123.us-east-1.redshift.amazonaws.com:5439/dev?sslmode=require
```

`sslmode=require` is the right setting for cloud clusters; the driver
default already negotiates TLS, so the parameter is only needed to pin it.

## Streams

Streams are declared by the caller, never introspected: each
`RedshiftStream(spec, relation, time_column)` binds one fixed `StreamSpec`
to one source relation and one timestamp column. The query selects exactly
the columns in `spec.schema` (never `SELECT *`) and filters `time_column`
with the half-open window `[start, end)` in ascending order.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.redshift import RedshiftConnector, RedshiftStream

connector = RedshiftConnector(
    streams=(
        RedshiftStream(spec=spec, relation="public.events", time_column="event_ts"),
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

The behavior contract lives in `openspec/specs/connectors/redshift/spec.md`;
unit tests live in `tests/test_redshift_connector.py`.
