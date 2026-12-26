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

### Managed PostgreSQL (RDS, Cloud SQL, Azure)

Managed Postgres instances are wire-compatible: point `BALT_POSTGRES_DSN`
at the cloud endpoint and the same connector works unchanged. Templates
(sslmode pins the TLS requirement all three clouds impose):

```bash
# AWS RDS / Aurora
BALT_POSTGRES_DSN="postgresql://user:password@mydb.abc123.us-east-1.rds.amazonaws.com:5432/main?sslmode=require"

# Google Cloud SQL (public IP; use the IP address of the instance)
BALT_POSTGRES_DSN="postgresql://user:password@DB_IP:5432/main?sslmode=require"

# Azure Database for PostgreSQL (flexible server)
BALT_POSTGRES_DSN="postgresql://user:password@myserver.postgres.database.azure.com:5432/main?sslmode=require"
```

Cloud SQL and Azure also support IAM/database authentication; those tokens
are ordinary passwords, so they can be injected the same way — pass them in
the DSN at runtime, never hardcode them.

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
