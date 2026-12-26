# Snowflake connector

Extracts fixed-schema, window-bounded streams from Snowflake tables into
Arrow record batches, so balt pipelines can load query results into
Iceberg, Delta, or flat files.

## Install

The connector SDK is an optional extra and is imported lazily on first
extract:

```bash
pip install "balt-etl[snowflake]"
```

## Configuration

Connection settings come from constructor arguments, falling back to
`BALT_SNOWFLAKE_*` environment variables (a constructor value overrides
the environment):

| Variable | Purpose |
| --- | --- |
| `BALT_SNOWFLAKE_ACCOUNT` | Account identifier, e.g. `xy12345.us-east-1` |
| `BALT_SNOWFLAKE_USER` | Login name |
| `BALT_SNOWFLAKE_PASSWORD` | Password for the login |
| `BALT_SNOWFLAKE_DATABASE` | Default database |
| `BALT_SNOWFLAKE_SCHEMA` | Default schema |
| `BALT_SNOWFLAKE_WAREHOUSE` | Warehouse that runs the queries |
| `BALT_SNOWFLAKE_ROLE` | Role for the session |

Credentials are never hardcoded or read from anywhere else; keep them in
the environment (or your secret store) and never in fixtures.

## Streams

Streams are declared by the caller, never introspected: each
`SnowflakeStream(spec, table, time_column)` binds one fixed `StreamSpec`
to one source table and one timestamp column. `table` is `schema.table`
(resolved against the configured database) or `database.schema.table` to
override the database per stream. Each identifier part must match
`[A-Za-z_][A-Za-z0-9_]*` and is double-quoted verbatim, so a table name
can never inject SQL — the window bounds travel as query parameters, not
string interpolation. Because quoting makes identifiers case-sensitive,
declare parts and schema columns with the exact stored case (objects
created without quotes are stored uppercase).

## Timestamp columns

Declare timestamp fields as `pa.timestamp("us", tz="UTC")` and prefer a
source column of type `TIMESTAMP_LTZ` or `TIMESTAMP_TZ`, which carry zone
information. `TIMESTAMP_NTZ` values (no zone) are read as UTC. The query
binds the window as tz-aware UTC datetimes over the half-open interval
`[start, end)`.

## Query behavior

The query selects exactly the columns in `spec.schema` (never
`SELECT *`), filters on the stream's `time_column`, and orders by
`spec.primary_key` (falling back to the time column plus the first
declared column) for deterministic reruns. Rows are fetched in rounds of
10,000 and emitted as record batches that match `spec.schema` exactly;
the connection is closed when extraction finishes.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.snowflake import SnowflakeConnector, SnowflakeStream

connector = SnowflakeConnector(
    account="xy12345.us-east-1",
    streams=(
        SnowflakeStream(spec=spec, table="ANALYTICS.EVENTS", time_column="EVENT_TS"),
    ),
)
batches = connector.extract(
    "events",
    ExtractWindow(start=..., end=..., partition_column="EVENT_DATE"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (settings, query composition, batching,
  error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/snowflake/spec.md`;
unit tests live in `tests/test_snowflake_connector.py`.
