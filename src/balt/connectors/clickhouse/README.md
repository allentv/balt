# ClickHouse connector

Extracts fixed-schema, window-bounded streams from ClickHouse tables into
Arrow record batches, so balt pipelines can load events, metrics, and fact
tables into Iceberg, Delta, or flat files.

This connector uses the official ClickHouse Python driver
([`clickhouse-connect`](https://github.com/ClickHouse/clickhouse-connect)),
which speaks ClickHouse's HTTP interface. ClickHouse Cloud (ports 443/8443)
and self-hosted servers (default HTTP port 8123) work with the same DSN.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[clickhouse]"
```

## Configuration

- Constructor: `ClickHouseConnector(dsn=..., streams=(...))`
- Environment: `BALT_CLICKHOUSE_DSN` — used when the constructor omits `dsn`;
  a constructor value overrides the environment. Missing or invalid DSN
  errors name the environment variable.

A ClickHouse DSN looks like:

```
clickhouse://user:password@host[:port][/database]
```

- `user` and `password` are percent-encoded in the URI; the database comes
  from the URL path (the driver percent-decodes credentials and derives the
  database itself).
- TLS is selected by the port: ports **443** and **8443** map to HTTPS
  automatically (ClickHouse Cloud uses 8443); other ports use plain HTTP
  (default 8123). There are no compression or credential options beyond the
  DSN.

## Streams

Streams are declared by the caller, never introspected: each
`ClickHouseStream(spec, relation, time_column)` binds one fixed `StreamSpec`
to one source relation and one timestamp column. `relation` is `table` (the
DSN's database applies) or `db.table`, with every part matching
`[A-Za-z_][A-Za-z0-9_]*`.

The query is always a read-only `SELECT` that:

- selects exactly the columns in `spec.schema` (backtick-quoted, never
  `SELECT *` — source columns not declared by the stream are never read, and
  a declared column missing from the source raises an error identifying the
  stream, relation, and column before any batch is emitted);
- filters `time_column` with the half-open window `[start, end)`, passed as
  server-side bound parameters (`{window_start:DateTime64(6, 'UTC')}` /
  `{window_end:DateTime64(6, 'UTC')}`) — bounds derive solely from
  `ExtractWindow`, never from the wall clock, and never from string
  interpolation into the SQL text;
- orders rows by `spec.primary_key`, falling back to the time column plus
  the first projected column as tie-breaker, so reruns of an unchanged
  window are deterministic.

Rows stream through `query_rows_stream` and are re-sliced into exact
10,000-row `pa.RecordBatch` objects matching `spec.schema`; `query_tz="UTC"`
normalizes bare `DateTime` columns to UTC and pyarrow normalizes tz-aware
values onto `tz="UTC"` spec fields.

## Usage

```python
from datetime import UTC, datetime

from balt import ExtractWindow
from balt.connectors.clickhouse import ClickHouseConnector, ClickHouseStream
from balt.contracts import StreamSpec

spec = StreamSpec(
    name="events",
    schema=SCHEMA,  # your declared pa.Schema, tz="UTC" on every timestamp field
    primary_key=("id",),
    partition_by=("event_date",),
)

connector = ClickHouseConnector(
    streams=(
        ClickHouseStream(spec=spec, relation="analytics.events", time_column="event_ts"),
    )
)
batches = connector.extract(
    "events",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="event_date",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (DSN resolution, query composition,
  streaming/batching, error translation)
- `CHANGELOG.md` — revision history for this connector

Streams are caller-declared bindings, so there is deliberately no
`schemas.py`. The behavior contract lives in
`openspec/specs/connectors/clickhouse/spec.md`; unit tests live in
`tests/test_clickhouse_connector.py`.
