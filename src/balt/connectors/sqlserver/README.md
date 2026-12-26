# SQL Server connector

Extracts fixed-schema, window-bounded streams from Microsoft SQL Server
tables into Arrow record batches, so balt pipelines can load relational
tables into Iceberg, Delta, or flat files.

SQL Server speaks TDS, so this connector uses the python-tds (`pytds`)
driver.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[sqlserver]"
```

## Configuration

- Constructor: `SqlServerConnector(dsn=..., streams=(...))`
- Environment: `BALT_SQLSERVER_DSN` — used when the constructor omits `dsn`;
  a constructor value overrides the environment.

A SQL Server DSN looks like:

```
sqlserver://user:password@host[:port][/database]
```

- Default port is `1433`; the database path may be empty (the server's
  default database for the login is used).
- Percent-encode special characters in the user name and password
  (`%40` for `@`, `%3A` for `:`, ...).
- Timestamp columns are treated as UTC: window bounds are sent as
  timezone-aware UTC values and driver results come back UTC-tagged, matching
  the declared Arrow `timestamp(tz="UTC")` fields. Standardize source
  timestamp columns on UTC before extracting.

### TLS / Azure SQL

pytds only negotiates TLS when it is given a CA bundle (`cafile`); pass TLS
options as DSN query parameters:

```
sqlserver://user:password@host:1433/database?cafile=/path/to/ca-bundle.pem
```

- `cafile` — PEM file of trusted CAs; enabling it turns on TLS.
- `validate_host=0` — disable certificate host-name validation (off by
  default; do not disable in production).
- `enc_login_only=1` — scope encryption to the login handshake only (insecure
  on untrusted networks).

Azure SQL requires encrypted connections, so a `cafile` is mandatory there —
for example the bundle from [`certifi`](https://pypi.org/project/certifi/):

```
sqlserver://user:password@myserver.database.windows.net:1433/database?cafile=/etc/ssl/certs/ca-certificates.crt
```

Unknown DSN options are rejected with a `ValueError`.

## Streams

Streams are declared by the caller, never introspected: each
`SqlServerStream(spec, relation, time_column)` binds one fixed `StreamSpec`
to one source relation and one timestamp column. Relations may be `table`,
`schema.table`, or `database.schema.table` (each part
`[A-Za-z_][A-Za-z0-9_]*`) and are bracket-quoted in the query. The query
selects exactly the columns in `spec.schema` (never `SELECT *`) and filters
`time_column` with the half-open window `[start, end)` in ascending order.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.sqlserver import SqlServerConnector, SqlServerStream

connector = SqlServerConnector(
    streams=(
        SqlServerStream(spec=spec, relation="dbo.events", time_column="event_ts"),
    )
)
batches = connector.extract(
    "events",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, DSN parsing, query
  composition, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/sqlserver/spec.md`;
unit tests live in `tests/test_sqlserver_connector.py`.
