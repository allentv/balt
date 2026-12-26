# MySQL connector

Extracts fixed-schema, window-bounded streams from MySQL tables into Arrow
record batches, so balt pipelines can load relational tables into Iceberg,
Delta, or flat files.

MySQL speaks its own wire protocol, so this connector uses the pure-Python
PyMySQL driver. Managed MySQL offerings (RDS, Aurora, Cloud SQL, Azure
Database for MySQL) are plain MySQL and work with the same DSN.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[mysql]"
```

## Configuration

- Constructor: `MySQLConnector(dsn=..., streams=(...))`
- Environment: `BALT_MYSQL_DSN` — used when the constructor omits `dsn`;
  a constructor value overrides the environment.

A MySQL DSN looks like:

```
mysql://user:password@host[:port][/database]
```

- The port defaults to `3306` when omitted; `user`, `password`, and
  `database` are percent-encoded in the URI (`urllib.parse` handles them).
- Optional query parameter `ssl=true` enables TLS with certificate
  verification: the connector passes `ssl=ssl.create_default_context()` to
  `pymysql.connect()` — a stdlib `ssl.SSLContext`, which is the form PyMySQL
  recommends (its `ssl` argument accepts an `SSLContext` or a deprecated
  `dict` of `mysql_ssl_set()` arguments). The context requires TLS and
  verifies the server certificate against the system CA store.
- Without `ssl=true`, PyMySQL keeps its default opportunistic behavior:
  upgrade to TLS when the server offers it, otherwise proceed in cleartext.
  Custom CA bundles and client certificates are not configurable through the
  DSN.

## Streams

Streams are declared by the caller, never introspected: each
`MySQLStream(spec, relation, time_column)` binds one fixed `StreamSpec` to
one source relation and one timestamp column. `relation` must be `db.table`
with both parts matching `[A-Za-z_][A-Za-z0-9_]*`. The query selects exactly
the columns in `spec.schema` (backtick-quoted, never `SELECT *`) and filters
`time_column` with the half-open window `[start, end)` in ascending order
(`spec.primary_key`, falling back to the time column plus the first column as
tie-breaker) so reruns are deterministic.

## Usage

```python
from balt import ExtractWindow
from balt.connectors.mysql import MySQLConnector, MySQLStream

connector = MySQLConnector(
    streams=(
        MySQLStream(spec=spec, relation="analytics.events", time_column="event_ts"),
    )
)
batches = connector.extract(
    "events",
    ExtractWindow(start=..., end=..., partition_column="event_date"),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (DSN parsing, query composition,
  batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in `openspec/specs/connectors/mysql/spec.md`;
unit tests live in `tests/test_mysql_connector.py`.
