# Design

## Context

The `postgres` and `redshift` connectors (specs:
`openspec/specs/connectors/postgres/spec.md`,
`openspec/specs/connectors/redshift/spec.md`) already implement the full
relational extraction pattern: caller-declared stream bindings, spec-driven
projection, parameterized half-open windows, 10,000-row batches, and
driver-error translation. MySQL has no PostgreSQL wire compatibility, so it
needs its own connector over a MySQL-protocol driver. See proposal.md for
motivation.

## Goals / Non-Goals

**Goals:**

- A `MySQLConnector` that is behaviorally isomorphic to
  `PostgresConnector`/`RedshiftConnector` (same spec obligations, same error
  wording shape) with `name = "mysql"` and its own `BALT_MYSQL_DSN`.
- Zero new dependencies: reuse the already-declared `mysql = ["PyMySQL>=1.1"]`
  extra (PyMySQL is pure Python).

**Non-Goals:**

- No MySQL-specific features: binlog/CDC, `LOAD DATA`, replication-host
  discovery, connection-pool sizing, and multi-host failover are out of scope.
- No shared `RelationalConnector` base-class refactor of `postgres` — the
  connector protocol is structural and duplicated ~150 lines is cheaper than
  a premature abstraction that couples independent specs.
- No `schemas.py`: like postgres/redshift, streams are caller-declared (MySQL
  tables are customer-specific); no module-level `StreamSpec` constants.
- No credentials beyond the DSN (no SSL key/cert paths, no `~/.my.cnf`
  profiles): the DSN is the whole configuration surface.

## Decisions

1. **Package layout mirrors `postgres`/`redshift`**: `src/balt/connectors/mysql/`
   with `__init__.py` (re-exports `MySQLConnector`, `MySQLStream` only),
   `connector.py`, `README.md`, `CHANGELOG.md`. The contract gate discovers
   `MySQLConnector` structurally.
2. **Driver**: lazy `import pymysql` inside `_driver()`, exactly like the
   postgres/redshift `_driver()` helpers; the `ImportError` message names
   `pip install "balt-etl[mysql]"`. Connections use
   `cursorclass=pymysql.cursors.DictCursor` so rows arrive as dicts — the
   same shape as psycopg's `dict_row` fake pattern in the existing tests.
3. **DSN parsing** uses stdlib `urllib.parse.urlparse` on
   `mysql://user:password@host[:port][/database]` (default port 3306, no
   hardcoded credentials). Missing DSN raises `ValueError` naming
   `BALT_MYSQL_DSN`; a constructor DSN overrides the environment.
4. **TLS mapping**: `?ssl=true` in the DSN query maps to the `ssl` argument
   of `pymysql.connect()` receiving `ssl.create_default_context()` —
   pymysql's `ssl` accepts an `ssl.SSLContext` (its recommended form; the
   `dict` of `mysql_ssl_set()` arguments is deprecated). An `SSLContext`
   makes TLS required and verifies the server certificate against the system
   CA store. Without the flag, pymysql keeps its default opportunistic
   behavior (PREFERRED: upgrade when the server offers TLS, otherwise proceed
   in cleartext). Documented in README.md; custom CA/client-certificate
   bundles are out of scope.
5. **Query composition** copies the postgres/bigquery approach with plain
   string building: projection of `spec.schema.names` backtick-quoted (doubling
   embedded backticks), relation split on `.` with **both** parts validated
   against `[A-Za-z_][A-Za-z0-9_]*` (mirroring bigquery's `_table_id`,
   erroring `invalid MySQL table id ...`), `%s`-parameters for
   `(window.start, window.end)`, `ORDER BY` on `spec.primary_key` falling
   back to `(time_column, first-column tie-breaker)` with `dict.fromkeys`
   de-duplication.
6. **Plain buffered cursor is an accepted divergence from postgres's named
   cursor**: postgres/Redshift need a server-side named cursor to stream rows;
   pymysql's default cursor buffers the whole result client-side (its
   server-side `SSCursor` is experimental and interacts badly with reconnect
   and large results). The connector still reads in `fetchmany(10_000)` rounds
   so Arrow-side memory stays bounded by the batch size, and closes cursor and
   connection in `finally`. The MySQL-side buffer is accepted for parity of
   behavior over transport micro-optimization.
7. **Error translation**: missing extra → `ImportError` naming
   `balt-etl[mysql]`; `pymysql.MySQLError` on connect → `ConnectionError`
   (`mysql connection failed: ...`) chained; on execute, `exc.args[0]` of
   `1054` (`ER_BAD_FIELD_ERROR`, unknown column — raised by pymysql as
   `OperationalError`, since it is unmapped in `error_map`) or `1146`
   (`ER_NO_SUCH_TABLE`, raised as `ProgrammingError`) → `ValueError` naming
   the stream, relation, and the driver message (which names the column),
   chained and raised before any batch, with the connection closed on every
   path (missing-object, other driver error, and `BaseException` alike).
8. **Divergences from postgres/redshift are only identifiers and driver
   surface**: `name = "mysql"`, `_DSN_ENV = "BALT_MYSQL_DSN"`, error prefixes
   `mysql ...`, string/`%s` SQL instead of `psycopg.sql`, DictCursor instead
   of a row factory.

## Risks / Trade-offs

- **Duplication with `postgres`/`redshift`** (~150 lines): accepted; each
  connector's spec stays independently evolvable, matching the repo's
  one-folder-per-source convention.
- **Client-side buffering**: large windows materialize in the driver before
  batches are emitted; accepted for pymysql (see decision 6) — the same rows
  previously had to be exported manually anyway.
- **Timezone rendering**: window bounds are passed as tz-aware UTC datetimes
  like postgres; MySQL session time-zone handling for stored timestamps is
  the operator's responsibility (documented territory, no connector-side
  conversion).
- **No live integration test**: unit tests monkeypatch `pymysql.connect`
  (same seam as the postgres/redshift fakes); MySQL has an official container
  image but wiring a compose service is out of scope for this change, so the
  contract gate + mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the contract-gate factory entry and
archival happen after implementation review.
