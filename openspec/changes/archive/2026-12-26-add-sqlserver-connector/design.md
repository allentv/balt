# Design

## Context

The `postgres`/`redshift` connectors (specs: `openspec/specs/connectors/postgres/spec.md`,
`openspec/specs/connectors/redshift/spec.md`) already implement the full
relational extraction pattern: caller-declared stream bindings, spec-driven
projection, parameterized half-open windows, 10,000-row batches, and
driver-error translation. SQL Server speaks TDS, not the PostgreSQL wire
protocol, so it needs its own driver — python-tds (`pytds`), already
installed (v1.17.1) and declared as the `sqlserver` extra in
`pyproject.toml`. See proposal.md for motivation.

All statements below about pytds behavior were verified against the
installed `.venv/lib/python3.15/site-packages/pytds/` source.

## Goals / Non-Goals

**Goals:**

- A `SqlServerConnector` that is behaviorally isomorphic to
  `PostgresConnector`/`RedshiftConnector` (same spec obligations, same error
  wording shape) with `name = "sqlserver"` and its own `BALT_SQLSERVER_DSN`.
- Zero new dependencies: the `sqlserver` extra (`python-tds`) already exists.

**Non-Goals:**

- No SQL Server-specific features: bulk copy, linked servers, always-on
  availability-group routing, instance browser (`server\instance`) discovery
  beyond what pytds does with a bare host, and Windows/SSO auth configuration
  are out of scope (pytds defaults apply).
- No shared `RelationalConnector` base-class refactor of
  `postgres`/`redshift` — the connector protocol is structural and ~150
  lines of duplication is cheaper than coupling three independently
  evolvable specs.
- No `schemas.py`: like postgres/redshift, streams are caller-declared
  (SQL Server tables are customer-specific); no module-level `StreamSpec`
  constants.

## Decisions

1. **Package layout mirrors `redshift`**: `src/balt/connectors/sqlserver/`
   with `__init__.py` (re-exports `SqlServerConnector`, `SqlServerStream`
   only), `connector.py`, `README.md`, `CHANGELOG.md`. The contract gate
   discovers `SqlServerConnector` structurally.
2. **DSN parsing** uses stdlib `urllib.parse.urlparse` on
   `sqlserver://user:password@host[:port][/database]`: scheme must be
   `sqlserver`, host required, port defaults to 1433, empty database path
   means "server default" (`database=None`). User/password are
   percent-decoded with `unquote`. A missing DSN (constructor `None`, no
   env var) raises `ValueError` naming `BALT_SQLSERVER_DSN`; a malformed DSN
   raises `ValueError` describing the format. Constructor overrides env.
3. **Driver mapping** (verified against installed pytds):
   `pytds.connect(dsn=host, port=port, user=user, password=password,
   database=database, as_dict=True, ...)` — in pytds, the `dsn` keyword is
   the *host* (`<host>[\instance]`), not a URL; the URL is decomposed by us.
   `as_dict=True` selects `dict_row_strategy` (see `connect` body: it errors
   if both `row_strategy` and `as_dict` are given, else sets
   `row_strategy = dict_row_strategy`), so rows arrive as `dict` keyed by
   column name — exactly what `pa.RecordBatch.from_pylist` consumes.
4. **Parameterization**: pytds `cursor.execute` documents positional `%s`
   with a tuple (`cursor.py` docstring), same style as psycopg; the session
   rewrites `%s` to `@P1, @P2` RPC parameters. The window predicate is
   `WHERE [tc] >= %s AND [tc] < %s` with `(window.start, window.end)`.
5. **`use_tz=timezone.utc` is required, not cosmetic** (the one adaptation
   to the baseline connect call): the TDS serializers raise
   `DataError("Timezone-aware datetime is used without specifying use_tz")`
   when a tz-aware parameter is written without `use_tz`, and `ExtractWindow`
   bounds are always tz-aware UTC. With `use_tz=timezone.utc`, parameters are
   normalized to UTC on the wire and returned `datetime` values come back
   tz-aware UTC (via `tzinfo_factory`), matching the declared Arrow
   `timestamp(tz="UTC")` fields. Consequence: source timestamp columns are
   interpreted as UTC (same assumption pyarrow makes for naive values).
6. **`autocommit=True`**: pytds defaults to `autocommit=False`, in which
   every `execute` opens an explicit transaction (`_ensure_transaction` →
   `begin_tran`) and `close()` drops the socket without commit/rollback,
   leaving the server to clean up a dangling open transaction. Extraction is
   read-only single-statement work, so autocommit leaves no server-side
   transaction state behind; no commit/rollback handling is needed on any
   path.
7. **Error translation** (verified against `tds_base.py`):
   - Missing extra → `ImportError` naming `balt-etl[sqlserver]` (lazy
     `import pytds` in `_driver()`).
   - `pytds.Error` is the DB-API base class (`Error → DatabaseError →
     ProgrammingError/OperationalError/...`). Connect failures are caught as
     `(pytds.Error, OSError)`: after internal retries, pytds re-raises raw
     `OSError` subclasses (`ConnectionRefusedError`, `socket.gaierror`,
     `socket.timeout`) unchanged, so catching only `pytds.Error` would miss
     the most common failure (host down/DNS). Both map to
     `ConnectionError("sqlserver connection failed: ...")`, chained.
   - Server errors surface during `cursor.execute` (the response is read
     until the result/done token before any row exists), so translation
     happens before any `fetchmany`. TDS error **207** (invalid column
     name) and **208** (invalid object name) are classified by pytds into
     `ProgrammingError` with `.number`/`.text` populated
     (`_create_exception_by_message`, `prog_errors` contains 207 and 208).
     The connector translates `.number in (207, 208)` to
     `ValueError` naming stream, relation, and column (chained), closes the
     connection, and never emits a batch. Other `ProgrammingError`s (e.g.
     102 syntax — impossible from our fixed template) and other driver
     errors are re-raised after closing the connection.
8. **Relation handling**: `relation` splits on `.` into 1–3 parts (bare
   `table`, `schema.table`, `database.schema.table`), each validated against
   `[A-Za-z_][A-Za-z0-9_]*`, else `ValueError("invalid SQL Server table
   id ...")` raised before connecting. Quoting is SQL Server bracket style:
   `[part]`, with embedded `]` doubled (necessary for projected column names
   coming from `spec.schema.names`, which are not validated). `SELECT`
   list, window column, and `ORDER BY` columns are bracket-quoted the same
   way; `ORDER BY` uses `spec.primary_key`, else
   `(time_column, first-column tie-breaker)` (deduplicated) — deterministic
   reruns.
9. **Plain cursor + streaming**: TDS result rows stream from the socket and
   `fetchmany(10_000)` reads them lazily, so no named/server-side cursor is
   needed (unlike psycopg). Cursor and connection are closed in `finally`
   on the generator's success and failure paths.
10. **TLS via DSN query parameters**: pytds only negotiates TLS when given
    `cafile` (pyOpenSSL context; `validate_host` defaults on;
    `enc_login_only` scopes encryption to login). The constructor API is
    fixed, so these flow through the DSN query string —
    `?cafile=/path/ca-bundle.pem`, `validate_host=0`, `enc_login_only=1` —
    parsed with `parse_qsl` and passed to `pytds.connect` (unknown
    parameters raise `ValueError`). This is what makes encryption-requiring
    hosts such as Azure SQL reachable; documented in README.

## Risks / Trade-offs

- **Duplication with `postgres`/`redshift`** (~150 lines): accepted; each
  connector's spec stays independently evolvable, matching the repo's
  one-folder-per-source convention.
- **UTC interpretation of timestamp columns**: SQL Server `datetime`/
  `datetime2` values carry no offset; with `use_tz=timezone.utc` the
  connector treats stored values as UTC. Servers writing wall-clock local
  time would need to be standardized to UTC upstream (documented in README).
- **No live integration test**: unit tests monkeypatch `pytds.connect` (the
  same seam as the postgres/redshift suites); there is no public SQL Server
  container in the compose stack, so the mocked five-case suite plus the
  contract gate is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected. The contract-gate factory entry is
added by the integrator after this change's implementation lands.
