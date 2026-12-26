# Design

## Context

Snowflake exposes no PostgreSQL-compatible endpoint, so the wire-protocol
reuse that made `redshift` nearly free does not apply. Extraction goes
through the SQL surface of `snowflake-connector-python`
(`snowflake.connect()` + a cursor). Two constraints shape this change:

1. **ADR 0003** already permits a source-connector SDK inside a single
   `balt/connectors/<name>/` package, behind an optional extra, imported
   lazily — so no dependency-policy amendment is needed (unlike the
   bigquery change, which had to create that ADR).
2. Snowflake tables are customer-specific, so streams are caller-declared
   bindings — the `postgres`/`redshift`/`bigquery` house pattern, not
   module-level `StreamSpec` constants (AGENTS.md's `schemas.py` rule
   applies to connectors with fixed public schemas).

See proposal.md for motivation; the behavior contract is
`specs/connectors/snowflake/spec.md`.

## Goals / Non-Goals

**Goals:**

- A `SnowflakeConnector` behaviorally isomorphic to `BigQueryConnector`
  (same spec obligations, same error wording shape) with
  `name = "snowflake"` and its own `BALT_SNOWFLAKE_*` settings.
- Only users who install `[snowflake]` pay the SDK's dependency weight;
  core installs stay `pyarrow` + `pydantic-settings`.

**Non-Goals:**

- No Snowflake-specific features: streams/tasks, Snowpipe, external
  tables, `RESULT_SCAN`, query-tagging, or multi-statement batches are out
  of scope.
- No `balt.writers.snowflake` destination; destinations remain
  Iceberg/Delta/files.
- No module-level `schemas.py` `StreamSpec` constants — bindings are
  caller-declared like postgres/redshift/bigquery.
- No shared warehouse base-class refactor of `bigquery` — the connector
  protocol is structural; duplication is cheaper than coupling two specs.

## Decisions

1. **Package layout mirrors `bigquery`**: `src/balt/connectors/snowflake/`
   with `__init__.py` (re-exports `SnowflakeConnector`,
   `SnowflakeSettings`, `SnowflakeStream`), `connector.py`, `README.md`,
   `CHANGELOG.md`. The contract gate discovers the class structurally.
2. **Extra naming**: `snowflake = ["snowflake-connector-python>=3.0"]`
   added to `[project.optional-dependencies]` and to `all`. The lazy
   import failure message names `balt-etl[snowflake]` (spec
   requirement).
3. **Configuration**: `SnowflakeSettings(BaseSettings,
   env_prefix="BALT_SNOWFLAKE_")` with `account`, `user`, `password`,
   `database`, `schema`, `warehouse`, `role` fields whose descriptions
   name the env vars. Constructor arguments override the settings class.
   Credentials never appear in code or fixtures; authentication is
   straight user/password for the connector (key-pair/SSO auth is whatever
   the SDK supports through the same kwargs — out of scope to plumb
   individually).
4. **Stream binding**: `SnowflakeStream(spec, table, time_column)` where
   `table` is `schema.table` (database defaults to the configured
   database; `db.schema.table` overrides). Each identifier part is
   validated against `` [A-Za-z_][A-Za-z0-9_]* `` and double-quoted, so a
   table name can never inject SQL — parameters bind values only.
5. **Query composition**: `SELECT` of exactly `spec.schema.names`, `WHERE
   time_column >= %s AND time_column < %s` with tz-aware UTC Python
   `datetime` bindings (qmark paramstyle), `ORDER BY` on
   `spec.primary_key` falling back to `(time_column, first-column
   tie-breaker)` for deterministic reruns. Timestamp columns are declared
   `pa.timestamp("us", tz="UTC")`; the README documents that the source
   column should be `TIMESTAMP_LTZ`/`TIMESTAMP_TZ` (or that `TIMESTAMP_NTZ`
   values are read as UTC).
6. **Batching**: `cursor.fetchmany(10_000)` loops materialize rows as
   dicts of declared columns and emit
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)`. The first
   fetch happens before the first yield, so a missing declared column
   raises the drift `ValueError` with zero batches emitted.
7. **Error translation**: missing extra → `ImportError` naming
   `balt-etl[snowflake]`; SDK connect/query errors chain the original
   exception (`from exc`) with a `snowflake ...` prefix; a missing table
   or column maps to the same drift-style `ValueError` naming stream,
   table, and column.
8. **Contract gate seam**: the connector accepts an optional
   `connect=` keyword (default: build the real `snowflake.connect`), so
   tests inject a fake connection/cursor and never need credentials or
   network — same rationale as `BigQueryConnector.client_factory`.

## Risks / Trade-offs

- **Dependency weight**: `snowflake-connector-python` is large (cryptography,
  pyOpenSSL transitively) — but only for `[snowflake]` installs; core
  stays untouched.
- **Timestamp semantics**: Snowflake's three timestamp types differ on
  tz handling. Mitigation: bind tz-aware UTC datetimes, declare UTC
  Arrow timestamps, and document the recommended source column type in
  the README.
- **No live integration test**: no public Snowflake container exists for
  compose, so verification is the mocked five-case suite + contract gate
  (same as bigquery/redshift).

## Migration / Follow-ups

None for existing connectors. `pyproject.toml` `all` extra and the
top-level README install section gain `snowflake`.

## Open Questions

None.
