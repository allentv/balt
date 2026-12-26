# Design

## Context

The `postgres` connector (spec: `openspec/specs/connectors/postgres/spec.md`)
already implements the full relational extraction pattern: caller-declared
`PostgresStream` bindings, spec-driven projection via `psycopg.sql`,
parameterized half-open windows, named server-side cursors, 10,000-row
batches, and driver-error translation. Redshift speaks the PostgreSQL wire
protocol, so psycopg 3 connects to it unchanged (DSN with `sslmode=require`,
port 5439). See proposal.md for motivation.

## Goals / Non-Goals

**Goals:**

- A `RedshiftConnector` that is behaviorally isomorphic to
  `PostgresConnector` (same spec obligations, same error wording shape)
  with `name = "redshift"` and its own `BALT_REDSHIFT_DSN`.
- Zero new runtime dependencies: reuse the psycopg driver.

**Non-Goals:**

- No Redshift-specific features: spectrum/external tables, late-binding
  views, SORTKEY/ZORDER hints, and `DISTKEY` metadata are out of scope.
- No shared `RelationalConnector` base class refactor of `postgres` — the
  connector protocol is structural and duplicated ~150 lines is cheaper
  than a premature abstraction that couples two specs.
- No `schemas.py`: like postgres, streams are caller-declared (Redshift
  tables are customer-specific); no module-level `StreamSpec` constants.

## Decisions

1. **Package layout mirrors `postgres`**: `src/balt/connectors/redshift/`
   with `__init__.py` (re-exports only), `connector.py`, `README.md`,
   `CHANGELOG.md`. Contract gate discovers `RedshiftConnector` structurally.
2. **Extra naming**: new `redshift = ["psycopg[binary]>=3.1"]` extra, and
   `all` gains it. The ImportError message names `balt-etl[redshift]`
   (spec requirement), even though the underlying wheel is the same as the
   postgres extra — users install by the database they recognize.
3. **Query composition** copies the postgres approach with
   `psycopg.sql`: projection of `spec.schema.names`, `relation` split on
   `.`, `%s`-parameters for `(start, end)`, `ORDER BY` on
   `spec.primary_key` falling back to `(time_column, first-column tie-breaker)`.
4. **Named server-side cursors**: Redshift supports `DECLARE ... CURSOR`
   through psycopg; batches stream via `fetchmany(10_000)` exactly as
   postgres does.
5. **Error translation**: missing extra → `ImportError` naming
   `balt-etl[redshift]`; `psycopg.Error` on connect → `ConnectionError`
   chained; `UndefinedColumn`/`UndefinedTable` → `ValueError` naming the
   stream, relation, and the drift hint, raised before any batch.
6. **Divergences from postgres** are only identifiers: `name = "redshift"`,
   `_DSN_ENV = "BALT_REDSHIFT_DSN"`, error prefixes `redshift ...`.

## Risks / Trade-offs

- **Duplication with `postgres`** (~150 lines): accepted; each connector's
  spec stays independently evolvable, matching the repo's one-folder-per-
  source convention.
- **Redshift quirks** (e.g. no `RETURNING`, parameter typing on some
  versions): the connector only emits `SELECT ... WHERE ... ORDER BY`,
  which is fully supported; timestamp parameters are sent as Python
  `datetime`s with UTC tz like postgres.
- **No live integration test**: unit tests mock psycopg (same seam as
  postgres tests); an `@pytest.mark.integration` compose service for
  Redshift is not available (no public Redshift container), so the
  contract gate + mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; managed-Postgres DSN recipes land
in the postgres README (docs-only, same change).
