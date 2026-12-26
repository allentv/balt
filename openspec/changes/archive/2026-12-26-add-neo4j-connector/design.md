# Design

## Context

The `postgres`/`redshift` connectors (specs:
`openspec/specs/connectors/postgres/spec.md`,
`openspec/specs/connectors/redshift/spec.md`) implement the relational
extraction pattern: caller-declared stream bindings, SQL projection of exactly
the declared columns, parameterized half-open windows, deterministic
`ORDER BY`, 10,000-row batches, and driver-error translation. Neo4j has no
SQL: Cypher cannot project an arbitrary caller-supplied column list through a
`SELECT` list computed at runtime the way `psycopg.sql` does, node properties
are schemaless (a declared property may simply not exist on a node), and
there is no relational "column missing" error to catch. See proposal.md for
motivation. The installed driver is `neo4j` 6.x (`GraphDatabase.driver(uri,
auth=...)`).

## Goals / Non-Goals

**Goals:**

- A `Neo4jConnector` behaviorally isomorphic to the relational connectors
  (same spec obligations, same error wording shape) with `name = "neo4j"`
  and its own `BALT_NEO4J_*` configuration.
- Guaranteed zero-batch behavior on schema drift: a declared property
  missing from any node in the window raises before the main query runs.
- Injection-safe identifiers without restricting legal label/property names.

**Non-Goals:**

- No Cypher expression, relationship, or path streams — only single node
  labels with one time property.
- No schema introspection: streams stay caller-declared (no `schemas.py`),
  matching postgres/redshift.
- No query builder library or identifier allow-list validation; backtick
  escaping is sufficient for Cypher identifiers.
- No shared `RelationalConnector` base-class refactor — the connector
  protocol is structural and duplication stays cheaper than coupling specs.

## Decisions

1. **Package layout mirrors `postgres`/`redshift`**: `src/balt/connectors/neo4j/`
   with `__init__.py` (re-exports `Neo4jConnector`, `Neo4jStream` only),
   `connector.py`, `README.md`, `CHANGELOG.md`. The contract gate discovers
   `Neo4jConnector` structurally.
2. **Identifier quoting**: `_quote()` backtick-quotes label, time property,
   and RETURN/ORDER BY aliases, doubling embedded backticks (the standard
   Cypher escape). This is injection-safe and accepts any name, so no regex
   validation is needed.
3. **Two queries per extract, one session**: a validation query first —
   `UNWIND $balt_columns AS c ... RETURN count(*) AS bad,
   collect(DISTINCT c) AS missing` over nodes missing a declared property —
   then the main query projecting `n.\`col\` AS \`col\`` for each declared
   column. The validation query is issued before the main query in the same
   session, so a `bad > 0` result raises `ValueError` naming stream, label,
   and missing columns with zero batches and zero main-query runs. An
   aggregate over zero rows still returns one row (`bad = 0`), which is
   handled; a non-existent label simply matches zero nodes.
4. **Window and column parameters**: `$balt_start`/`$balt_end` carry the
   tz-aware UTC `ExtractWindow` datetimes, `$balt_columns` the declared
   column names — identical parameters for both queries. Half-open predicate
   `>= $balt_start AND < $balt_end`.
5. **Deterministic ORDER BY** uses `spec.primary_key`, else
   `(time_property, first declared column)`, deduplicated, referencing the
   projected aliases — same rule as the postgres/redshift `_query`.
6. **Lazy driver, eager configuration**: `_driver()` imports
   `neo4j.GraphDatabase` (and the exception classes) on first extract,
   raising `ImportError` naming `balt-etl[neo4j]` when missing; URI/auth
   resolve from constructor → environment → `bolt://localhost:7687` default
   and missing user/password raises `ValueError` naming the env var(s) —
   both before any driver object is created. The driver and session are
   opened per extract and closed via context managers on every path,
   including validation failure (the extract body is a generator, so
   `with driver, driver.session() as session:` spans consumption and closes
   on exhaustion, error, or abandonment).
7. **Value normalization**: `neo4j.time.DateTime` is not a `datetime`
   subclass, so any record value exposing a callable `to_native()` is
   converted first; rows then go through
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` in
   10,000-row batches, with only declared columns read from each record.
8. **Error translation**: missing extra → `ImportError` naming
   `balt-etl[neo4j]`; `neo4j.exceptions.Neo4jError` or `DriverError`
   (verified in 6.x: `ServiceUnavailable`/`SessionExpired` derive from
   `DriverError`, `AuthError` from `Neo4jError` — they are siblings, not
   parent/child) from driver creation → `ConnectionError("neo4j connection
   failed: ...")`, from either query → `ConnectionError("neo4j query
   failed: ...")`, chained; validation `bad > 0` → `ValueError` naming
   stream/label/columns, raised before the main query.

## Risks / Trade-offs

- **Validation costs one extra query per extract**: accepted; the alternative
  (letting `from_pylist` fail on NULL-fills) would violate the zero-batch
  drift rule, and the aggregate is cheap server-side.
- **Validation runs when the stream is consumed**, not when `extract()` is
  called — config and import errors are eager (raised at call time), while
  query behavior surfaces on first iteration. This keeps the session/driver
  lifetime bound to the generator's context managers with no leak paths.
- **ORDER BY references projected aliases**, so `time_property` should be a
  declared column (it is the window property); a stream that does not
  declare it fails server-side with a chained `ConnectionError` rather than
  silently ordering wrong.
- **No live integration test**: unit tests fake `GraphDatabase.driver` (same
  seam as the other connectors); no public Neo4j testcontainer is stood up,
  so the contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory and archives the change.
