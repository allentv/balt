# Design

## Context

BigQuery exposes no PostgreSQL-compatible endpoint, so the `postgres`/
`redshift` pattern does not transfer. Extraction goes through the BigQuery
SQL REST surface via `google-cloud-bigquery`'s `Client.query()`. Two
constraints shape this change:

1. **AGENTS.md currently bans cloud SDKs inside connector modules.** The
   rule was written for destination SDKs (Iceberg/Delta, which live in
   `balt.writers`); read literally it forbids any BigQuery client. Auth
   (service-account JWT signing / ADC refresh) cannot be done with the
   standard library alone — `google-auth` is required.
2. **ADR 0001** fixes core deps at `pyarrow` + `pydantic-settings` with a
   standard-library HTTP transport; any new dependency policy needs an ADR.

## Goals / Non-Goals

**Goals:**

- Window-bounded, spec-projected extraction from BigQuery tables with the
  same five-case behavior as every other connector.
- A dependency-policy amendment that is *narrow*: cloud SDKs allowed only
  inside one connector package, only behind an optional extra, only
  imported lazily — preserving "core stays pyarrow-only" for all modules
  except that connector's own `connector.py`.

**Non-Goals:**

- No BigQuery Storage API (readArrow) streaming — the SQL interface is
  sufficient for windowed batches and keeps the seam mockable.
- No load/EXPORT jobs, no writes: connectors are read-only by contract.
- No `balt.writers.bigquery` destination; destinations remain Iceberg/Delta/files.
- No module-level `StreamSpec` constants: tables are customer-specific,
  streams are caller-declared (postgres house pattern).

## Decisions

1. **Lazy SDK import behind a `bigquery` extra**
   (`google-cloud-bigquery>=3.x`, transitively `google-auth`), imported in
   a `_client()` helper; missing import raises `ImportError` naming
   `balt-etl[bigquery]`. This pattern is already proven by `postgres`
   (psycopg) and required by the spec's optional-dependency scenario.
2. **ADR 0003 amends ADR 0001** and the AGENTS.md connector boundary:
   cloud SDKs are forbidden in `balt/__init__.py`, `contracts.py`,
   `testing.py`, and all non-connector modules; permitted inside a single
   `balt/connectors/<name>/` package behind an optional extra with a lazy
   import. Writers keep their existing rule unchanged.
3. **Package layout**: `src/balt/connectors/bigquery/` with `__init__.py`,
   `connector.py`, `README.md`, `CHANGELOG.md`.
4. **Configuration**: `BigQuerySettings(BaseSettings,
   env_prefix="BALT_BIGQUERY_")` with `project` and `location` fields whose
   descriptions name the env vars (ADR 0001 consequence). Constructor
   arguments override the settings class; credentials come only from ADC —
   no key-file plumbing in balt (operators set
   `GOOGLE_APPLICATION_CREDENTIALS` or use the attached service account).
5. **Stream binding**: `BigQueryStream(spec, table, time_column)` where
   `table` is `dataset.table` (project defaults to the configured project,
   or `project.dataset.table` to override). Quoted with backticks; each
   identifier part validated against `` [A-Za-z0-9_] `` so a table name can
   never inject SQL — parameters are used for values only.
6. **Query composition**: `SELECT` of exactly `spec.schema.names`, `WHERE
   time_column >= @balt_start AND time_column < @balt_end` with
   `ScalarQueryParameter` TIMESTAMP bindings, `ORDER BY` on
   `spec.primary_key` or `(time_column, first-column tie-breaker)`.
   `job_config.use_query_cache = False` so reruns hit the source, and
   `allow_bigquery=True`-style defaults are not needed (SELECT only).
7. **Batching**: iterate `query_job.result()` rows (page iterator),
   materialize dicts of declared columns, emit
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` every 10,000
   rows. `BigQuery` returns `Row` objects with `dict(row)` semantics;
   missing declared columns surface as `KeyError` → translated to the
   drift `ValueError` before any batch leaves the generator (the first
   fetch happens before the first yield).
8. **Error translation**: connect/auth/query errors chain the SDK
   exception (`from exc`); `NotFound` on the table maps to the same
   drift-style message as a missing column. `google.api_core` exceptions
   arrive via the same lazy import as the client.
9. **Contract gate**: a `_bigquery_contract_case` factory injects a fake
   `Client` seam — the connector accepts an optional `client_factory=`
   keyword (default: build the real client from settings), so tests never
   need ADC or network. This mirrors how postgres tests patch
   `psycopg.connect`, but as an explicit constructor seam since patching
   inside the SDK is brittle.

## Risks / Trade-offs

- **Dependency weight**: `google-cloud-bigquery` pulls `google-api-core`,
  `protobuf`-adjacent packages — but only for users who install
  `[bigquery]`; core installs are untouched.
- **Policy precedent**: ADR 0003 must be narrow or every future connector
  will smuggle SDKs in. Mitigation: the ADR names the exact allowed locus
  (one package, lazy import, optional extra) and AGENTS.md states it.
- **Query parameter typing**: BigQuery infers `@balt_start` type from the
  bound TIMESTAMP parameter; on a DATE-partitioned column comparison still
  works (DATE vs TIMESTAMP coerces), documented in the README.
- **No live integration test**: mocked-client five-case suite + contract
  gate; no public BigQuery container exists for compose.

## Migration / Follow-ups

None for existing connectors. `pyproject.toml` `all` extra and top-level
README install section gain `bigquery`.
