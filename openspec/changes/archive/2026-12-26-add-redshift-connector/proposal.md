# Proposal

## Why

balt can extract from self-hosted PostgreSQL but not from the managed
databases that cloud teams actually run: AWS Redshift and Google BigQuery
have no path into balt pipelines today, and operators must export manually
before balt can load them.

## What Changes

- Add a `redshift` source connector that reuses the `postgres` house pattern
  (caller-declared `RedshiftStream` bindings, spec-driven projection,
  half-open window predicate) over the psycopg wire protocol, with
  `BALT_REDSHIFT_DSN` configuration and a `redshift` install extra.
- Add a `bigquery` source connector that extracts window-bounded,
  spec-projected query results via the BigQuery client SDK behind a lazy
  `bigquery` optional extra, configured through `BALT_BIGQUERY_*` settings
  and Application Default Credentials.
- Amend the dependency policy (ADR, amending ADR 0001) to allow cloud SDKs
  **inside a single connector package behind an optional extra, imported
  lazily** — the same isolation rule the writers already follow for
  destination SDKs. This is required because BigQuery service-account auth
  and result decoding cannot be done with the standard library alone.
- Add `redshift` and `bigquery` to `[project.optional-dependencies]` and
  to the `all` extra; register both connectors in the contract gate.
- Document managed-Postgres DSN recipes (RDS, Cloud SQL, Azure Database for
  PostgreSQL) in the existing postgres README — no code change for those.

Managed Postgres/MySQL offerings (RDS, Aurora, Cloud SQL, Azure DB for
PostgreSQL) need **no new connector**: they are wire-compatible with the
existing `postgres` connector and are covered by documentation only.

## Capabilities

### New Capabilities

- `connectors/redshift` — window-bounded extraction from Redshift tables:
  window semantics, configuration, zero-row streams, deterministic reruns,
  driver/connection failure translation, schema-drift rules.
- `connectors/bigquery` — window-bounded extraction from BigQuery tables:
  the same obligations plus settings-class configuration and lazy optional
  SDK loading.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: both connectors
  implement the existing `Connector` protocol and `stream-schema-projection`
  rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the new connectors are
  conforming implementations of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the `release` capability; this change only
  adds optional extras (`redshift`, `bigquery`, extended `all`).
- **Dependency policy: affected.** ADR 0001 (and the matching AGENTS.md
  boundary) is amended to permit source-connector SDKs behind lazily
  imported optional extras; core dependencies stay `pyarrow` +
  `pydantic-settings` and the HTTP transport stays standard-library only.
- **Files:** new `src/balt/connectors/redshift/`, `src/balt/connectors/bigquery/`,
  `tests/test_redshift_connector.py`, `tests/test_bigquery_connector.py`,
  contract-gate factory entries, `pyproject.toml` extras, `docs/adr/0003-*`,
  `AGENTS.md`, postgres `README.md` (DSN recipes).
