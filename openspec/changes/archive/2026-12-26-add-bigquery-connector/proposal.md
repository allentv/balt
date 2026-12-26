# Proposal

## Why

BigQuery is one of the most widely used cloud analytics databases, yet balt
pipelines cannot extract from it: there is no connector, and its
service-account authentication cannot be implemented with the standard
library alone, which the current dependency policy appears to forbid.

## What Changes

- Add a `bigquery` source connector: caller-declared `BigQueryStream`
  bindings (dataset id, table, window time column), spec-driven projection
  (`SELECT` of exactly the declared columns, never `SELECT *`), a parameterized
  half-open `[start, end)` window predicate, deterministic `ORDER BY`
  emission, and batches of 10,000 rows.
- Resolve configuration through a `BigQuerySettings` class
  (`BALT_BIGQUERY_*`: default project, query location) with constructor
  overrides; credentials come from Application Default Credentials
  (`GOOGLE_APPLICATION_CREDENTIALS`), never hardcoded.
- Load the BigQuery client SDK lazily behind a new `bigquery` optional
  extra; using the connector without the extra raises an error naming
  `balt-etl[bigquery]`.
- Amend the dependency policy (new ADR amending ADR 0001, plus the
  matching AGENTS.md boundary): cloud SDKs are permitted **inside a single
  connector package behind a lazily imported optional extra** — the same
  isolation the writers already use for destination SDKs. Core stays
  `pyarrow` + `pydantic-settings`; balt's own HTTP transport stays
  standard-library only.
- Add `bigquery` to `[project.optional-dependencies]` and to `all`;
  register the connector in the contract gate with a fake-client factory.

## Capabilities

### New Capabilities

- `connectors/bigquery` — window-bounded extraction from BigQuery tables:
  window semantics, settings/env configuration, zero-row streams,
  deterministic reruns, lazy optional-SDK and connection failure
  translation, schema-drift rules (undeclared source columns dropped;
  declared column missing raises with zero batches).

### Modified Capabilities

- None. SPEC.md is unchanged: the connector implements the existing
  `Connector` protocol, `stream-schema-projection`, and window semantics
  as already specified.

## Impact

- **SPEC.md: not affected.** No protocol obligations change; this adds a
  conforming implementation only.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the `release` capability; this change only
  adds the `bigquery` extra (and folds it into `all`).
- **Dependency policy: affected.** ADR 0001 and the AGENTS.md connector
  boundary are amended to allow source-connector cloud SDKs behind lazily
  imported optional extras; no new core dependency is introduced.
- **Files:** new `src/balt/connectors/bigquery/`,
  `tests/test_bigquery_connector.py`, contract-gate factory entry,
  `pyproject.toml` extras, `docs/adr/0003-*`, `AGENTS.md`.
- The companion `add-redshift-connector` change carries the other half of
  this scope (Redshift uses only the psycopg wire protocol and needs no
  policy amendment).
