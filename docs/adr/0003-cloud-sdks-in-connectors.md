# 0003. Cloud SDKs inside connector packages

Date: 2026-12-26

## Status

Accepted — amends ADR 0001 "Core dependency policy" and the connector
boundary in AGENTS.md "Project Boundaries & Licensing".

## Context

AGENTS.md forbids importing cloud SDKs inside `src/balt/__init__.py`,
`src/balt/contracts.py`, `src/balt/testing.py`, **or connector modules**.
That clause was written for destination SDKs (Iceberg/Delta, which live in
`balt.writers` behind extras), but read literally it blocks every source
connector that needs a cloud API.

The new `bigquery` connector is the forcing case: BigQuery authentication
is service-account JWT signing / Application Default Credentials refresh,
which cannot be implemented with the standard library alone, and the SQL
result surface (typed rows, page iteration, error taxonomy) is shipped and
maintained by `google-cloud-bigquery`. ADR 0001 already fixes core
dependencies at `pyarrow` + `pydantic-settings` and keeps balt's own HTTP
transport standard-library only; neither is affected by an optional extra.

Options considered:

1. Allow cloud SDKs inside a single connector package behind a lazily
   imported optional extra. **(chosen)** — mirrors the proven psycopg
   pattern in `postgres`/`redshift` and the writers' extras isolation.
2. Hand-roll REST + JWT signing in the connector — rejected: re-implements
   crypto and auth refresh that `google-auth` already maintains, with a
   worse security review story.
3. Keep the ban absolute — rejected: it makes BigQuery (and any other
   SDK-only source) unbuildable, which the maintainers did not intend when
   the rule was written for destinations.

## Decision

Cloud SDKs are **forbidden** in `src/balt/__init__.py`,
`src/balt/contracts.py`, `src/balt/testing.py`, and in every module except
a connector's own package. They are **permitted** inside a single
`src/balt/connectors/<name>/` package when all of the following hold:

- the SDK is declared as an optional extra in `pyproject.toml`
  (`[project.optional-dependencies]`), never a core dependency;
- the import is lazy (inside a function), so importing the connector
  package and the rest of balt never loads the SDK;
- missing-extra errors name the install target (`balt-etl[<extra>]`);
- only that connector's tests depend on the SDK.

Core dependencies remain `pyarrow>=17.0.0` and `pydantic-settings>=2.6`
per ADR 0001; balt's own HTTP transport remains standard-library only.
Writers keep their existing rule (destination SDKs in `balt.writers`
behind extras) unchanged. Any new core dependency still requires a new
ADR amending ADR 0001.

## Consequences

- `bigquery` ships as `balt-etl[bigquery]` (`google-cloud-bigquery`),
  imported lazily; core installs and every other connector stay
  pyarrow-only.
- AGENTS.md's connector boundary is reworded to match: "never import cloud
  SDKs in core modules; a connector package may use one behind an optional
  extra with a lazy import."
- Future SDK-backed connectors (MySQL/SQL Server drivers, Neo4j, etc.)
  follow the same pattern without a new ADR.
