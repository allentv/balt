# 0001. Core dependency policy

Date: 2026-12-26

## Status

Accepted — amends the previous "pyarrow-only core dependencies" rule.

## Context

AGENTS.md required core dependencies in `pyproject.toml` to stay limited to
`pyarrow>=17.0.0`. The five new HTTP connectors (slack, zuora, buildkite,
fireworks, jira) resolve credentials from `BALT_*` environment variables with
constructor overrides, and the review found that these env vars were not
surfaced through a typed, IDE-discoverable class.

`pydantic` was present only as a transitive lock entry (via the iceberg
extra); `pydantic-settings` was absent entirely. An optional extra cannot
carry the feature: connector modules must import the settings class
unconditionally, so it has to be a core dependency. Options considered:

1. Add `pydantic-settings>=2.6` to core deps and amend the rule. **(chosen)**
2. Add `pydantic>=2` only with a hand-rolled `from_env()` — same rule
   conflict, re-implements what `BaseSettings` already does.
3. Keep constructor/env resolution as-is — rejected by the maintainers'
   explicit request for typed env-var settings.

## Decision

Core dependencies are `pyarrow>=17.0.0` **and** `pydantic-settings>=2.6`.
Pydantic is reserved for untrusted input (environment configuration via
per-connector `BaseSettings` classes); the HTTP transport remains
standard-library only, and no HTTP client library may enter core deps.

## Consequences

- `uv.lock` carries `pydantic-settings` (+ `python-dotenv`) for every install.
- Each connector exposes a `<X>Settings` class whose field descriptions name
  the exact env vars; missing-config errors are translated to keep the
  pre-existing error wording.
- Any further core dependency requires a new ADR amending this one.
- Enforced by AGENTS.md "Project Boundaries & Licensing".
