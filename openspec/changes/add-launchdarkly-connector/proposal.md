# Proposal

## Why

Feature-flag configuration, environment setup, and change history are core
operational data for teams running LaunchDarkly, but balt has no LaunchDarkly
source: teams must export flags and audit events manually (dashboard exports
or one-off scripts) before balt can load them. This change adds a connector
that extracts window-bounded, fixed-schema streams from the LaunchDarkly REST
API so pipelines can load flag, environment, and audit-log data into Iceberg,
Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/launchdarkly/` with the standard
  connector layout: `__init__.py` re-exporting `LaunchDarklyConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the fixed-schema
  SaaS API pattern of the buildkite/auth0/cursor connectors — module-level
  `StreamSpec` constants, no caller-declared bindings).
- `LaunchDarklyConnector` implements the structural Connector protocol with
  three fixed streams:
  - `flags` — `GET /api/v2/flags/{projectKey}` paged with `limit`/`offset`
    under `LD-API-Version: 20240415`, projected onto declared flag columns
    (key, name, kind, creation time, tags/variations/per-environment
    configuration as canonical JSON), windowed half-open `[start, end)` on the
    flag's `creationDate` (epoch milliseconds);
  - `environments` — the current configuration of every environment whose
    resource has at least one audit event inside the window. Environment
    objects carry no timestamp field of their own (verified against the
    OpenAPI schema), so the window comes from the audit log:
    `GET /api/v2/auditlog?spec=proj/<projectKey>:env/*` with `after`/`before`
    epoch-ms bounds derived only from the window, then joined (by environment
    key parsed from resource specifiers) against
    `GET /api/v2/projects/{projectKey}/environments`; the row carries the
    environment's latest in-window audit time as `changed_at`;
  - `audit_events` — `GET /api/v2/auditlog` with `after=<start-1ms>` /
    `before=<end>`, `limit=20` pages followed through `_links.next`,
    projected onto declared audit columns (id, date, kind, descriptions,
    member/token actor fields, target specifiers, `accesses` as canonical
    JSON), with an exact client-side half-open re-check on each entry's
    epoch-ms `date`.
- Both audit-backed requests send bounds computed solely from
  `ExtractWindow` (never wall clock); all three streams buffer the whole
  window, sort deterministically (`key` for flags/environments,
  `(date, id)` for audit events), and emit 10,000-row batches.
- Configuration via `BALT_LAUNCHDARKLY_API_TOKEN` and
  `BALT_LAUNCHDARKLY_PROJECT_KEY` (constructor arguments win), loaded through
  a `pydantic-settings` `BaseSettings` class; authentication sends the raw
  access token in the `Authorization` header (no Bearer prefix, per the
  LaunchDarkly docs); HTTP via the standard library behind an injectable
  transport seam.
- Unit tests in `tests/test_launchdarkly_connector.py` with a mocked
  transport, covering the five required cases plus audit-bound construction
  (`after = start − 1 ms`), the environment/audit join, pagination
  termination, config precedence, and batch flush; plus a
  `LaunchDarklyConnector` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/launchdarkly` — window-bounded extraction from the
  LaunchDarkly REST API: window semantics (half-open on `creationDate`,
  audit `date`, and the audit-correlated `changed_at` for environments),
  fixed stream schemas and projection rules, audit-log pagination and
  bound construction, environment change-window joining, token/project
  configuration, zero-row streams, deterministic reruns, and API failure
  translation.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window/projection rules
  as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all (stdlib `urllib` transport, `pydantic-settings` already
  core), so `[project.optional-dependencies]` is untouched — there is no
  `launchdarkly` extra to declare (ADR 0003 is not triggered).
- **Files:** new `src/balt/connectors/launchdarkly/` (`__init__.py`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_launchdarkly_connector.py`, and the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no optional
  extra is proposed.
