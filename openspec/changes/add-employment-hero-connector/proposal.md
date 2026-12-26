# Proposal

## Why

Employment Hero is the system of record for a tenant's employee roster and
leave requests, but balt has no Employment Hero source: teams must export
HR data manually before balt can load it. This change adds a connector
that extracts window-bounded, fixed-schema streams from the Employment
Hero HR API so pipelines can load employee and leave-request data into
Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/employment_hero/` with the
  standard connector layout: `__init__.py` re-exporting
  `EmploymentHeroConnector`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md` (the fixed-schema SaaS API pattern of the buildkite/
  ashby connectors — module-level `StreamSpec` constants, no
  caller-declared bindings).
- `EmploymentHeroConnector` implements the structural Connector protocol
  with two fixed streams:
  - `employees` — `GET /v1/organisations/{organisation_id}/employees`
    projected onto declared employee columns, windowed half-open
    `[start, end)` on `updated_at` (the only time field the employee
    object exposes), with an `updated_since` server-side pre-filter;
  - `leave_requests` — `GET /v1/organisations/{organisation_id}/leave_requests`
    projected onto declared leave-request columns, windowed half-open on
    the immutable `created_at`, with `submitted_from`/`submitted_to`
    date-granular server-side pre-filters.
  Both streams re-check every record against the exact half-open window
  client-side (the pre-filter never decides membership), page
  deterministically with `page_index`/`item_per_page=100` until the
  documented terminal condition, de-duplicate by `id`, sort rows by
  `(time, id)`, and emit 10,000-row batches.
- Authentication via the OAuth 2.0 **refresh-token grant** against
  `https://oauth.employmenthero.com/oauth2/token` (verified: Employment
  Hero documents authorization-code + PKCE, NOT client-credentials — a
  long-lived refresh token provisioned out of band is exchanged for a
  15-minute access token once per `extract()`), configured through
  `BALT_EMPLOYMENT_HERO_CLIENT_ID`, `BALT_EMPLOYMENT_HERO_CLIENT_SECRET`,
  `BALT_EMPLOYMENT_HERO_REFRESH_TOKEN`, and
  `BALT_EMPLOYMENT_HERO_ORGANISATION_ID` (constructor arguments win);
  config errors name the environment variable and failures raise chained
  errors.
- HTTP uses only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  SDK, therefore no new `balt-etl[employment-hero]` extra** — nothing
  changes in `pyproject.toml`.
- Unit tests in `tests/test_employment_hero_connector.py` with a mocked
  transport, covering the five required cases plus URL/query
  construction, boundary filtering, pagination termination, de-duplication,
  the refresh-token request shape, and config precedence; plus an
  `EmploymentHeroConnector` factory registered in the contract gate
  (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/employment-hero` — window-bounded extraction from the
  Employment Hero HR API: window semantics on the streams' time fields,
  fixed stream schemas and projection, deterministic offset pagination,
  refresh-token configuration and authentication, zero-row streams,
  deterministic reruns, rate-limit and failure translation, and
  schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window/projection
  rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all (stdlib `urllib` transport, pydantic-settings already
  core), so even `[project.optional-dependencies]` is untouched — there
  is no optional extra to declare.
- **Files:** new `src/balt/connectors/employment_hero/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_employment_hero_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
