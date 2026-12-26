# Proposal

## Why

PostHog is the system of record for open-source product analytics, but balt
has no PostHog source: teams that want events and active-user counts next to
their warehouse data must write bespoke HogQL scripts and re-implement
pagination, window semantics, and idempotent reruns by hand.

## What Changes

- New connector package `src/balt/connectors/posthog/` with the standard
  layout (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `PostHogConnector`, implementing
  the structural Connector protocol.
- Two fixed-schema streams extracted from PostHog's Query API
  (`POST {host}/api/environments/{project_id}/query/` with a
  `HogQLQuery` body, `Authorization: Bearer <personal API key>`):
  - `events` — raw event rows (`uuid`, `timestamp`, `event`,
    `distinct_id`, nullable `session_id` from `properties.$session_id`, and
    the `properties` bag as compact JSON), windowed and paginated by
    keyset on `(timestamp, uuid)`;
  - `active_users` — daily active users per project
    (`SELECT toDate(timestamp), uniq(distinct_id) … GROUP BY day`).
- Window mapping: both streams build their HogQL predicate solely from
  `ExtractWindow` (literal UTC bounds, never `now()` or wall clock), and
  every row is re-filtered client-side so only rows whose timestamp falls in
  the half-open interval `[start, end)` (for `active_users`: whose day's
  UTC midnight does) are emitted. `events` paginates with a keyset cursor
  (`timestamp >` last seen) with client-side boundary dedupe — PostHog
  rejects `OFFSET` for personal API keys — up to the API's per-query row
  cap.
- Fixed explicit `pa.Schema` per stream (`timestamp`/`event_date` tz-aware
  UTC or `date32`, `partition_by=("event_date",)`, default
  `overwrite_partition`); responses are projected to exactly the declared
  fields and undeclared response fields never appear in output.
- Configuration via constructor arguments falling back to
  `BALT_POSTHOG_API_KEY` and `BALT_POSTHOG_PROJECT_ID`, plus the optional
  `BALT_POSTHOG_HOST` (default `https://us.i.posthog.com`; EU Cloud and
  self-hosted supported), loaded through a `pydantic-settings` `BaseSettings`
  class; HTTP via the standard library.
- Unit tests in `tests/test_posthog_connector.py` covering the five
  mandated cases with HTTP mocked against sanitized fixtures, plus a
  `_posthog_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/posthog` — window-bounded extraction of PostHog events and
  daily active-user counts as fixed-schema streams, covering window
  semantics (exact half-open boundaries), keyset pagination without OFFSET,
  projection and schema-drift rules, configuration (including regional and
  self-hosted hosts), deterministic ordering, zero-row windows, and Query
  API error behavior.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector is
  a conforming implementation of the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract as written.
- **Package version in pyproject.toml: not affected.** Version bumps happen
  through the release workflow (one feature release covers all new
  connectors); this change adds no optional extra — HTTP and JSON use only
  the standard library — so `pyproject.toml` is untouched.
- **Files:** new `src/balt/connectors/posthog/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`), new `tests/test_posthog_connector.py`, and a
  `_posthog_contract_case` factory in
  `tests/test_connector_contract_gate.py`. `contracts.py`, `testing.py`,
  writers, and `pyproject.toml` are untouched.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  no SDK or HTTP library is added.
