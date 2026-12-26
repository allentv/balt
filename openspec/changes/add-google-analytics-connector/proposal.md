# Proposal

## Why

Product and marketing analytics live in Google Analytics 4, but lakehouse
teams have no way to land GA4 metrics next to their other data — balt has no
Google Analytics source, so teams fall back to manual CSV exports or
one-off scripts that re-implement windowing and idempotency every time.

## What Changes

- New connector package `src/balt/connectors/google_analytics/` with the
  standard layout (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `GoogleAnalyticsConnector`,
  implementing the structural Connector protocol.
- Three fixed-schema streams extracted from the GA4 Data API `runReport`
  endpoint (`POST https://analyticsdata.googleapis.com/v1beta/properties/{propertyId}:runReport`):
  - `events` — daily event counts by event name (dimensions `date`,
    `eventName`; metric `eventCount`);
  - `sessions` — daily session and page-view totals (dimension `date`;
    metrics `sessions`, `screenPageViews`);
  - `active_users` — daily active and new users (dimension `date`; metrics
    `activeUsers`, `newUsers`).
- Window mapping: `extract()` builds a `dateRanges` start/end date pair
  solely from `ExtractWindow` (inclusive over-fetch of the boundary days),
  then re-filters every row client-side so only rows whose `event_date`
  (UTC midnight of the reported day) falls in the half-open interval
  `[start, end)` are emitted; pagination follows `limit`/`offset` until
  `rowCount` rows have been read, with rows emitted in a stable
  deterministic order.
- Fixed, explicit `pa.Schema` per stream (`event_date` as `date32`,
  `partition_by=("event_date",)`, default `overwrite_partition`); responses
  are projected to exactly the declared fields and undeclared response fields
  never appear in output.
- Configuration via constructor arguments falling back to
  `BALT_GOOGLE_ANALYTICS_ACCESS_TOKEN` and
  `BALT_GOOGLE_ANALYTICS_PROPERTY_ID`, loaded through a `pydantic-settings`
  `BaseSettings` class (`GoogleAnalyticsSettings`); HTTP via the standard
  library. The OAuth access token is obtained outside the connector — same
  posture as the google-ads connector.
- Unit tests in `tests/test_google_analytics_connector.py` covering the five
  mandated cases (populated, empty, idempotent rerun, error handling, schema
  drift) with HTTP mocked against sanitized fixtures, plus a
  `_google_analytics_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/google-analytics` — window-bounded extraction of GA4 daily
  event, session, and active-user metrics as fixed-schema streams, covering
  window semantics (including exact half-open boundaries), `limit`/`offset`
  pagination, projection and schema-drift rules, configuration, deterministic
  ordering, zero-row windows, and API error behavior for `runReport`.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector is
  a conforming implementation of the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract (half-open `ExtractWindow`, fixed `StreamSpec` schema,
  idempotent `overwrite_partition`) and introduces no new protocol
  obligations.
- **Package version in pyproject.toml: not affected.** Version bumps happen
  through the release workflow (one feature release covers all new
  connectors); this change adds no optional extra at all — HTTP stays
  standard-library and `pydantic-settings` is already a core dependency —
  so `pyproject.toml` is untouched by this change.
- **Files:** new `src/balt/connectors/google_analytics/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`), new `tests/test_google_analytics_connector.py`, and a
  `_google_analytics_contract_case` factory in
  `tests/test_connector_contract_gate.py`. `contracts.py`, `testing.py`,
  writers, and `pyproject.toml` are untouched.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  no SDK or HTTP library is added.
