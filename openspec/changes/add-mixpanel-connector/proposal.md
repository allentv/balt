# Proposal

## Why

Mixpanel's raw event export is the system of record for product behavior,
but balt has no Mixpanel source: teams hand-roll scripts against the export
endpoint (or the aging JQL endpoint) and re-derive date slicing, timestamp
interpretation, and idempotent rerun rules on every project.

## What Changes

- New connector package `src/balt/connectors/mixpanel/` with the standard
  layout (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `MixpanelConnector`, implementing
  the structural Connector protocol.
- One fixed-schema stream, `events`, extracted from Mixpanel's Raw Event
  Export API (`GET https://data.mixpanel.com/api/2.0/export` with
  `from_date`/`to_date` in inclusive `yyyy-mm-dd` day granularity and
  `time_in_ms=true`), which returns JSONL — one raw event per line.
- Window mapping: `extract()` derives the inclusive day range solely from
  `ExtractWindow` (over-fetching the boundary days), then applies an exact
  half-open client-side filter on each event's `time` (milliseconds since
  epoch, converted to tz-aware UTC), so rows are selected by event time,
  never wall clock.
- Fixed explicit `pa.Schema`: `event` (name), `time` (tz-aware UTC),
  `distinct_id`, `insert_id`, nullable `session_id` (from the `$session_id`
  property), and `properties` (the raw event-properties bag as compact
  JSON); derived `event_date` (`date32`) as `partition_by=("event_date",)` with
  the default `write_mode="overwrite_partition"`, rows emitted in a stable
  `(time, insert_id, event, distinct_id)` order.
- Configuration via constructor arguments falling back to
  `BALT_MIXPANEL_USERNAME`, `BALT_MIXPANEL_SECRET`, `BALT_MIXPANEL_PROJECT_ID`,
  and the optional `BALT_MIXPANEL_HOST` (default `https://data.mixpanel.com`;
  EU/India residency hosts supported), loaded through a `pydantic-settings`
  `BaseSettings` class; HTTP Basic auth (project service account) and JSONL
  parsing use only the standard library.
- Unit tests in `tests/test_mixpanel_connector.py` covering the five
  mandated cases with HTTP mocked against sanitized fixtures, plus a
  `_mixpanel_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/mixpanel` — window-bounded extraction of raw Mixpanel events
  as a fixed-schema stream, covering day-granularity window mapping with an
  exact half-open filter on event time, JSONL payload handling, projection
  and schema-drift rules, configuration (including regional hosts),
  deterministic ordering, zero-row windows, and API error behavior.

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
  connectors); this change adds no optional extra — HTTP Basic auth and
  JSONL parsing are standard-library — so `pyproject.toml` is untouched.
- **Files:** new `src/balt/connectors/mixpanel/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`), new `tests/test_mixpanel_connector.py`, and a
  `_mixpanel_contract_case` factory in
  `tests/test_connector_contract_gate.py`. `contracts.py`, `testing.py`,
  writers, and `pyproject.toml` are untouched.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  no SDK or HTTP library is added.
