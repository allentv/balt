# Proposal

## Why

OneSignal holds a product's device/subscription inventory and its message
history, but neither is exportable as a balt stream today; teams scrape the
dashboard or hand-roll offset walks before their warehouse has push data.

## What Changes

- New connector package `src/balt/connectors/onesignal/` with the standard
  connector layout (`__init__.py` public re-exports, `schemas.py` fixed
  stream schemas, `connector.py` implementation, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `OnesignalConnector` implementing
  the structural Connector protocol.
- Two fixed-schema streams over the OneSignal REST API
  (`https://api.onesignal.com`, `Authorization: Key <REST API key>`):
  - `devices` from the asynchronous CSV export
    `POST /players/csv_export?app_id=...` — the job returns
    `csv_file_url`, the connector polls until the gzip CSV is generated
    (404 `NoSuchKey` while pending), downloads and parses it, then applies
    the window client-side on the subscription's `created_at` (never
    mutated by later activity, so reruns are stable).
  - `notifications` from `GET /notifications` using **time-offset
    pagination**: `time_offset` is seeded from `window.start` (ISO 8601,
    one millisecond earlier, because the cursor excludes messages matching
    the seed exactly), the walk proceeds ascending by `send_after` through
    `next_time_offset` cursors, stops at the first message at or after
    `window.end` or at the empty page, and rows are re-checked against the
    exact half-open `[start, end)` interval client-side.
- Window mapping recorded precisely per endpoint: `devices` = full async
  export + client-side `created_at` filter (the export API has no
  created_at filter); `notifications` = server-side ascending
  `send_after` cursor seeded from the window plus exact client-side
  half-open re-check; neither reads wall-clock time for bounds.
- Deterministic ascending order (`created_at`/`send_after` first, then id,
  NULLs first); buffer-then-emit so a failed page, a failed export job, or a
  malformed CSV row aborts with zero batches.
- Configuration via constructor arguments falling back to
  `BALT_ONESIGNAL_APP_ID` and `BALT_ONESIGNAL_REST_API_KEY` through a
  `pydantic-settings` `BaseSettings` class (`OnesignalSettings`); HTTP via
  the standard library with an injectable transport seam.
- Operational constraints surfaced as actionable errors: one CSV export per
  OneSignal account at a time (400 while another runs), 403 when exports are
  disabled, and the documented 30-day retention of API-sent messages (older
  notification windows legitimately return nothing).
- Unit tests in `tests/test_onesignal_connector.py` using
  `assert_connector_contract` with HTTP and the export job mocked against
  sanitized fixtures, covering the five required cases (populated, empty,
  idempotent rerun, error handling, schema drift), plus a
  `_onesignal_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/onesignal` — window-bounded extraction of OneSignal devices
  and notifications as fixed-schema streams, covering the async CSV-export
  lifecycle and `created_at` windowing for devices, `time_offset`
  cursor windowing on `send_after` for notifications, projection and schema
  drift, configuration, deterministic ordering, zero-row windows, retention
  and export-concurrency error behavior.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector is
  a conforming implementation of the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract (half-open `ExtractWindow`, fixed `StreamSpec` schemas,
  `overwrite_partition` on the derived event day) exactly as written.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency and no extra — HTTP, gzip, and CSV parsing are standard
  library.
- **Files:** new `src/balt/connectors/onesignal/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_onesignal_connector.py`, a `_onesignal_contract_case` factory
  in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  no optional extra is needed.
