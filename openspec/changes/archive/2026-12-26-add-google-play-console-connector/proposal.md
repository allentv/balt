# Proposal

## Why

Teams that ship Android apps want their Play Console app-quality data
(crash and ANR rates) queryable next to the rest of their lakehouse tables;
balt has no Google source, so Play vitals stop in the Play Console UI. This
change adds the Google Play Console connector, starting with the metric-set
query endpoint Google provides for exactly this data.

## What Changes

- New connector package `src/balt/connectors/google_play_console/` with the
  standard connector layout: `__init__.py` for public imports,
  implementation modules (`schemas.py`, `connector.py`), `README.md`
  documenting the connector, and `CHANGELOG.md` tracking revisions;
  `__init__.py` exports `GooglePlayConsoleConnector`, implementing the
  structural Connector protocol.
- Streams: one per configured metric set (default binding:
  `crash_rate` → `crashRateMetricSet`, `anr_rate` → `anrRateMetricSet`),
  extracted from
  `POST https://playdeveloperreporting.googleapis.com/v1beta1/apps/{package}/{metricSet}:query`
  with `timeline_spec` using HOURLY aggregation in UTC and
  `start_time`/`end_time` derived solely from the window (`start_time`
  inclusive, `end_time` exclusive); each row's hourly bucket start is
  re-checked against the exact half-open `[start, end)` interval during batch
  construction.
- Fixed, explicit `pa.Schema` per declared metric set (tz="UTC" bucket
  timestamp, derived UTC `event_date` partition column); Google decimal
  metric strings and `int64Value` dimension strings are parsed to typed
  columns; metrics documented as unsupported in HOURLY granularity (28-day
  weighted rates, ANR 7-day weighted rate) are excluded from the declared
  schemas.
- Configuration via constructor arguments falling back to
  `BALT_GOOGLE_PLAY_PACKAGE_NAME` and `BALT_GOOGLE_PLAY_ACCESS_TOKEN`,
  loaded through a `pydantic-settings` `BaseSettings` class
  (`GooglePlayConsoleSettings`); HTTP via the standard library behind the
  `transport=` seam. The access token is minted outside the connector —
  OAuth/service-account exchange and token refresh are documented as
  out of scope.
- Google publishes no per-method quota table for this API; the README
  documents the quota/rate-limit behavior (429 `RESOURCE_EXHAUSTED`
  surfaces as an actionable error, no in-connector retry).
- Unit tests in `tests/test_google_play_console_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases.

## Capabilities

### New Capabilities

- `connectors/google-play-console`: window-bounded extraction of Play
  app-quality metric-set rows as fixed-schema streams, covering window
  semantics (exact half-open hourly-bucket selection), pagination,
  projection/schema drift, configuration, deterministic ordering, and API
  error behavior.

### Modified Capabilities

(none — no existing requirement changes)

## Impact

- **SPEC.md**: not affected. The connector consumes the existing contract
  (half-open windows, fixed schemas, idempotent partition overwrite); it
  adds no new protocol obligations.
- **pyproject.toml version**: not bumped by this change; one feature
  release covers the in-flight connector changes at release time.
- **Code**: new files only — `src/balt/connectors/google_play_console/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`)
  and `tests/test_google_play_console_connector.py`. `contracts.py`,
  `testing.py`, and the writers are untouched; the contract gate discovers
  the connector automatically.
- **Dependencies**: none added — pyarrow and pydantic-settings only; HTTP
  stays standard library.
- **Assumptions**: "Google Play + Google Search Console" is delivered as two
  separate connectors (this is the Google Play Console half); installs /
  acquisitions / store-statistics are out of scope because the current
  androidpublisher API exposes no such endpoint (they are available only
  via the Play Console UI and BigQuery exports); OAuth token acquisition and
  refresh stay outside the connector.
