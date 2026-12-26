# Proposal

## Why

YouTube channel and video performance data lives in the YouTube Analytics
API, which balt cannot read today — teams that want views, watch time, and
subscriber movement next to their other warehouse data have no path into balt
pipelines. This change adds a connector for the Analytics API's
`reports.query` method (distinct from the archived Google Ads change, which
targets the Google Ads API and a different capability).

## What Changes

- New connector package `src/balt/connectors/youtube_analytics/` with the
  standard connector layout: `__init__.py` for public imports,
  implementation modules (`schemas.py`, `connector.py`), `README.md`, and
  `CHANGELOG.md`; `__init__.py` exports `YouTubeAnalyticsConnector`,
  implementing the structural Connector protocol. The capability path is
  `connectors/youtube-analytics` (hyphenated per the change id).
- Two streams over `GET https://youtubeanalytics.googleapis.com/v2/reports`
  (`reports.query`):
  - `daily` — `dimensions=day`, channel-level metrics.
  - `video_daily` — `dimensions=day,video`, the same metrics per video per
    day.
- Fixed `metrics`/`dimensions` sets per stream (module-level frozen
  `StreamSpec` constants in `schemas.py`, the postgres house pattern), with
  `startDate`/`endDate` inclusive day bounds derived solely from
  `ExtractWindow` and an exact client-side half-open `[start, end)` filter on
  each row's day (day granularity: over-fetch at most the boundary days;
  sub-day semantics stated honestly in design.md).
- Response projection driven by `columnHeaders`: declared columns are
  requested and parsed positionally; a declared column missing from the
  response raises with zero batches, undeclared columns never widen the
  schema; a response with no `rows` yields a valid zero-row stream.
- Configuration via constructor arguments falling back to
  `BALT_YOUTUBE_ANALYTICS_ACCESS_TOKEN` (and optional
  `BALT_YOUTUBE_ANALYTICS_CHANNEL_ID`, defaulting to `ids=channel==MINE`),
  loaded through a `pydantic-settings` `BaseSettings` class
  (`YouTubeAnalyticsSettings`); HTTP via the standard library with
  `Authorization: Bearer` (a `youtube.readonly`-scoped access token acquired
  outside the connector).
- Unit tests in `tests/test_youtube_analytics_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus a `_youtube_analytics_contract_case` factory
  registered in `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/youtube-analytics` — window-bounded extraction of YouTube
  Analytics daily reports as fixed-schema streams, covering window semantics
  (day-granularity `startDate`/`endDate` mapping with exact half-open
  boundaries), `columnHeaders`-driven projection and schema drift,
  configuration, deterministic ordering, zero-row windows, and API error
  behavior.

### Modified Capabilities

(none — no existing requirement changes; SPEC.md is unchanged, the connector
is a conforming implementation of the existing `Connector` protocol and
`stream-schema-projection` rules. The archived `google-ads` change targets a
different API and capability path and is not modified.)

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract as written.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds only
  the connector package and its tests, and no optional extra is needed
  (stdlib HTTP; `pydantic-settings` is already a core dependency).
- **Code:** new files only — `src/balt/connectors/youtube_analytics/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_youtube_analytics_connector.py`, and a
  `_youtube_analytics_contract_case` factory in
  `tests/test_connector_contract_gate.py`. `contracts.py`, `testing.py`,
  writers, SPEC.md, and `pyproject.toml` are untouched.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  HTTP remains the standard library — no new dependency and no extra.
