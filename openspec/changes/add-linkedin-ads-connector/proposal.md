# Proposal

## Why

LinkedIn is where B2B ad spend lands, and balt pipelines that already load
Google Ads, Facebook Ads, and X Ads have no LinkedIn source — campaign and
creative performance has to be exported by hand before it can sit next to the
rest of the marketing data in the lakehouse.

## What Changes

- New connector package `src/balt/connectors/linkedin_ads/` with the standard
  connector layout (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `LinkedInAdsConnector`,
  implementing the structural Connector protocol.
- Two streams, `campaigns` and `creatives`, extracted from the LinkedIn
  Marketing API **Ad Analytics** finder `GET
  https://api.linkedin.com/rest/adAnalytics` with `q=analytics`,
  `pivot=CAMPAIGN`/`pivot=CREATIVE`, `timeGranularity=DAILY`, and a
  `dateRange` derived solely from `ExtractWindow`; exact half-open
  `[start, end)` row selection is enforced client-side on each row's day.
- Requests carry the required versioning headers (`LinkedIn-Version`,
  `X-Restli-Protocol-Version: 2.0.0`) and an explicit `fields` projection
  (`impressions`, `clicks`, `costInLocalCurrency`, `dateRange`,
  `pivotValues`); rows identify their entity through `pivotValues` (the
  campaign/creative URN) — no name-join endpoints are called.
- The Ad Analytics endpoint does not paginate (documented: responses are
  capped at 15,000 elements), so the connector issues one request per stream
  per extract and raises an actionable error — with zero batches — if a
  response reaches the documented cap, telling the operator to shorten the
  window; days with no activity are never synthesized.
- Rows are emitted in ascending (`date`, entity URN) order so reruns are
  deterministic.
- Fixed, explicit `pa.Schema` per stream in `schemas.py` (`date` as `date32`,
  `partition_by=("date",)`, default `overwrite_partition`).
- Configuration via constructor arguments falling back to
  `BALT_LINKEDIN_ADS_ACCESS_TOKEN`, `BALT_LINKEDIN_ADS_ACCOUNT_URN`, and
  `BALT_LINKEDIN_ADS_API_VERSION` (pinned Marketing API version, default
  `202601`), loaded through a `pydantic-settings` `BaseSettings` class; HTTP
  via the standard library (the OAuth token is acquired outside the
  connector).
- Unit tests in `tests/test_linkedin_ads_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus a `_linkedin_ads_contract_case` factory in
  `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/linkedin-ads` — window-bounded extraction of LinkedIn Ad
  Analytics daily rows as fixed-schema streams, covering window semantics
  (half-open selection on daily rows), stream-to-pivot binding, the
  no-pagination/15,000-element cap behavior, projection/schema drift,
  configuration (token, account URN, API version), deterministic ordering,
  and API error behavior.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the connector package, its tests, and its contract-gate factory entry —
  `pyproject.toml` itself is untouched because no dependency is added.
- **Files:** new `src/balt/connectors/linkedin_ads/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_linkedin_ads_connector.py`, and a `LinkedInAdsConnector`
  factory in `_FACTORIES` of `tests/test_connector_contract_gate.py`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  HTTP is the standard library (`urllib`), so no optional extra is added —
  ADR 0003 is satisfied by not introducing a vendor SDK at all.
