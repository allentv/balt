# Proposal

## Why

The archived `add-facebook-ads-connector` change shipped **daily insights**
(rows of campaign/ad metrics from the Graph API insights edge) as
`src/balt/connectors/facebook_ads`. Teams also need the *structure* side of a
Meta ad account — who the audiences are, how ad sets are configured, and what
creatives exist — which that connector deliberately excluded (its design lists
campaigns/ad accounts/ad creative metadata reads as non-goals) and which has
no source in balt today. This change adds that missing half as a separate,
deliberately non-overlapping connector.

## What Changes

- New connector package `src/balt/connectors/facebook_marketing/` with the
  standard connector layout (`__init__.py`, `schemas.py`, `connector.py`,
  `README.md`, `CHANGELOG.md`); `__init__.py` exports
  `FacebookMarketingConnector`, implementing the structural Connector
  protocol.
- Three **object-metadata** streams, none of them insights and none
  overlapping the archived connector's `campaigns`/`ads` daily-metric
  streams:
  - `custom_audiences` — `GET /v27.0/act_<id>/customaudiences`, windowed on
    the audience's `time_created` (epoch seconds);
  - `ad_sets` — `GET /v27.0/act_<id>/adsets`, windowed on the ad set's
    `created_time`;
  - `creatives` — creative usage rows read through the ads edge (`GET
    /v27.0/act_<id>/ads` with `creative{...}` field expansion), windowed on
    the owning ad's `created_time` (the `AdCreative` object exposes no
    created-time field of its own, so the ad's creation time is the only
    deterministic window anchor).
- All three edges are scanned page-by-page (`paging.next` until absent) with
  the window applied as an exact client-side half-open `[start, end)` filter
  on the row's creation timestamp — creation time is stable, so an unchanged
  account yields identical reruns; objects are never re-emitted under a later
  window.
- Fixed, explicit `pa.Schema` per stream in `schemas.py` (`created_at` as
  `timestamp[us, tz="UTC"]`, derived `event_date` (`date32`) as
  `partition_by=("event_date",)` with the default `overwrite_partition`).
- Configuration via constructor arguments falling back to
  `BALT_FACEBOOK_MARKETING_ACCESS_TOKEN` and
  `BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID` (distinct from the archived
  connector's `BALT_FACEBOOK_*` variables so the two connectors configure
  independently), loaded through a `pydantic-settings` `BaseSettings` class;
  HTTP via the standard library.
- Unit tests in `tests/test_facebook_marketing_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus a `_facebook_marketing_contract_case` factory
  in `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/facebook-marketing` — window-bounded extraction of Meta
  marketing **object metadata** (custom audiences, ad sets, creative usage)
  as fixed-schema streams, covering window semantics (half-open selection on
  object creation time), stream-to-edge binding, pagination, projection/
  schema drift, configuration, deterministic ordering, and Graph API error
  behavior. Deliberately disjoint from `connectors/facebook-ads` (archived),
  which owns the daily insights streams.

### Modified Capabilities

- None. `connectors/facebook-ads` is untouched, and the BALT protocol
  contract (SPEC.md) is unchanged: the connector implements the existing
  `Connector` protocol and `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the connector package, its tests, and its contract-gate factory entry —
  `pyproject.toml` itself is untouched because no dependency is added.
- **Files:** new `src/balt/connectors/facebook_marketing/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_facebook_marketing_connector.py`, and a
  `FacebookMarketingConnector` factory in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`. `src/balt/connectors/facebook_ads/`
  and `openspec/specs/connectors/facebook-ads/` are NOT modified.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  HTTP is the standard library (`urllib`), so no optional extra is added —
  ADR 0003 is satisfied by not introducing a vendor SDK at all.
