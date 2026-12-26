# Proposal

## Why

Instagram professional (business/creator) accounts carry the audience
engagement data that social teams want in the lakehouse — daily reach,
views, follower counts, and the posts themselves — and balt has no Instagram
source. The Graph API already exposes exactly these edges, so a conforming
connector closes a visible gap next to the existing Meta ad connectors.

## What Changes

- New connector package `src/balt/connectors/instagram/` with the standard
  connector layout (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `InstagramConnector`, implementing
  the structural Connector protocol.
- Two streams from Instagram Graph API edges (pinned `v27.0`):
  - `account_insights` — `GET /v27.0/<ig-account-id>/insights` with
    `period=day`, `metric_type=time_series`, a fixed metric set
    (`reach`, `viewers`, `active_follower_count`), and `since`/`until` Unix
    timestamps derived solely from `ExtractWindow`; the response is reshaped
    into long-format rows (`metric`, `value`, `period_end`) and filtered
    client-side against the exact half-open `[start, end)` on `period_end`
    (the API's `since`/`until` are inclusive).
  - `media` — `GET /v27.0/<ig-account-id>/media` with an explicit `fields`
    list and `since`/`until` derived from the window, cursor pagination
    following `paging.next` until absent, and the same exact client-side
    half-open filter on each post's `timestamp`.
- Empty-data semantics are honored rather than fought: the Graph API returns
  an empty data set (not zeros) for unavailable metric ranges, so a metric
  with no values yields zero rows for that metric instead of an error, while
  a malformed value entry still raises with zero batches — no row is ever
  NULL-filled.
- Fixed, explicit `pa.Schema` per stream in `schemas.py` (`period_end` /
  `timestamp` as `timestamp[us, tz="UTC"]`, derived `event_date` (`date32`)
  as `partition_by=("event_date",)` with the default
  `overwrite_partition`); rows are emitted in a stable order
  (`period_end`/`timestamp`, then `metric`/`id`) so reruns are deterministic.
- Configuration via constructor arguments falling back to
  `BALT_INSTAGRAM_ACCESS_TOKEN` and `BALT_INSTAGRAM_ACCOUNT_ID`, loaded
  through a `pydantic-settings` `BaseSettings` class; HTTP via the standard
  library (the token — a Facebook Login / system-user token with
  `instagram_basic` + `instagram_manage_insights` — is acquired outside the
  connector).
- Unit tests in `tests/test_instagram_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus an `_instagram_contract_case` factory in
  `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/instagram` — window-bounded extraction from Instagram Graph
  API edges as fixed-schema streams, covering window semantics (inclusive
  API bounds re-checked as exact half-open client-side), stream-to-edge
  binding, empty-data vs. malformed-response behavior, cursor pagination,
  projection/schema drift, configuration, deterministic ordering, and Graph
  API error behavior.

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
- **Files:** new `src/balt/connectors/instagram/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_instagram_connector.py`, and an `InstagramConnector` factory
  in `_FACTORIES` of `tests/test_connector_contract_gate.py`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  HTTP is the standard library (`urllib`), so no optional extra is added —
  ADR 0003 is satisfied by not introducing a vendor SDK at all.
