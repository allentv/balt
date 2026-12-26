# Proposal

## Why

AppsFlyer is the attribution system of record for mobile UA, yet its Pull API
reports only land as CSVs teams fetch with one-off scripts; balt has no
AppsFlyer source, so campaign performance and install attribution cannot be
loaded with the same window, idempotency, and schema obligations as the
rest of the platform.

## What Changes

- New connector package `src/balt/connectors/appsflyer/` with the standard
  connector layout (`__init__.py` public re-exports, `schemas.py` fixed
  stream schemas, `connector.py` implementation, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `AppsflyerConnector` implementing
  the structural Connector protocol.
- Two fixed-schema streams over the AppsFlyer Pull API (Bearer V2.0 API
  token, CSV responses with a header row):
  - `aggregates` from the aggregate endpoint
    `GET https://hq.appsflyer.com/export/{app-id}/partners_by_date_report/v5`
    with `from`/`to` and `timezone=UTC`: one row per attribution date per
    media source/campaign, projected onto the declared columns.
  - `installs` from the raw-data endpoint
    `GET https://hq1.appsflyer.com/api/raw-data/export/app/{app-id}/installs_report/v5`
    with `from`/`to` timestamps and `timezone=UTC`: per-install attribution
    rows (attributed touch, media source, campaign, geo, device).
- Window mapping recorded precisely per endpoint, derived only from
  `ExtractWindow`:
  - aggregate `from`/`to` are inclusive **attribution-date** bounds
    (`yyyy-mm-dd`), over-fetching the boundary days, then an exact
    client-side half-open filter on each row's `Date` (UTC midnight in
    `[start, end)`).
  - raw-data `from`/`to` accept `yyyy-mm-dd hh:mm:ss`, where `from` is
    inclusive and `to` is exclusive — the request itself is the exact
    half-open interval, and each row's `Install Time` is re-checked
    client-side for exactness.
- Response integrity verification on every pull (AppsFlyer publishes no
  checksum field on Pull API responses): non-CSV error bodies (`Limit
  reached...`, HTML, plain-text errors) are rejected before parsing, the
  CSV header must carry every declared column, every data row must match
  the header's column count, and a row count equal to the requested
  `maximum_rows` cap (1,000,000) is treated as truncation — each failure
  raises with zero batches rather than emitting a partial or garbage
  stream.
- Deterministic ascending order (window timestamp first, then the remaining
  declared columns with NULLs first), zero-row windows yielding a valid
  empty stream, and buffer-then-emit so a failed page aborts with zero
  batches.
- Configuration via constructor arguments falling back to
  `BALT_APPSFYER_APP_ID` and `BALT_APPSFYER_API_TOKEN` through a
  `pydantic-settings` `BaseSettings` class (`AppsflyerSettings`); HTTP via
  the standard library with an injectable transport seam.
- Unit tests in `tests/test_appsflyer_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized CSV
  fixtures, covering the five required cases (populated, empty, idempotent
  rerun, error handling, schema drift), plus a `_appsflyer_contract_case`
  factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/appsflyer` — window-bounded extraction of AppsFlyer
  aggregates and install attribution as fixed-schema streams, covering the
  per-endpoint from/to window mapping (inclusive dates vs half-open
  timestamps), response integrity verification without a vendor checksum,
  CSV projection and schema drift, configuration, deterministic ordering,
  zero-row windows, row-cap truncation, and API error behavior.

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
- **Files:** new `src/balt/connectors/appsflyer/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_appsflyer_connector.py`, a `_appsflyer_contract_case` factory
  in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  no optional extra is needed.
