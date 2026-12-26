# Proposal

## Why

App Store revenue and subscription performance live behind Apple's Sales and
Trends reports, and lakehouse teams want them loadable next to their other
data; balt has no App Store Connect source, so teams export TSV reports by
hand before balt can load them.

## What Changes

- New connector package `src/balt/connectors/app_store_connect/` with the
  standard connector layout (`__init__.py` public re-exports, `schemas.py`
  fixed stream schemas, `connector.py` implementation, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `AppStoreConnectConnector`
  implementing the structural Connector protocol.
- Two fixed-schema streams from the Sales and Trends endpoint
  `GET https://api.appstoreconnect.apple.com/v1/salesReports`:
  `sales` (`filter[reportType]=SALES`, `filter[reportSubType]=SUMMARY`,
  `filter[frequency]=DAILY`, `filter[version]=1_0`) and `subscriptions`
  (`SUBSCRIPTION`/`SUMMARY`/`DAILY`/`1_3`) — both gzipped, header-labeled TSV
  responses projected onto exactly the declared columns.
- Report-date window mapping (the nightly report-fetch model): `extract()`
  issues one request per UTC date spanned by the window with
  `filter[reportDate]=YYYY-MM-DD` derived only from `ExtractWindow`, applies
  the inclusive server-side date bound, then re-checks each row's
  `Begin Date` day against the exact half-open `[start, end)` interval
  client-side. A `404` for a date means no report published for that date
  (no transactions, or Apple has not processed it yet) and yields zero rows
  for that date — never an error; daily reports publish after midnight
  Pacific, so windows covering the newest day simply fill in on the next
  rerun under `overwrite_partition`.
- JWT authentication minted inside the connector: an ES256 token signed by
  the account's `.p8` private key (`iss` = issuer ID, `kid` = key ID header,
  `aud = appstoreconnect-v1`, `exp` ≤ 20 minutes) is generated per extract,
  because Apple tokens cannot outlive 20 minutes and cannot be pre-minted.
  Signing needs a crypto backend, so it goes behind the optional
  `app-store-connect = ["pyjwt[crypto]>=2.8"]` extra (lazy import;
  missing-extra errors name `balt-etl[app-store-connect]`, ADR 0003); the
  HTTP transport stays standard-library.
- Configuration via constructor arguments falling back to
  `BALT_APP_STORE_CONNECT_ISSUER_ID`, `BALT_APP_STORE_CONNECT_KEY_ID`,
  `BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH`, and
  `BALT_APP_STORE_CONNECT_VENDOR_NUMBER`, loaded through a
  `pydantic-settings` `BaseSettings` class (`AppStoreConnectSettings`).
- Deterministic ascending row order (report day first, then the remaining
  declared columns with NULLs first), zero-row windows yielding a valid
  empty stream, and buffer-then-emit so a failed date aborts with zero
  batches.
- Unit tests in `tests/test_app_store_connect_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized TSV
  fixtures, covering the five required cases (populated, empty, idempotent
  rerun, error handling, schema drift), plus a
  `_app_store_connect_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/app-store-connect` — window-bounded extraction of App Store
  sales and subscription daily reports as fixed-schema streams, covering
  report-date window semantics (inclusive per-date fetch, exact half-open
  row filter, unpublished-date emptiness), TSV projection and schema drift,
  JWT/.p8 authentication, configuration, deterministic ordering, zero-row
  windows, and API error behavior for the salesReports endpoint.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector is
  a conforming implementation of the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract (half-open `ExtractWindow`, fixed `StreamSpec` schemas,
  `overwrite_partition` on the report day) exactly as written.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the optional `app-store-connect` extra (and its `all`/`dev` references) to
  `pyproject.toml` and the connector package itself.
- **Files:** new `src/balt/connectors/app_store_connect/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_app_store_connect_connector.py`, a
  `_app_store_connect_contract_case` factory in
  `tests/test_connector_contract_gate.py`, and the `app-store-connect` extra
  in `pyproject.toml`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  `pyjwt[crypto]` enters only as the optional `app-store-connect` extra —
  ES256 signing cannot be done with the standard library, and ADR 0003
  permits exactly this shape (lazy import inside the connector, missing-extra
  error naming the extra).
