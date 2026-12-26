# Changelog — App Store Connect connector

Notable changes to `balt.connectors.app_store_connect`, newest first.

## [Unreleased]

### Added

- Initial release: `AppStoreConnectConnector` extracting window-bounded,
  fixed-schema daily report streams (`sales`, `subscriptions`) from
  `GET https://api.appstoreconnect.apple.com/v1/salesReports` with one
  URL-encoded request per window day (`SALES`/`SUMMARY`/`DAILY`/`1_0` and
  `SUBSCRIPTION`/`SUMMARY`/`DAILY`/`1_3` filter combinations), gzip magic
  sniffing, header-label TSV projection onto the declared columns,
  `MM/DD/YYYY` → date32 `report_date`, `DECIMAL(18,2)` → float64, exact
  half-open `[start, end)` client-side filtering (end boundary day fetched
  but excluded), 404 dates contributing zero rows, buffer-then-emit with
  deterministic NULL-first ordering in batches of 10,000, and stdlib HTTP
  behind an injectable `transport=` seam. Standard connector layout
  introduced: `__init__.py` (public re-exports), `schemas.py`,
  `connector.py`, `README.md`, and `CHANGELOG.md`.
- Per-extract ES256 JWT authentication minted from the account's `.p8` key
  (`kid` header, `iss`/`aud = appstoreconnect-v1`/`iat`/`exp` ≤ 1200 s),
  behind the optional `app-store-connect` extra
  (`balt-etl[app-store-connect]`) with a lazy import per ADR 0003.
- Environment configuration composed with `AppStoreConnectSettings`, a
  `pydantic-settings` `BaseSettings` class: `issuer_id`/`key_id`/
  `private_key_path`/`vendor_number` map to
  `BALT_APP_STORE_CONNECT_ISSUER_ID`/`BALT_APP_STORE_CONNECT_KEY_ID`/
  `BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH`/
  `BALT_APP_STORE_CONNECT_VENDOR_NUMBER`, every field description names its
  variable, and an explicit constructor value still wins over the
  environment.
