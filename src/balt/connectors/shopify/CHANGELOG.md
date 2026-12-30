# Changelog — Shopify connector

Notable changes to `balt.connectors.shopify`, newest first.

## [Unreleased]

### Added

- Initial revision: `ShopifyConnector` with the fixed `orders`, `products`,
  and `customers` streams (windowed half-open on `updated_at`, derived
  `event_date` partition column, money values as strings) extracted from the
  pinned `2026-10` Admin GraphQL endpoint — quoted search pre-filter with an
  authoritative client-side window check, `first: 250` forward cursor
  pagination with id deduplication and deterministic `(updated_at, id)`
  ordering, midpoint window splitting at the 25,000-object pagination cap,
  `X-Shopify-Access-Token` auth from `BALT_SHOPIFY_SHOP` /
  `BALT_SHOPIFY_ACCESS_TOKEN` (constructor-first), stdlib `urllib`
  transport behind a `transport=` seam, actionable throttle/error
  translation with no in-process retry, and the five-case test suite in
  `tests/test_shopify_connector.py`.
