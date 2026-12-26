# Proposal

## Why

Shopify is a widely deployed commerce platform, but balt has no Shopify
source: teams must export orders, products, and customers manually (or
build one-off scripts) before balt can load their store data. This change
adds a connector that extracts window-bounded, fixed-schema streams from
the Shopify Admin GraphQL API so pipelines can load commerce data into
Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/shopify/` with the standard
  connector layout: `__init__.py` re-exporting `ShopifyConnector`,
  `connector.py`, `schemas.py`, `README.md`, `CHANGELOG.md` (the
  fixed-schema SaaS API pattern of the buildkite/ashby connectors —
  module-level `StreamSpec` constants, no caller-declared bindings).
- `ShopifyConnector` implements the structural Connector protocol with
  three fixed streams:
  - `orders` — the `orders` connection, projected onto declared order
    columns, windowed half-open `[start, end)` on `updated_at`;
  - `products` — the `products` connection, projected onto declared
    product columns, windowed half-open on `updated_at`;
  - `customers` — the `customers` connection, projected onto declared
    customer columns, windowed half-open on `updated_at`.
  Each stream sends a server-side search pre-filter
  (`updated_at:>='…' updated_at:<'…'`) with `sortKey: UPDATED_AT`
  ascending cursor pagination (`first: 250`), re-checks every record
  against the exact half-open window client-side (authoritative),
  deduplicates nodes re-delivered by cursor shifts, splits the window at
  its midpoint when Shopify's 25,000-object pagination cap would be
  exceeded, and emits deterministic 10,000-row batches sorted by
  `(updated_at, id)`.
- Transport is the GraphQL Admin API pinned to the current stable version
  (`POST https://<shop>.myshopify.com/admin/api/2026-10/graphql.json`),
  sent with only the standard library behind an injectable transport seam
  (house rule: core stays pyarrow + pydantic-settings). **No third-party
  Shopify SDK, therefore no new `balt-etl[shopify]` extra** — nothing
  changes in `pyproject.toml`.
- Authentication via the Admin API access token of a custom app in the
  `X-Shopify-Access-Token` header on every request, configured through
  `BALT_SHOPIFY_SHOP` (store domain) and `BALT_SHOPIFY_ACCESS_TOKEN`
  (constructor arguments win); config errors name the environment
  variable and failures raise chained errors.
- Read-only posture: only GraphQL `query` operations are issued; no
  mutations, no webhook subscriptions (extraction is pull-only).
- Unit tests in `tests/test_shopify_connector.py` with a mocked
  transport, covering the five required cases plus query-string
  construction, cursor pagination, deduplication, the pagination-cap
  window split, and configuration precedence; plus a `ShopifyConnector`
  factory registered in the contract gate
  (`tests/test_connector_contract_gate.py`).

## Capabilities

### New Capabilities

- `connectors/shopify` — window-bounded extraction from the Shopify
  Admin GraphQL API: window semantics on `updated_at`, fixed stream
  schemas and projection, search pre-filtering with authoritative
  client-side checks, cursor pagination with the deep-pagination cap
  window split, access-token configuration, zero-row streams,
  deterministic reruns, throttle and failure translation, and
  schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window/projection
  rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds no
  dependency at all (stdlib `urllib` transport, pydantic-settings already
  core), so even `[project.optional-dependencies]` is untouched — there
  is no `shopify` extra to declare.
- **Files:** new `src/balt/connectors/shopify/`
  (`__init__.py`, `connector.py`, `schemas.py`, `README.md`,
  `CHANGELOG.md`), `tests/test_shopify_connector.py`, and the
  `_FACTORIES` entry in `tests/test_connector_contract_gate.py`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; no
  optional extra is proposed (ADR 0003 is not triggered because no
  third-party client SDK is used).
