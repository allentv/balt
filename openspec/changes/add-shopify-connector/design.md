# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST/HTTP
sources: module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, materialization
of the whole window before the first batch, and deterministic
`(time, id)` ordering. The github connector is the same pattern with a
cursor/`Link`-header paged SaaS API windowed on `updated_at`. This
connector follows that pattern against the Shopify Admin GraphQL API.

Driver facts verified against official sources:

- **Current stable API version**: `2026-10`, released October 1, 2026
  and supported until October 16, 2027 15:00 UTC ("Latest stable";
  quarterly cadence, each stable version supported ≥12 months with ≥9
  months overlap; `2027-01` exists only as a release candidate)
  (https://shopify.dev/docs/api/usage/versioning). GraphQL requests are
  `POST https://{shop}.myshopify.com/admin/api/{version}/graphql.json`
  (https://shopify.dev/docs/api/admin-graphql/latest).
- **REST Admin API is legacy** as of October 1, 2024; since April 1,
  2025 all new public apps must be built exclusively on the GraphQL
  Admin API (https://shopify.dev/docs/api/admin-rest,
  https://shopify.dev/changelog/posts/public-apps-must-use-new-graphql-product-apis-to-be-accepted-in-the-shopify-app-store).
  The REST Product resource's list/create/update/delete endpoints are
  deprecated as of REST API 2024-04 with public-app deadlines already
  passed (https://community.shopify.dev/t/deprecation-of-products-and-variants-rest-api/6719),
  and Shopify's stated roadmap is a full REST deprecation with no date
  yet — "working, not endorsed"
  (https://community.shopify.dev/t/about-rest-to-graphql-migration-roadmap/5832).
  REST still functions for custom apps: `GET /admin/api/{version}/orders.json`
  supports `since_id` and `updated_at_min` parameters
  (https://shopify.dev/docs/api/admin-rest/latest/resources/order), and
  REST paging is cursor-based via `page_info` in a `Link` response header
  with `limit` (default 50, max 250) — but a `page_info` URL accepts no
  other parameter except `limit`, so time filters only apply to the first
  request (https://shopify.dev/docs/api/admin-rest/usage/pagination).
- **Auth**: every GraphQL Admin API request carries an access token in
  the `X-Shopify-Access-Token` header
  (https://shopify.dev/docs/api/admin-graphql/latest); a custom app's
  Admin API access token is revealed once in the Shopify admin and does
  not expire (https://shopify.dev/docs/apps/build/authentication-authorization/legacy/admin-custom-apps).
- **Connections and pagination**: lists are connections; forward
  pagination passes `first` (max 250 resources per page) and `after`,
  and `pageInfo { hasNextPage endCursor }` drives the loop; pagination
  of an array is capped at **25,000 objects**, past which the connector
  must not silently truncate
  (https://shopify.dev/docs/api/usage/pagination-graphql). The same
  page documents the sort-shift rule: if an update moves a node before
  the cursor you don't receive it, if it moves after the cursor you
  receive it a second time; for complete scans Shopify says to sort by
  `ID` (the default of most connections) and **not** by `UPDATED_AT`,
  while range searches that don't match the sort key "might timeout or
  return an error if the collection … is sufficiently large" and should
  pair the search field with the sort key (e.g.
  `query: "created_at:>'2026-10-21'", sortKey: CREATED_AT`).
- **Search query syntax** (the `query` argument on a connection): range
  comparators `:>`, `:>=`, `:<`, `:<=`; whitespace between terms implies
  `AND`; date values must be quoted strings
  (`updated_at:>='2026-05-01T00:00:00Z'`); an invalid field name is
  **ignored and all results are returned**, with a warning under
  `extensions.search` when the debug header is set
  (https://shopify.dev/docs/api/usage/search-syntax). Correctness here
  never depends on the server honoring the filter — the client-side
  check is authoritative (Decision 5).
- **Sort keys**: `UPDATED_AT` is a valid sort key for all three
  connections — `OrderSortKeys`, `ProductSortKeys`, `CustomerSortKeys`
  (https://shopify.dev/docs/api/admin-graphql/latest/enums/ordersortkeys,
  …/productsortkeys, …/customersortkeys); `CustomerSortKeys` also lists
  `ID` as the default. `updated_at` is a documented search field on the
  `customers` connection (https://shopify.dev/docs/api/admin-graphql/latest/connections/CustomerConnection),
  and the community range-query examples confirm it for `orders`
  (https://community.shopify.dev/t/order-updated-at-query/18807).
- **Rate limits are cost-based**: a per-app×store leaky bucket measured
  in query-cost points (Standard: 2,000-point bucket restoring at
  100 points/s), a 1,000-point single-query cap (`MAX_COST_EXCEEDED`),
  and throttling reported **inside an HTTP 200 body** as
  `errors[0].extensions.code = "THROTTLED"` (the singular `THROTTLED`
  code; no HTTP 429 on this API), with bucket telemetry under
  `extensions.cost.throttleStatus`
  (https://shopify.dev/docs/apps/build/apis/graphql-admin/rate-limits,
  https://shopify.dev/docs/api/usage/response-codes).
- **Scopes**: `read_products` covers `Product`; `read_customers` covers
  `Customer`; `read_orders` covers only orders **created within the last
  60 days** — older orders require `read_all_orders` declared alongside
  `read_orders`, which needs Shopify approval for public apps (Dev
  Dashboard organization apps get it without approval)
  (https://shopify.dev/docs/api/usage/access-scopes). Name/address/
  phone/email fields are "protected customer data" level 2: public apps
  need review, custom apps request both levels in the Dev Dashboard and
  Shopify "grants them right away"; until granted, protected fields
  return null with an approval error
  (https://shopify.dev/docs/apps/launch/protected-customer-data).
- **Field shapes verified from the object references**
  (https://shopify.dev/docs/api/admin-graphql/latest/objects/Order,
  …/Product, …/Customer): `Order` carries `id`, `name`, `number`,
  `email` (protected), `customer`, `createdAt`, `updatedAt`,
  `processedAt`, `cancelledAt`, `closedAt`, `currencyCode`,
  `displayFinancialStatus`, `displayFulfillmentStatus`, `test`, `tags`,
  and `*PriceSet { shopMoney { amount currencyCode } }` money sets;
  `Product` carries `id`, `title`, `handle`, `status`, `vendor`,
  `productType`, `tags` (`[String!]!`), `publishedAt`, `createdAt`,
  `updatedAt`; `Customer` carries `id`, `firstName`, `lastName`,
  `phone`, `defaultEmailAddress { emailAddress }` and
  `defaultPhoneNumber { phoneNumber }` (the flat `email` field is
  deprecated), `numberOfOrders` (`UnsignedInt64!`), `amountSpent`
  (`MoneyV2!`, `Decimal!` amount), `state` (`CustomerState!`), `tags`,
  `createdAt`, `updatedAt`. `MoneyV2.amount` is a `Decimal!` scalar
  serialized as a JSON string
  (https://shopify.dev/docs/api/admin-graphql/latest/objects/MoneyV2).

## Goals / Non-Goals

**Goals:**

- A `ShopifyConnector` with `name = "shopify"` exposing the fixed
  `orders`, `products`, and `customers` streams, behaviorally
  isomorphic to the buildkite/github connector's obligations (same
  error wording shape, same zero-batch drift guarantee, same
  `updated_at` windowing posture as github issues).
- Exact half-open client-side windowing with server-side search
  pre-filtering, deduplicated cursor pagination, and deterministic
  `(updated_at, id)` batch order, so reruns over an unchanged store are
  byte-identical.
- Store domain + access-token configuration through `BALT_SHOPIFY_*`
  environment variables with constructor-first precedence; stdlib-only
  HTTP behind an injectable transport seam so tests need no network.

**Non-Goals:**

- No third-party Shopify SDK (`ShopifyAPI`, `shopify`, `gql`,
  `requests`) and therefore no `balt-etl[shopify]` extra — the house
  rule (AGENTS.md, ADR 0003) keeps the HTTP transport standard-library
  only, and one POST with static query documents needs no client
  library or code generation.
- **No webhooks**: the `Connector` protocol is pull-only (`extract()`
  returns batches); webhook subscriptions are a push integration owned
  by the application, so webhook-vs-poll questions are settled by the
  protocol — this connector polls window-bounded reads only.
- No mutations of any kind (read-only queries), no bulk-operation jobs
  (`bulkOperationRunQuery` is an async job/poll/download path, not a
  window-bounded stream), no REST fallback, no nested collections
  (line items, variants, addresses, events) — those are candidate
  future streams.
- No schema introspection or auto-discovery — streams stay the three
  fixed module-level `StreamSpec`s (Decision 1).
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey design Decision 7).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/shopify/` folder with `__init__.py`
   re-exporting `ShopifyConnector`, `connector.py`, `schemas.py`,
   `README.md`, `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary,
   schemaless sources → caller-declared bindings, no `schemas.py`),
   Shopify orders/products/customers come from a documented API with a
   fixed field set, so streams are declared once as module-level frozen
   `StreamSpec` constants in `schemas.py` — the postgres/buildkite
   pattern named in AGENTS.md. All columns are nullable (drift rule:
   JSON-absent ≡ SQL NULL), every timestamp is `pa.timestamp("us",
   tz="UTC")`, monetary `Decimal!` scalars stay **strings** (no float
   conversion of money), and each stream derives `event_date` from its
   `updated_at` so `overwrite_partition` (the default write mode, keyed
   on `partition_by=("event_date",)`) stays idempotent.
2. **Transport: GraphQL over stdlib `urllib`, version pinned to
   `2026-10`.** The alternative was the REST Admin API
   (`/admin/api/2026-10/orders.json?updated_at_min=…` with
   `Link`/`page_info` cursors). REST is a dead end by Shopify's own
   statements: legacy since 2024-10-01, Product endpoints already
   deprecated with passed deadlines, full deprecation planned; GraphQL
   is the "definitive API". GraphQL-over-stdlib is cheap here: one
   endpoint, `POST` with a JSON body of `{"query": …, "variables": …}`,
   three static query documents as module constants, and `pageInfo`
   cursors inside the JSON body — no Link-header parsing, no codegen,
   no SDK. The version constant `2026-10` is pinned in the URL path
   (never unversioned — Shopify silently "falls forward" otherwise);
   bumping it is a deliberate future change, tracked in the README's
   upgrade note. Requests go through a `transport=` seam —
   `Callable[[str, Mapping[str, str], bytes | None], TransportResponse]`
   — a POST-capable sibling of the buildkite/github GET seam; the
   default `_stdlib_transport` uses `urllib.request.Request` with
   `method="POST"`. Tests swap in a canned fake.
3. **Three streams; all window on `updated_at`, justified per stream.**
   `orders`: order lifecycle edits (fulfillment, refund, cancellation,
   notes) are exactly what downstream analyses need re-extracted;
   windowing on `created_at` would deliver each order once and never
   reflect changes — rejected. `products`: catalog edits (title,
   status, vendor, type, tags) must refresh; `customers`: profile edits
   must refresh, and a newly created customer has `updated_at` equal to
   its creation instant, so new rows still land in their creation
   window. The mutability risk of `updated_at` is handled by Decision 6
   (ascending sort over a forward-monotonic value plus id
   deduplication) — the github connector sets the house precedent for
   `updated_at` windows. `created_at` is still a declared column on all
   three streams so downstream models may key on it, and `event_date`
   derives from `updated_at` to match the window field.
4. **Server-side pre-filter + authoritative client-side half-open
   check.** Each request carries
   `query: "updated_at:>='<start>' updated_at:<'<end>'"` with the
   bounds as single-quoted ISO-8601 UTC instants (whitespace = `AND`
   per the search grammar; quoted because date values must be
   strings). Because Shopify silently ignores invalid search fields and
   never guarantees bound inclusiveness or timestamp precision, every
   returned node is re-tested against `start <= updated_at < end`
   exactly like buildkite/github — the pre-filter only narrows traffic,
   it never decides membership. The `extensions.search` warnings
   (visible only with a debug header) are therefore not load-bearing.
5. **Window splitting at the 25,000-object pagination cap.** Shopify
   caps connection pagination at 25,000 objects. The fetch loop counts
   nodes; when the count reaches `_MAX_PAGE_NODES = 25_000` with
   `hasNextPage` still true, the current (sub)window is split at its
   midpoint and each half re-queried from the first cursor, recursing to
   `_MAX_SPLIT_DEPTH = 32` and then raising an actionable error naming
   the window — never silent truncation (auth0/buildkite precedent,
   which solves the same problem for their 1,000-result caps). Because
   sub-windows are half-open and the client-side filter is exact, each
   record lands in exactly one half. Splitting also shrinks each
   server-side result set, which keeps range searches fast.
6. **Cursor pagination: `sortKey: UPDATED_AT`, ascending, deduplicated.**
   Shopify documents two conflicting-looking rules: pair a range search
   with a matching sort key (else it may time out on large
   collections), and don't use `UPDATED_AT` for complete scans because
   updates shift node positions relative to the cursor. This connector
   takes the middle path the docs carve out for change-window queries:
   - `sortKey: UPDATED_AT, reverse: false` pairs with the
     `updated_at` search field (the docs' recommended combination) and
     gives a stable ascending order for the final `(updated_at, id)`
     sort.
   - `updated_at` is forward-monotonic: an edit can only move a node
     later in ascending order, i.e. ahead of the cursor, so a node is
     never *skipped* — the only anomaly is re-delivery, and the
     connector deduplicates nodes by `id` within the run.
   - Records that start/stop matching the filter mid-scan (edited into
     or out of the window) are the documented race for any non-snapshot
     pagination; the idempotency contract is scoped to unchanged
     sources, and reruns reconcile via `overwrite_partition`.
   Pages request `first: 250` (the maximum) to minimize request count
   and throttle exposure, following `pageInfo.endCursor` until
   `hasNextPage` is false.
7. **Materialize, validate, sort, then emit.** The whole window is
   fetched before the first batch is yielded (a failed page can never
   emit partial results); each page is checked for declared-column
   presence (a column absent from every node of a page raises naming
   stream and column with zero batches; node-level absence emits NULL);
   nodes are deduplicated by `id`, sorted by `(updated_at, id)`, and
   emitted as `pa.RecordBatch.from_pylist(..., schema=spec.schema)`
   slices of `_BATCH_ROWS = 10_000`. No wall-clock time enters the
   pipeline — bounds come only from `ExtractWindow`.
8. **Config: `ShopifySettings` (`pydantic-settings`) + constructor
   override.** Fields `shop` and `access_token` load from
   `BALT_SHOPIFY_SHOP` and `BALT_SHOPIFY_ACCESS_TOKEN` (each field
   description names its variable); explicit constructor arguments win;
   missing values raise naming the variable. `shop` is the bare store
   host (e.g. `acme.myshopify.com`); a scheme prefix or trailing slash
   is stripped so `https://acme.myshopify.com/` also works, and data
   requests always go to `https://<shop>/admin/api/2026-10/graphql.json`.
9. **Auth: static token header, no token exchange.** A custom app's
   Admin API access token is long-lived, so `extract()` sends
   `X-Shopify-Access-Token: <token>` on every request and never talks
   to an OAuth endpoint (unlike auth0's client-credentials POST). HTTP
   401/403 raises an actionable authentication error naming the
   endpoint — usual causes are a rotated token, a missing scope
   (`read_orders`/`read_products`/`read_customers`), orders older than
   60 days without `read_all_orders`, or unapproved protected-customer-
   data access (the README documents all four). The 60-day orders
   scope limit is a store-side fact the connector cannot detect
   server-side: older orders simply don't match, which looks like an
   empty window — hence the README warning rather than a runtime check.
10. **Rate limits: sequential requests, no in-process retry.** Requests
    are strictly sequential, `first: 250` minimizes request count, and
    the pre-filter narrows it. Shopify reports throttling inside HTTP
    200 bodies, so the connector always inspects the GraphQL `errors`
    array before reading `data`; a `THROTTLED` or `MAX_COST_EXCEEDED`
    code raises an error including `extensions.code` and
    `extensions.cost.throttleStatus` (`currentlyAvailable`,
    `restoreRate`) when present, with **no automatic retry** — the house
    precedent (gong reports `Retry-After` without retrying; hubspot,
    auth0, x_ads raise actionable 429s). The orchestrator re-runs the
    same window, which stays idempotent under Decision 6, so a retry is
    safe at exactly the layer that already owns backoff.
11. **Schema drift follows the buildkite/github rules exactly.**
    Undeclared source fields are dropped (projection reads only
    declared columns from each node, walking nested paths such as
    `totalPriceSet.shopMoney.amount` → `total_price` and
    `defaultEmailAddress.emailAddress` → `email`). A declared column
    absent from every node of a page raises naming stream/column with
    zero batches; node-level absence emits NULL. Timestamp columns are
    ISO-8601 strings parsed to tz-aware UTC — non-string or unparsable
    values raise naming stream and column, a null `updated_at` excludes
    the record (SQL NULL semantics, matching buildkite/github/valkey),
    and a null on any other timestamp column emits NULL. `event_date`
    is derived from `updated_at`.
12. **Tests fake the transport.** `tests/test_shopify_connector.py`
    injects a canned transport that parses each POST body's `variables`
    (`first`, `after`, `query`) and answers with paged GraphQL JSON,
    covering the five mandated cases plus: query-string construction
    (quoted bounds, implied `AND`, `sortKey`, `first`), boundary
    records, cursor-loop termination, re-delivered-node deduplication,
    split at `_MAX_PAGE_NODES = 2` (every record emitted once),
    `THROTTLED`-in-200 handling with no retry, constructor-over-env
    precedence, header shape (`X-Shopify-Access-Token`), and batch
    flush at `_BATCH_ROWS = 2`. The contract gate registers a
    `_shopify_contract_case` factory that sets the two `BALT_SHOPIFY_*`
    variables and monkeypatches the transport, mirroring the auth0
    factory plan and `_zuora_contract_case`.

## Risks / Trade-offs

- **Search pre-filter behavior is not contractual.** If Shopify ignores
  or over-matches the range (invalid field, coarser precision), the
  client-side check keeps results correct; the worst case is a denser
  server-side result set, so the 25,000-cap split fires more often, and
  an unsplittable window raises rather than truncates — same failure
  posture as buildkite's deep-page limit.
- **Pagination is not a snapshot** (officially documented): records
  edited into or out of the window mid-scan may be missed by that run
  or delivered twice. Deduplication handles doubles; misses affect only
  stores changing *during* extraction, outside the unchanged-source
  idempotency contract, and are reconciled by re-running a covering
  window.
- **Orders older than 60 days are invisible without `read_all_orders`**
  (verified scope semantics): an under-scoped token yields silently
  narrower history. The connector cannot distinguish "no old orders"
  from "no access to old orders" — mitigated by documenting the scope
  requirement prominently in the README rather than guessing at
  runtime.
- **Protected customer data (name/email/phone) returns nulls until the
  app is approved**; custom apps get approval immediately in the Dev
  Dashboard, so this is a configuration caveat surfaced as documented
  NULL columns plus the approval error text, not code.
- **Full-window materialization in memory** is required for the
  dedupe pass, the deterministic sort, and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/auth0/valkey).
- **Cost throttling on large windows**: each 250-node page is a cheap
  scalar-heavy query, but a dense window (e.g. Black Friday) issues many
  sequential pages and can hit `THROTTLED`; the actionable error plus
  idempotent rerun is the house answer, accepted over in-process
  sleeping that would fight the orchestrator's own retry policy. The
  cap-split keeps individual result sets bounded.
- **No live integration test**: same seam as the other connectors — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): nested streams (order
line items, product variants), a bulk-operation-backed full-snapshot
mode, a `created_at`-windowed variant if change windows prove too
noisy, and the API-version bump process once `2026-10` nears its
October 2027 sunset.
