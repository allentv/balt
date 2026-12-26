# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
buildkite/ashby/auth0 connectors establish the house pattern for
fixed-schema SaaS REST sources: module-level frozen `StreamSpec`
constants in `schemas.py`, a pydantic-settings `BaseSettings` class per
`BALT_<NAME>_*` prefix, stdlib-only HTTP behind an injectable transport
seam, a server-side time pre-filter plus an exact client-side half-open
re-check, and midpoint window splitting when the API's page budget is hit.
The zuora connector already proves the OAuth client-credentials token POST
plus bearer-GET shape in-repo with the same stdlib seam. This connector
follows that pattern for the commercetools platform APIs.

Driver facts verified against official sources:

- **Hosts and regions.** The platform APIs are served at
  `https://api.{region}.commercetools.com/` and authorization at
  `https://auth.{region}.commercetools.com/`, with five documented
  regions (`us-central1.gcp`, `us-east-2.aws`, `europe-west1.gcp`,
  `eu-central-1.aws`, `australia-southeast1.gcp`); legacy aliases such as
  `api.commercetools.com` remain but commercetools "strongly encourages"
  the region hosts
  (https://docs.commercetools.com/api/general-concepts,
  https://docs.commercetools.com/api/authorization).
- **Token endpoint.** Client credentials:
  `POST https://auth.{region}.commercetools.com/oauth/token` with HTTP
  Basic auth (`--user "{clientID}:{clientSecret}"`) and form body
  `grant_type=client_credentials&scope=manage_project:{projectKey}`,
  returning `access_token`, `token_type`, `expires_in` (172800 = 48 h),
  and `scope`; `manage_project:{projectKey}` grants all APIs except API
  Clients, and narrower read scopes exist
  (https://docs.commercetools.com/api/authorization,
  https://docs.commercetools.com/api/getting-started/make-first-api-call,
  https://docs.commercetools.com/api/scopes).
- **Endpoints and scopes.** `GET /{projectKey}/products` (scope
  `view_products:{projectKey}`), `GET /{projectKey}/orders` (scope
  `view_orders:{projectKey}`), `GET /{projectKey}/customers` (scope
  `view_customers:{projectKey}`); all three document the same query
  parameters: `where` (Query Predicates, array), `sort` (array), `limit`
  (integer), `offset` (integer), `withTotal` (boolean), `expand`, and
  `var.<varName>`
  (endpoint references behind
  https://docs.commercetools.com/api/projects/products,
  https://docs.commercetools.com/api/projects/orders,
  https://docs.commercetools.com/api/projects/customers).
- **Predicate fields.** The Query Predicates page publishes the allowed
  `where` fields per endpoint: Orders include `createdAt`,
  `lastModifiedAt`, `orderState`, `lineItems`, …; Customers include
  `id`, `createdAt`, `lastModifiedAt`, `email`, …; for Products no
  per-endpoint restriction list is published, while the page states
  predicate field names "follow the structure and naming of the fields
  in the documented response representation" and gives a Product query
  example — and `createdAt`/`lastModifiedAt` are documented Product
  fields ("Date and time (UTC) … Required and of type datetime")
  (https://docs.commercetools.com/api/predicates/query,
  https://docs.commercetools.com/search.md?urn=ctp:api:type:Product).
  The documented datetime range example is strict:
  `createdAt > "2022-08-01T00:00:00.000Z" and createdAt < "2022-09-01T00:00:00.000Z"`.
- **Pagination limits.** `limit` accepts 0–500 (default 20); `offset`
  maximum is 10000; multiple `sort` parameters compose (documented
  example `sort=createdAt desc&sort=id asc`); multiple `where`
  parameters are combined with `and`; `withTotal=false` deactivates the
  `total` calculation for performance; the docs' "iterate over all
  elements" guidance replaces offset with an id cursor partly because
  unbounded collections grow past the offset ceiling
  (https://docs.commercetools.com/api/general-concepts,
  https://docs.commercetools.com/api/limits).
- **Sparse JSON.** "The API returns sparsely populated JSON: fields that
  have no value are omitted from the response instead of being returned
  with a null value" — absent means unset, so an absent declared column
  maps to NULL at the record level and the page-level presence check is
  what detects real drift
  (https://docs.commercetools.com/api/general-concepts).
- **Errors and rate limits.** Error bodies are JSON with `statusCode`,
  `message`, and an `errors[]` array of `{code, message}` (429 example:
  `"Too many requests. Please try again later."`); production projects
  have no request rate limit while non-production projects answer 429
  under burst, and transient 502/503 responses should be retried by the
  client with backoff honoring `Retry-After`
  (https://docs.commercetools.com/api/errors,
  https://docs.commercetools.com/api/general-concepts).
- **Required fields (drift-safe column selection).** The type references
  mark: Product — `id`, `version`, `createdAt`, `lastModifiedAt`,
  `productType`, `masterData` (with `published`, `hasStagedChanges`, and
  `current`/`staged` `name`/`slug` required inside); Order — `id`,
  `version`, `createdAt`, `lastModifiedAt`, `orderState`, `totalPrice`,
  `lineItems`, …; Customer — `id`, `version`, `createdAt`,
  `lastModifiedAt`, `email` (mandatory unique identifier),
  `isEmailVerified`, `addresses`, `authenticationMode`
  (https://docs.commercetools.com/search.md?urn=ctp:api:type:Order,
  https://docs.commercetools.com/search.md?urn=ctp:api:type:Customer,
  https://docs.commercetools.com/search.md?urn=ctp:api:type:Product).
- **SDK landscape.** commercetools publishes official SDKs for Java,
  TypeScript, PHP, and .NET only — there is no official Python SDK
  (https://docs.commercetools.com/dev-tooling/sdk-overview). The
  unofficial `commercetools` package on PyPI (v2026.10.12, Lab Digital,
  MIT) declares runtime dependencies `requests`, `requests-oauthlib`,
  `requests_mock`, `marshmallow<4`, `WebOb`, `Werkzeug`, `wrapt`
  (https://pypi.org/project/commercetools/).

## Goals / Non-Goals

**Goals:**

- A `CommercetoolsConnector` with `name = "commercetools"` exposing the
  fixed `products`, `orders`, and `customers` streams, behaviorally
  isomorphic to the auth0/buildkite obligations (same drift wording
  shape, same zero-batch failure guarantee, same split-not-truncate
  posture).
- Windows on the immutable `createdAt` field with exact half-open
  client-side filtering and deterministic `(createdAt, id)` batch order,
  so reruns over an unchanged project are byte-identical.
- Client-credentials authentication configured through
  `BALT_COMMERCETOOLS_*` environment variables with constructor-first
  precedence; stdlib-only HTTP behind an injectable transport seam so
  tests need no network.

**Non-Goals:**

- No third-party SDK and therefore no `balt-etl[commercetools]` extra —
  the house rule keeps the HTTP transport standard-library only, and
  commercetools ships no official Python SDK to justify an exception
  (ADR 0003 not triggered).
- No change capture on `lastModifiedAt` (the platform's own
  incremental-polling pattern pages product projections by
  `lastModifiedAt` with a compound `(lastModifiedAt, id)` cursor —
  https://docs.commercetools.com/guides/search-integration) — v1 is a
  creation-time windowed snapshotter; `lastModifiedAt` is still emitted
  as a column for observability.
- No writes of any kind, no Import API, no Subscriptions/messages, no
  GraphQL, no `expand` reference expansion, no schema introspection or
  auto-discovery.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey/redis).
- No in-process retry or sleeping on 429/502/503 — the orchestrator owns
  backoff and reruns are idempotent.

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/commercetools/` folder with `__init__.py`
   re-exporting `CommercetoolsConnector`, `connector.py`, `schemas.py`,
   `README.md`, `CHANGELOG.md`. Products, orders, and customers come
   from a SaaS API with documented fixed representations, so streams are
   declared once as module-level frozen `StreamSpec` constants in
   `schemas.py` — the postgres/buildkite pattern (not the neo4j/valkey
   caller-binding pattern, which is for arbitrary/schemaless sources).
2. **Stdlib transport, injectable seam, no SDK, no extra.**
   `urllib.request` performs the token POST and the paginated GETs
   behind an injectable `transport=` callable (buildkite/ashby/zuora
   seam); tests swap in a canned fake. The unofficial PyPI SDK is
   rejected on three grounds: no official Python SDK exists, its
   dependency chain (requests/marshmallow/requests-oauthlib/…) violates
   the core dependency rule, and an OAuth bearer GET needs no SDK at
   all. `pyproject.toml` gains nothing.
3. **Config: `CommercetoolsSettings` (`pydantic-settings`) + constructor
   override.** Fields `project_key`, `region`, `client_id`,
   `client_secret`, and optional `scope` load from
   `BALT_COMMERCETOOLS_PROJECT_KEY`, `BALT_COMMERCETOOLS_REGION`,
   `BALT_COMMERCETOOLS_CLIENT_ID`, `BALT_COMMERCETOOLS_CLIENT_SECRET`,
   `BALT_COMMERCETOOLS_SCOPE` (each field description names its
   variable); explicit constructor arguments win; missing values raise
   naming the variable. Hosts are derived, never hardcoded per
   environment: data base `https://api.{region}.commercetools.com/{projectKey}`,
   auth `https://auth.{region}.commercetools.com/oauth/token`.
4. **Authentication: one token per `extract()` call.** `POST` the auth
   URL with `Authorization: Basic base64(client_id:client_secret)` and
   form body `grant_type=client_credentials&scope=<scope>`, where
   `scope` defaults to `manage_project:<projectKey>` (the documented
   catch-all) and can be narrowed via `BALT_COMMERCETOOLS_SCOPE` to the
   read scopes the endpoints list (`view_products`/`view_orders`/
   `view_customers`). `access_token` is validated as a non-empty string
   (else `ValueError` naming the token endpoint), then
   `Authorization: Bearer <token>` on every data request. Alternative: a
   cross-call token cache with expiry tracking — rejected for v1, same
   as zuora: 48-hour tokens make one extra request per extract
   negligible, and caching adds invalidation state for no behavioral
   gain. `expires_in` is never compared against a wall clock.
5. **Windows key on `createdAt`, the immutable creation time.**
   `lastModifiedAt` was considered (it would capture updates) but
   rejected for v1: offset pagination sorted by a field that mutates
   during extraction can reorder records between pages, and rows would
   drift between `event_date` partitions on later runs. `createdAt` is
   documented "Required and of type datetime" on all three types and
   never changes, so ascending-sort offset pagination is stable under
   concurrent project activity. Update capture is a Non-Goal; it belongs
   to a future keyset-paginated change (Decision 8 discusses the
   platform's cursor pattern).
6. **Server-side pre-filter + exact client-side half-open re-check.**
   Each request carries one `where` predicate
   `createdAt > "<start − 1 ms>" and createdAt < "<ceil(end)>"`, with
   both bounds derived solely from `ExtractWindow`, formatted as
   ISO-8601 UTC at millisecond precision with a `Z` suffix exactly like
   the documented examples. The subtraction/ceiling is deliberate: the
   documented datetime range examples use strict `>`/`<`, so the
   pre-filter is built from the documented operator subset while still
   guaranteeing no in-window record is excluded server-side — it may
   over-include at most one millisecond at each edge, and the exact
   client-side `start <= createdAt < end` check on the parsed timestamp
   is authoritative (the same "pre-filter narrows traffic, never
   decides membership" posture as buildkite/auth0). `withTotal=false`
   and `sort=createdAt asc` + `sort=id asc` accompany every request.
7. **Offset pagination with a midpoint split at the 10,000 ceiling.**
   `limit=500` (the documented maximum) with `offset` advancing until a
   short or empty page. Before requesting a page whose `offset` would
   exceed the documented 10000 maximum, the fetch splits the window at
   its midpoint and re-queries each half from offset 0, recursing to
   `_MAX_SPLIT_DEPTH = 32` and then raising an actionable error naming
   the window (never silently truncating) — the buildkite/auth0 split
   precedent, which works exactly because sub-windows are half-open and
   the client-side filter is exact, so each record lands in one half.
   Offset (rather than the docs' id-cursor iteration pattern) is chosen
   because: the window predicate bounds the result set so offsets stay
   small by construction, the sort key is immutable (Decision 5), the
   documented `id >` cursor predicate is not in the published Order
   predicate field list, and the ceiling is enforced by the split
   instead of trusted.
8. **Determinism, materialization, and batching.** The whole window
   (including any split sub-windows) is fetched before the first batch
   is yielded — a failed page can never emit partial results — rows are
   sorted by `(createdAt, id)`, and emitted as
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   10,000 rows. No wall-clock time enters the pipeline; bounds come only
   from `ExtractWindow`.
9. **Schema drift follows the buildkite/auth0 rules exactly.** Presence
   is checked per JSON path (including nested paths such as
   `masterData.current.name`) on each fetched page: a declared column
   absent from every record of a page raises naming stream and column
   before any batch; absent from only some records emits NULL for those
   rows (sparse JSON ≡ unset ≡ SQL NULL, which is why every column is
   nullable). Undeclared source fields are dropped. Timestamps are
   ISO-8601 strings parsed to tz-aware UTC; a non-string or unparsable
   value raises naming stream and column. A JSON `null` window time
   excludes the record; `event_date` is derived from `created_at` so
   `overwrite_partition` stays idempotent.
10. **Declared columns are limited to API-guaranteed fields.** Because
    commercetools omits unset fields (sparse JSON), declaring an
    optional field would make the page-level drift check fire on a page
    where legitimately no record carries it. Each stream therefore
    declares only fields the type references mark Required (plus
    derived, always-computable columns):
    - `products`: `id`, `version`, `created_at`, `last_modified_at`,
      `product_type_id` (from required `productType.id`), `name` and
      `slug` (JSON-encoded `LocalizedString` from required
      `masterData.current.name`/`slug`, deterministic
      `sort_keys`/compact separators per the ashby pattern),
      `published` and `has_staged_changes` (required `masterData`
      fields), derived `event_date`.
      `masterVariant`/`variants` are deliberately not declared: the type
      docs mark them omitted/empty under the `Modular` catalog model.
    - `orders`: `id`, `version`, `created_at`, `last_modified_at`,
      `order_state`, `total_price_cent_amount` /
      `total_price_currency` (from required `totalPrice`),
      `line_item_count` (length of required `lineItems`), derived
      `event_date`. Optional fan-favorites (`customerEmail`,
      `orderNumber`, `shipmentState`, addresses) are omitted for the
      drift-safety reason above.
    - `customers`: `id`, `version`, `created_at`, `last_modified_at`,
      `email`, `is_email_verified`, `address_count` (length of required
      `addresses`), `authentication_mode`, derived `event_date`.
    All three set `primary_key=("id",)`, `partition_by=("event_date",)`,
    tz="UTC" timestamps, and the default `overwrite_partition` mode.
11. **Errors preserve context, chained, no in-process retry.** Token
    fetch: non-2xx raises naming the auth endpoint with status and body
    message, chained to the `HTTPError`; `URLError` raises a chained
    `ConnectionError`. Data requests: `HTTPError` → error with status,
    endpoint, and the body's `message`/`errors[].message`; 401/403 →
    authentication error naming the endpoint and hinting at the read
    scopes; 429 → actionable error carrying status and response message
    (plus `Retry-After` when present) with **no retry**; `URLError` →
    chained `ConnectionError`; bad JSON or a body without a `results`
    list → `ValueError` before any batch. A failed page emits nothing.
12. **Tests fake the transport.** `tests/test_commercetools_connector.py`
    injects a canned transport implementing the token POST and paged GETs,
    covering the five mandated cases plus: query-string construction
    (`where` bounds at millisecond precision, both `sort` parameters,
    `limit`, `offset`, `withTotal=false`), boundary records, short-page
    termination, split at the offset ceiling (split at depth emits every
    record exactly once), token request shape (Basic auth,
    `grant_type`, default and overridden scope), constructor-over-env
    precedence, and batch flush at `_BATCH_ROWS=2`. The contract gate
    registers a `_commercetools_contract_case` factory that sets the
    four required `BALT_COMMERCETOOLS_*` variables and monkeypatches
    the transport seam, mirroring `_zuora_contract_case`.

## Risks / Trade-offs

- [No per-endpoint predicate field list is published for Products] →
  `createdAt` is a documented required Product field and predicate
  naming follows the response representation; if a project rejects the
  predicate it fails loudly with a 400 (surfaced with status and
  message), never silently — and the client-side exact check remains the
  membership authority for whatever the pre-filter returns.
- [Strict `>`/`<` pre-filter bounds over-include ≤ 1 ms per edge] →
  deliberate and trimmed by the exact client-side re-check; the failure
  mode is a few extra records inspected, never a dropped boundary row.
- [Ties on `createdAt` across a page boundary could theoretically
  reorder between requests] → compound `sort=createdAt asc` +
  `sort=id asc` plus immutable keys make server ordering stable in
  practice; residual reordering only permutes rows that the final
  `(createdAt, id)` sort and `overwrite_partition` reruns normalize
  anyway.
- [Concurrent creates during extraction of a window ending "now"] →
  records created mid-run can reappear at shifted offsets; the merge key
  is `id`, so reruns converge, and historical windows (the normal
  scheduled case) are immune because new records cannot enter them.
- [Unsettled windows can exceed the offset ceiling constantly] →
  midpoint split handles every splittable case; an unsplittable window
  (depth 32) raises an actionable error naming the window rather than
  truncating.
- [Product projections/search indexes and eventual consistency] → not
  used: `products` reads the strongly consistent Product resource
  directly, so only the platform's documented read-after-write
  guarantees apply.
- [Full-window materialization in memory] → required for the
  deterministic sort and the zero-batch failure guarantee; bounded by
  the orchestrator's window slicing (same trade-off as buildkite/auth0/
  valkey).
- [Non-production projects rate-limit bursts with 429] → actionable
  error plus idempotent rerun is the house answer over in-process
  sleeping that would fight the orchestrator's retry policy; production
  projects are not rate-limited per the platform docs.
- [Deletions are invisible to queries] → out of scope (Non-Goal); the
  Change History API would be a separate change if tombstones are
  needed.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll
back. The contract-gate factory registers the connector with mocked
transport, so no live commercetools project is needed to merge.

## Open Questions

None — endpoints, auth flow, window field, pagination strategy, and
schema contents are settled above.
