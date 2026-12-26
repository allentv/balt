# Design

## Context

balt connectors are structural implementations of the `Connector`
protocol in `src/balt/contracts.py` (see proposal.md for motivation).
The buildkite connector establishes the house pattern for fixed-schema
SaaS REST sources: module-level frozen `StreamSpec` constants in
`schemas.py`, a pydantic-settings `BaseSettings` class per
`BALT_<NAME>_*` prefix, stdlib-only HTTP behind an injectable transport
seam, a server-side time pre-filter plus an exact client-side half-open
re-check, and a final deterministic `(time, id)` sort before fixed-size
batches. The ashby connector is the same pattern for POST-style list
endpoints, and zuora already does stdlib bearer-token REST calls. This
connector follows that pattern for the Square Connect API.

Driver facts verified against official sources:

- **Base URL and auth**: production is `https://connect.squareup.com/v2`
  and sandbox is `https://connect.squareupsandbox.com/v2`, with the
  access token sent as `Authorization: Bearer <token>`
  (https://developer.squareup.com/docs/build-basics/general-considerations/using-rest-api).
  A **personal access token** ("production access token" from the
  Developer Console credentials pane) provides unrestricted access to
  resources in your own Square account and is the documented credential
  for single-account, own-account integrations; OAuth 2.0 access tokens
  are the required model for multi-tenant apps serving other sellers,
  are obtained through an interactive authorization-code/PKCE browser
  flow, and expire after 30 days (refresh tokens in the code flow do
  not)
  (https://developer.squareup.com/docs/build-basics/access-tokens,
  https://developer.squareup.com/docs/oauth-api/overview).
- **`GET /v2/payments`** ("List payments", scope `PAYMENTS_READ`)
  accepts `begin_time` (RFC 3339, **inclusive**, matched against each
  payment's `created_at`, default = now minus one year), `end_time`
  (matched against `created_at`, default = now), `updated_at_begin_time`
  /`updated_at_end_time` (matched against `updated_at`),
  `sort_field` (`CREATED_AT` default / `UPDATED_AT`), `sort_order`
  (`ASC` / `DESC` default), `cursor` (query parameter), `limit`
  (default and maximum 100), and `location_id` — "By default, results
  are returned for the default (main) location associated with the
  seller," so multi-location accounts must run one query per location
  (https://developer.squareup.com/reference/square/payments-api/list-payments,
  https://developer.squareup.com/docs/payments-api/retrieve-payments,
  https://developer.squareup.com/forums/t/square-api-pagination-skips-transactions-when-retrieving-large-sets-of-payments-across-multiple-pages/28357).
  Results are eventually consistent: new or changed payments may take
  several seconds to appear (same reference page).
- **`POST /v2/orders/search`** ("Search orders", scope `ORDERS_READ`)
  requires `location_ids` (up to 10 IDs, one merchant), accepts
  `query.filter.date_time_filter.created_at.{start_at,end_at}` (RFC
  3339; `created_at`/`updated_at`/`closed_at` filters may be combined
  and are ANDed), `query.sort.{field,order}` where `sort.field` is
  `CREATED_AT` (default), `UPDATED_AT`, or `CLOSED_AT` and must pair
  with the same date-time filter, `cursor` (request-body field),
  `limit` (default 500, maximum 1000), and `return_entries` (default
  false → full `Order` objects)
  (https://developer.squareup.com/reference/square/orders-api/search-orders,
  https://developer.squareup.com/docs/orders-api/manage-orders/search-orders).
- **`POST /v2/customers/search`** ("Search customers") accepts
  `query.filter.created_at.{start_at,end_at}` where both bounds are
  required when the filter is used, plus `cursor` and `limit` (default
  100, maximum 100, advisory — Square may return more or fewer);
  calling it without a filter returns all profiles
  (https://developer.squareup.com/reference/square/customers-api/search-customers,
  https://developer.squareup.com/docs/customers-api/use-the-api/search-customers).
- **`POST /v2/catalog/search`** ("Search catalog objects") accepts an
  optional `query` (omitted → the entire catalog), `begin_time` (RFC
  3339, **exclusive**: objects modified *after* the timestamp are
  returned), `cursor`, and `limit` (advisory, maximum 1000; values that
  are zero, negative, or above the maximum are silently ignored).
  Deleted objects are excluded unless `include_deleted_objects` is set.
  There is **no `created_at` filter** on any catalog list/search
  endpoint: `GET /v2/catalog/list` accepts only `cursor`, `types`, and
  `catalogVersion`
  (https://developer.squareup.com/reference/square/catalog-api/search-catalog-objects,
  https://developer.squareup.com/docs/catalog-api/search-catalog-objects,
  https://github.com/square/connect-nodejs-sdk/blob/master/docs/CatalogApi.md).
- **`GET /v2/locations`** enumerates a seller's locations; every seller
  has a "main location" created at signup, and the Locations API is how
  you enumerate IDs to query per-location endpoints
  (https://developer.squareup.com/docs/locations-api).
- **Shared pagination contract**: every truncated response carries an
  opaque `cursor`; you resend the *original* request unchanged with the
  cursor and stop when no `cursor` comes back; cursors expire 5 minutes
  after issue, and pages are stale-prone because other clients mutate
  the result set between fetches
  (https://developer.squareup.com/docs/build-basics/common-api-patterns/pagination).
- **Batch retrieve does not help windowed extraction**: there is no
  `/v2/payments/batch-retrieve` endpoint (the Payments API exposes only
  List, Get-by-id, Create, Update, and Cancel operations), and
  `POST /v2/orders/batch-retrieve` accepts known `order_ids` (max 100
  per request) — a window extractor discovers IDs through search, so
  batch retrieve adds nothing
  (https://developer.squareup.com/reference/square/payments-api,
  https://developer.squareup.com/reference/square/orders-api/batch-retrieve-orders).
- **Timestamps are RFC 3339 strings** such as
  `2016-09-04T23:59:33.123Z` or `2026-01-01T00:00:00Z` (offsets like
  `-08:00` are accepted); the OpenAPI definitions declare them as
  `string`/`date-time`
  (https://developer.squareup.com/reference/square/catalog-api/search-catalog-objects,
  https://raw.githubusercontent.com/square/square-connect-go-sdk/master/swagger/api/swagger.yaml).
- **Rate limits are reactive only**: Square does not publicly disclose
  numeric limits and sends no proactive quota headers; a limited request
  gets HTTP 429 with an `errors[]` entry whose `category` is
  `RATE_LIMIT_ERROR` and `code` is `RATE_LIMITED`
  (https://developer.squareup.com/docs/build-basics/general-considerations/handling-errors,
  https://developer.squareup.com/reference/square/objects/ErrorCategory,
  https://developer.squareup.com/forums/t/proactive-rate-limiting-vs-reacting-to-429s/22135).
- **Error envelope**: non-2xx responses carry `errors[]` entries with
  `category` (e.g. `AUTHENTICATION`, `INVALID`, `RATE_LIMIT_ERROR`,
  `API_ERROR`), `code` (e.g. `UNAUTHORIZED`), `detail`, and optionally
  `field`
  (https://developer.squareup.com/docs/build-basics/general-considerations/handling-errors).
- **Versioning**: `Square-Version` (`YYYY-MM-DD`) is optional per
  request — omitted requests use the application's console-configured
  default, and every response echoes the version that served it
  (https://developer.squareup.com/docs/build-basics/versioning-overview).

## Goals / Non-Goals

**Goals:**

- A `SquareConnector` with `name = "square"` exposing the fixed
  `payments`, `orders`, `customers`, and `catalog` streams,
  behaviorally isomorphic to the buildkite connector's obligations
  (same error wording shape, same zero-batch drift guarantee, same
  deterministic batching).
- Window placement on the immutable `created_at` field of every stream,
  with exact half-open client-side filtering and deterministic
  `(created_at, id)` batch order, so reruns over an unchanged seller
  account are byte-identical.
- Access-token configuration through `BALT_SQUARE_*` environment
  variables with constructor-first precedence; stdlib-only HTTP behind
  an injectable transport seam so tests need no network.
- Full multi-location coverage for `payments` and `orders` without
  assuming the main location.
- The five mandated test cases plus endpoint-construction, location,
  pagination, and config-precedence coverage, all with a mocked
  transport.

**Non-Goals:**

- No third-party Square SDK and therefore no `balt-etl[square]` extra —
  the house rule (AGENTS.md, ADR 0003) keeps the HTTP transport
  standard-library only, and bearer GET/POST calls need no SDK.
- No OAuth authorization-code or PKCE flow, no token refresh/rotation
  endpoint calls: balt is a batch extractor, not an authorization
  server, so the token arrives pre-obtained (Decision 4).
- No writes of any kind (no payment creation, refunds, catalog
  mutation), no webhook subscription management, no GraphQL API
  (separate product with its own cost-based limits).
- No `updated_at`/CDC streams: windows key on creation time only
  (Decision 5).
- No `include_deleted_objects` catalog mode and no `return_entries`
  order-entry mode: deleted objects and ID-only entries are not fixed
  full-record streams.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey design Decision 7).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/square/` folder with `__init__.py`
   re-exporting `SquareConnector`, `connector.py`, `schemas.py`,
   `README.md`, `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary,
   schemaless sources → caller-declared bindings, no `schemas.py`),
   Square objects come from a documented REST API with fixed shapes,
   so streams are declared once as module-level frozen `StreamSpec`
   constants in `schemas.py` — the postgres/buildkite pattern named in
   AGENTS.md.
2. **Four streams: `payments`, `orders`, `customers`, `catalog`.** All
   four carry `created_at` on every record and real pipeline value
   (revenue analytics, order funnel analysis, CRM sync, catalog
   snapshots). Location-scoped siblings of the same data
   (`payment_refunds`, `transactions`, `bookings`) are left for future
   changes; refunds in particular are out because they are keyed to
   their own `created_at` but would triple the request surface of this
   first change.
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs
   the reads behind an injectable `transport=` callable (the
   buildkite/ashby seam), so tests swap in a canned fake.
   `pyproject.toml` gains nothing: core stays `pyarrow` +
   `pydantic-settings`. Every request sets `Authorization: Bearer`,
   `Content-Type: application/json` on POSTs, and a pinned
   `Square-Version` header so response shapes cannot silently change
   under the fixed schemas.
4. **Auth: one static bearer token, personal access token preferred.**
   `extract()` sends `Authorization: Bearer <token>` with the token
   from `BALT_SQUARE_ACCESS_TOKEN` (constructor argument wins). Square's
   own guidance picks the credential: personal access tokens are for
   your-own-account server-to-server use (this connector's case), while
   OAuth tokens are mandatory only for apps acting on behalf of other
   sellers — and the OAuth authorization-code/PKCE exchange is a
   browser-interactive flow balt cannot run. A pre-obtained OAuth
   access token works identically through the same header, so
   multi-tenant operators can mint one out of band and hand it to the
   connector. Consequences: no token endpoint call, no refresh
   machinery, and no `expires_in` value ever compared against a clock
   (which would violate the no-wall-clock rule). An HTTP 401 raises an
   actionable authentication error naming the `AUTHENTICATION`/
   `UNAUTHORIZED` error category — the usual causes are a revoked
   token, a sandbox token sent to production, or a deleted application.
   The zuora/auth0 connectors fetch short-lived tokens instead; Square
   needs no exchange, which is strictly simpler and safer for batch
   reruns.
5. **Windows key on immutable `created_at` for every stream.**
   `updated_at` was considered (it would capture edits and refunds) but
   rejected for the reasons recorded in auth0's design: paginating
   while a mutable sort key changes under the walk can duplicate or
   drop records, and rows would drift between `event_date` partitions
   on later runs. The consequence — record updates are not
   re-extracted — is the standard creation-window semantics of this
   repo; sellers needing change sync can add an `updated_at` stream in
   a later change if Square ever offers a stable order key for it.
6. **Location scoping is explicit, never defaulted.** `ListPayments`
   silently defaults to the main location, which would drop every
   non-main-location payment. The connector resolves the location list
   once per `extract()` — from `BALT_SQUARE_LOCATION_IDS`
   (comma-separated) when set, otherwise from `GET /v2/locations`
   (all locations it returns) — then walks `payments` once per
   location. `orders` chunks the same list into groups of at most 10
   (SearchOrders' documented cap) and runs one paginated search per
   chunk. `customers` and `catalog` are account-wide and take no
   location parameter. An override pinned to the main location
   reproduces the old default behavior when wanted.
7. **Server-side pre-filter + authoritative client-side half-open
   re-check, per stream.** `payments` sends
   `begin_time=<start>&end_time=<end>&sort_field=CREATED_AT&sort_order=ASC`
   (RFC 3339 UTC instants); `orders` sends
   `query.filter.date_time_filter.created_at={start_at,end_at}` with
   `query.sort={field:CREATED_AT, order:ASC}`; `customers` sends
   `query.filter.created_at={start_at,end_at}`; `catalog` sends
   `begin_time=<start minus one millisecond>` because that bound is
   *exclusive* over `updated_at` ("modified after") — an object created
   at or after `start` has `updated_at ≥ created_at ≥ start >
   begin_time`, so the filtered set is a provable superset of the
   window (the 1 ms backoff also covers an object whose only timestamp
   is exactly `start`). Server-side inclusive/exclusive semantics are
   never relied upon: every returned record is re-tested against
   `start ≤ created_at < end` exactly like buildkite does with
   `created_from`/`created_to`. The pre-filter only narrows traffic; it
   never decides membership. Records whose `created_at` is null are
   excluded (SQL NULL semantics, matching buildkite and valkey).
8. **Deterministic cursor pagination, no window splitting.** Square's
   cursors are unbounded (no auth0-style 1,000-result page cap; the
   per-request `limit` is a page size, not a walk cap), so each
   location/chunk walk loops: same request + `cursor` from the previous
   response until `cursor` is absent. Cursors expire after 5 minutes,
   but forward-only iteration never reuses one, so TTL never bites. The
   whole window is materialized before the first batch is yielded (a
   failed page can never emit partial results), rows are sorted by
   `(created_at, id)` — `id` uniquely identifies the record in every
   stream — and emitted as `pa.RecordBatch.from_pylist(...,
   schema=spec.schema)` slices of 10,000 rows. The final sort is what
   makes reruns byte-identical even though Square warns pages can go
   stale and events are eventually consistent: for an unchanged account
   the same records arrive in any page order and land in the same
   sorted batches. No wall-clock time enters the pipeline; bounds come
   only from `ExtractWindow`.
9. **Config: `SquareSettings` (pydantic-settings) + constructor
   override.** Fields `access_token` (required), `base_url` (default
   `https://connect.squareup.com`), `location_ids` (optional tuple),
   `api_version` (default `2026-12-16`, the version current docs
   exemplify) load from `BALT_SQUARE_ACCESS_TOKEN`,
   `BALT_SQUARE_BASE_URL`, `BALT_SQUARE_LOCATION_IDS`,
   `BALT_SQUARE_API_VERSION` (each field description names its
   variable); explicit constructor arguments win; a missing token raises
   naming `BALT_SQUARE_ACCESS_TOKEN`. The base URL is normalized
   (scheme required, trailing slash and a trailing `/v2` stripped) so
   both the bare host and `https://connect.squareupsandbox.com` work;
   request URLs are always `<base>/v2/<path>`. `BALT_SQUARE_BASE_URL`
   is how sandbox is selected, alongside matching the token to the
   environment.
10. **Failure translation matches the house posture.** HTTP 401/403 →
    actionable authentication error carrying `category`/`code` from the
    error envelope; HTTP 429 → actionable rate-limit error including
    the `RATE_LIMIT_ERROR` category, `RATE_LIMITED` code, and `detail`
    verbatim, with **no in-process retry** — Square documents no quota
    headers to back off on, and the orchestrator re-runs the same
    window, which stays idempotent under Decision 8 (gong reports
    `Retry-After` without retrying; hubspot and x_ads raise actionable
    429s). Other non-2xx → error naming endpoint, status, and the
    first `errors[]` detail. Connection-level failures raise chained
    `ConnectionError`s preserving the original. Non-JSON bodies or
    responses missing the stream's top-level array key (e.g. no
    `payments` key) raise before any batch is emitted. Requests are
    strictly sequential to keep request volume predictable under the
    undisclosed rate limits.
11. **Schema drift follows the buildkite rules exactly.** Each fetched
    page is checked before projection: a declared column absent from
    *every* record of a page raises naming stream and column with zero
    batches; a declared column absent from only some records emits NULL
    for those rows (JSON-absent ≡ SQL NULL), which is why every column
    is nullable. Undeclared source fields are dropped. Declared columns
    are limited to fields the Square reference marks as present on every
    object of the stream (ids, timestamps, `status`/`state`, money
    flattened to `amount`/`currency` columns); deliberately optional
    fields — `note`, `card_details`, `closed_at`, names on business-only
    customers — are excluded so a homogeneous page cannot trip the
    presence check. Timestamp columns must be RFC 3339 strings parsed to
    tz-aware UTC (`datetime.fromisoformat` with `Z` rewritten to
    `+00:00`, buildkite's parser); a non-string, unparsable, or
    naive value raises naming the stream and column, except the stream's
    window time, whose null excludes the record instead. `event_date` is
    derived from `created_at` so `overwrite_partition` stays
    idempotent; all four specs use `partition_by=("event_date",)` with
    the default `overwrite_partition` write mode and no merge key.
12. **Tests fake the transport.** `tests/test_square_connector.py`
    injects a canned transport implementing the four streams' request
    shapes, covering the five mandated cases plus: query-string
    construction (`begin_time`, `end_time`, `sort_field`, `sort_order`,
    `limit`, `cursor`, `location_id`), request-body construction for
    `orders`/`customers`/`catalog` (including the 1 ms `begin_time`
    backoff), boundary records, per-location iteration and >10-location
    chunking, short-page/absent-cursor termination, constructor-over-env
    precedence, 401/429 error translation, and batch flush at
    `_BATCH_ROWS=2`. The contract gate registers a contract-case module that sets `BALT_SQUARE_ACCESS_TOKEN`
    and monkeypatches the transport seam, mirroring
    `tests/contract_cases/zuora.py`/`tests/contract_cases/buildkite.py`.

## Risks / Trade-offs

- **Pre-filter precision is not contractual.** If Square interprets
  time bounds more inclusively than documented, the client-side check
  keeps results correct; the worst case is a denser result set and more
  pages. The catalog `begin_time` backoff cannot cause false negatives
  by construction (Decision 7), and correctness never depends on
  server-side inclusiveness.
- **Page-level column presence vs. optional fields.** A page where every
  record genuinely lacks a declared column raises a drift error; that is
  the mandated zero-batch guarantee working as specified. Mitigated by
  declaring only fields documented as always present (Decision 11);
  if a stream proves sparser in practice against fixtures, its schema
  is narrowed during implementation, before archive.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/valkey).
- **Eventual consistency and stale pages**: payments may appear seconds
  late, and long walks can see pages shift. The deterministic final
  sort makes unchanged-account reruns identical; a payment that arrives
  seconds after its window closed is captured when the orchestrator
  re-runs or backfills that window — accepted over in-process sleep.
- **Undisclosed rate limits**: large multi-location windows will
  eventually see 429s. The actionable error plus idempotent rerun is
  the house answer over in-process backoff that would fight the
  orchestrator's own retry policy.
- **Creation-time windows do not capture updates** (payments captured,
  orders reopened, catalog edits), by design (Decision 5); the catalog
  stream is a creation-time snapshot of active objects, not an SCD-2
  history.
- **Offline POS orders can be created up to ~72 hours late** (Square
  documents offline orders syncing later), so a closed window may gain
  orders on later runs — window backfills re-emit identical batches for
  unchanged data, and `overwrite_partition` makes the re-run idempotent.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): `payment_refunds` /
`transactions` streams, an `updated_at` CDC stream if a stable order
key is confirmed, catalog `include_deleted_objects` snapshots, and
OAuth refresh-token support if batch-run token minting becomes a real
requirement.
