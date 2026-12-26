# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, and midpoint
window splitting when the API's page budget is hit. The ashby connector
is the same pattern for POST-style list endpoints. This connector follows
that pattern for the Auth0 Management API.

Driver facts verified against official sources:

- **Base URL and auth**: the Management API is served at
  `https://{tenantDomain}/api/v2` with bearer authentication
  (OpenAPI `servers`/`security` in
  https://auth0.com/docs/api/management/v2).
- **`GET /api/v2/users`** ("List or Search Users") supports `page`
  (zero-based), `per_page` (max 100), `sort` (`field:order`, e.g.
  `created_at:1`), `q` (Lucene query syntax), `search_engine`, and
  `include_totals`; `primary_order` defaults to `true`, giving
  deterministic ordering, and a 400 response carries "You can only page
  through the first 1000 records"; scope `read:users`
  (https://auth0.com/docs/api/management/v2/users/get-users).
- **Date fields are searchable with ranges**: the official v2→v3 search
  migration table shows `updated_at:[2018-01-15 TO *]`
  (https://auth0.com/docs/troubleshoot/product-lifecycle/past-migrations/migrate-v2-v3),
  `created_at` is marked searchable/exportable in the user profile
  attribute schema
  (https://auth0.com/docs/manage-users/user-accounts/user-profiles/user-profile-structure),
  and range bounds `[min TO max]` are inclusive Lucene syntax with the
  Lucene reference declared authoritative
  (https://auth0.com/docs/manage-users/user-search/user-search-query-syntax).
  Timestamp-precision bounds such as
  `last_login:["2022-08-16T17:44:50.968Z" TO "2022-08-20T17:44:50.968Z"]`
  have been tested against the API
  (https://community.auth0.com/t/queries-involving-dates-dont-seem-to-work/88970);
  correctness here never depends on the server's bound inclusiveness —
  the client-side check is authoritative (Decision 5).
- **`GET /api/v2/logs`** ("Search log events") supports `q`, `sort`
  (e.g. `date:-1`), `page`, `per_page` (default 50, max 100), with a
  documented `date` range query `q=date:[2018-12-18 TO *]`; "you may only
  paginate through up to 1,000 search results" and only 100 logs per
  request; checkpoint pagination (`from`/`take`) is unbounded but "any
  parameter other than `from` and `take` will be ignored" and logs come
  back ordered by `log_id`, not date, so it cannot honor a time window;
  scope `read:logs`
  (https://auth0.com/docs/api/management/v2/logs/get-logs,
  https://auth0.com/docs/deploy-monitor/logs/retrieve-log-events-using-mgmt-api,
  https://auth0.com/docs/deploy-monitor/logs/log-search-query-syntax).
- **Payload shapes** (Auth0 Management API OpenAPI document,
  `UserResponseSchema` and `Log` schemas at
  https://auth0.com/docs/api/management/v2): user objects carry
  `user_id`, `email`, `email_verified` (boolean), `name`, `nickname`,
  `picture`, `created_at`/`updated_at` (ISO-8601 `date-time`),
  `logins_count` (integer), etc.; log objects carry `log_id`, `date`
  (ISO-8601 string), `type`, `description` (string or null),
  `connection`, `client_name`, `user_id`, `ip`, etc. Without
  `include_totals` both endpoints return a plain JSON array.
- **Token endpoint**: the client-credentials flow is
  `POST https://{yourDomain}/oauth/token` with `grant_type=client_credentials`,
  `client_id`, `client_secret`, and `audience=https://{yourDomain}/api/v2/`,
  returning `access_token` / `expires_in` (86400 in the documented example)
  (https://auth0.com/docs/get-started/authentication-and-authorization-flow/client-credentials-flow/call-your-api-using-the-client-credentials-flow,
  https://auth0.com/docs/api/authentication/client-credential-flow/get-token).
- **Rate limits** use a token bucket keyed by API and endpoint, returning
  HTTP 429 with `x-ratelimit-limit`, `x-ratelimit-remaining`, and
  `x-ratelimit-reset` (Unix timestamp of the reset) headers; Management
  API limits vary by tier — Free is burst 2 / sustained 2 per second,
  Enterprise production is burst 50 / sustained 16 per second
  (https://auth0.com/docs/troubleshoot/customer-support/operational-policies/rate-limit-policy,
  https://auth0.com/docs/troubleshoot/customer-support/operational-policies/rate-limit-policy/rate-limit-configurations,
  https://www.auth0.com/blog/why-youre-getting-429s-in-production-and-how-to-stop-them).
- **Connections were considered and rejected**: the `ConnectionForList`
  schema exposes `id`, `name`, `strategy`, `display_name`, `options`,
  `realms`, etc. with **no timestamp field**, so it cannot satisfy the
  half-open window contract (same OpenAPI document).

## Goals / Non-Goals

**Goals:**

- An `Auth0Connector` with `name = "auth0"` exposing the fixed `users`
  and `logs` streams, behaviorally isomorphic to the buildkite
  connector's obligations (same error wording shape, same zero-batch
  drift guarantee, same deep-page recovery).
- Window placement on immutable time fields only, with exact half-open
  client-side filtering and deterministic `(time, id)` batch order, so
  reruns over an unchanged tenant are byte-identical.
- Client-credentials authentication configured through `BALT_AUTH0_*`
  environment variables with constructor-first precedence; stdlib-only
  HTTP behind an injectable transport seam so tests need no network.
- The five mandated test cases plus pagination, split, and
  token-request coverage, all with a mocked transport.

**Non-Goals:**

- No third-party Auth0 SDK (`auth0` PyPI package) and therefore no
  `balt-etl[auth0]` extra — the house rule (AGENTS.md, ADR 0003) keeps
  the HTTP transport standard-library only, and unlike valkey (where the
  driver *is* the protocol) an OAuth bearer GET needs no SDK.
- No bulk user export job (`POST /api/v2/jobs/user-export`) — that is an
  asynchronous full-tenant export path, not a window-bounded stream.
- No checkpoint pagination for logs (it ignores time filters and orders
  by `log_id`), no `include_totals` counting, no writes of any kind, no
  schema introspection or auto-discovery.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, and valkey design Decision 7).
- No profile-update/change-data-capture semantics: windows key on
  creation time, and Auth0 itself directs sync use cases to Event
  Streams rather than search (see Decision 4).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/auth0/` folder with `__init__.py` re-exporting
   `Auth0Connector`, `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary, schemaless sources →
   caller-declared bindings, no `schemas.py`), Auth0 users and log
   events come from a SaaS API with a documented fixed house schema
   (OpenAPI `UserResponseSchema` / `Log`), so streams are declared once
   as module-level frozen `StreamSpec` constants in `schemas.py` — the
   postgres/buildkite pattern named in AGENTS.md.
2. **Two streams, `users` and `logs`; connections excluded.** Both are
   windowable on immutable times and carry real pipeline value (identity
   analytics, audit/activity reporting). `connections` has no timestamp
   field at all (verified above), so it cannot satisfy the window
   contract and is left for a future change if Auth0 adds one.
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   token POST and the paginated GETs behind an injectable
   `transport=` callable (the buildkite/ashby seam), so tests swap in a
   canned fake. `pyproject.toml` gains nothing: core stays `pyarrow` +
   `pydantic-settings`. This is the pattern every API connector in the
   repo uses (zuora already does stdlib client-credentials token POST +
   bearer GETs, which also validates the auth shape used here).
4. **Windows key on immutable creation times: `created_at` for users,
   `date` for logs.** `updated_at` was considered for `users` (it would
   capture profile edits) but rejected: offset pagination sorted by a
   field that mutates during extraction can reorder records between
   pages, producing duplicates or permanent misses, and rows would also
   drift between `event_date` partitions on later runs. `created_at` and
   log `date` never change, so ascending-sort offset pagination is
   stable under concurrent tenant activity. The consequence — profile
   updates are not re-extracted — matches Auth0's own guidance not to
   use the search endpoint for external sync (it recommends Event
   Streams; https://auth0.com/docs/api/management/v2/users/get-users).
5. **Server-side Lucene pre-filter + exact client-side half-open
   re-check.** Each request carries
   `q=created_at:[<start> TO <end>]` (or `date:[…]` for logs) with the
   window bounds as ISO-8601 UTC instants, `search_engine=v3` for
   `users`, and `sort=<time>:1`. Server range bounds are inclusive and
   their timestamp precision is not contractually guaranteed, so every
   returned record is re-tested against `start <= t < end` exactly like
   buildkite does with `created_from`/`created_to` — the pre-filter only
   narrows traffic; it never decides membership. The pre-filter is also
   what makes window splitting effective (each sub-window narrows the
   server-side result set).
6. **1,000-result cap → midpoint window split (buildkite precedent).**
   Both endpoints cap offset pagination at 1,000 search results with
   `per_page ≤ 100`. Before requesting a page whose index would push past
   1,000 records, the fetch splits the window at its midpoint and
   re-queries each half from page 0, recursing to `_MAX_SPLIT_DEPTH = 32`
   and then raising an actionable error naming the window (never
   silently truncating). Because sub-windows are half-open and the
   client-side filter is exact, each record lands in exactly one half. A
   reactive match on the users 400 body ("page through the first 1000
   records") also triggers the split, mirroring buildkite's message
   handling.
7. **Determinism and batching mirror buildkite.** The whole window is
   fetched before the first batch is yielded (a failed page can never
   emit partial results), rows are sorted by `(time field, id)` —
   `user_id` for users, `log_id` for logs — and emitted as
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   10,000 rows. No wall-clock time enters the pipeline: bounds come only
   from `ExtractWindow`, and the token endpoint's `expires_in` is not
   used because the token is fetched once per `extract()` call (zuora
   precedent), never compared against a clock.
8. **Config: `Auth0Settings` (`pydantic-settings`) + constructor
   override.** Fields `domain`, `client_id`, `client_secret` load from
   `BALT_AUTH0_DOMAIN`, `BALT_AUTH0_CLIENT_ID`, `BALT_AUTH0_CLIENT_SECRET`
   (each field description names its variable); explicit constructor
   arguments win; missing values raise naming the variable. The domain
   is the bare tenant host (e.g. `acme.auth0.com`); a scheme prefix or
   trailing slash is stripped so `https://acme.auth0.com` also works, and
   the data base URL is always `https://<domain>/api/v2`.
9. **Authentication: client credentials once per extract.** `extract()`
   POSTs `grant_type=client_credentials&client_id=…&client_secret=…&audience=https://<domain>/api/v2/`
   (form-encoded, zuora's `_fetch_token` shape) to
   `https://<domain>/oauth/token`, validates `access_token` is a
   non-empty string (else `ValueError` naming the token endpoint), and
   sends `Authorization: Bearer <token>` on every data request. A 401/403
   on a data request raises an actionable authentication error naming
   the endpoint — the usual causes are missing `read:users`/`read:logs`
   scopes or a rotated secret. Token and HTTP failures chain to the
   original exception; connection-level failures raise
   `ConnectionError` preserving the cause.
10. **Rate limits: design around them, never retry in-process.**
    Requests are strictly sequential (no parallelism that would
    multiply bursts), `per_page=100` minimizes request count, the
    `q` pre-filter narrows it further, and one token request per extract
    avoids per-page token traffic. On HTTP 429 the connector raises an
    error that includes `x-ratelimit-limit`, `x-ratelimit-remaining`,
    and `x-ratelimit-reset` verbatim, with **no automatic retry** — the
    house precedent (gong reports `Retry-After` without retrying,
    hubspot and x_ads raise actionable 429s). The orchestrator re-runs
    the same window, which stays idempotent under Decision 7, so a
    retry is safe at exactly the layer that already owns backoff.
11. **Schema drift follows the buildkite rules exactly.** Each fetched
    page is checked before projection: a declared column absent from
    *every* record of a page raises naming stream and column with zero
    batches; a declared column missing from only some records emits NULL
    for those rows (JSON-absent ≡ SQL NULL), which is why every column
    is nullable in the schemas. Undeclared source fields are dropped.
    Timestamp columns must be ISO-8601 strings parsed to tz-aware UTC;
    a non-string or unparsable value raises naming the stream and
    column. A JSON `null` window time excludes the record (SQL NULL
    semantics, matching buildkite and valkey), while a `null` on any
    other timestamp column emits NULL; other declared columns are
    copied with `bool`/`str` type checks per their declared Arrow
    type. `event_date` is derived from the stream's time field so
    `overwrite_partition` stays idempotent.
12. **Tests fake the transport.** `tests/test_auth0_connector.py`
    injects a canned transport implementing the token POST and paged
    GETs, covering the five mandated cases plus: query-string
    construction (`q`, `sort`, `page`, `per_page`, `search_engine`),
    boundary records, short-page termination, the 1,000-cap split
    (split at depth emits every record once), token request shape
    (`audience`, `grant_type`), constructor-over-env precedence, and
    batch flush at `_BATCH_ROWS=2`. The contract gate registers an
    `_auth0_contract_case` factory that sets the three `BALT_AUTH0_*`
    variables and monkeypatches the transport, mirroring
    `_zuora_contract_case`.

## Risks / Trade-offs

- **Search pre-filter precision is not contractual.** If Auth0 ever
  interprets timestamp bounds more coarsely than requested, the
  client-side check keeps results correct; the worst case is a denser
  server-side result set, so the 1,000-cap split fires more often, and
  if a sub-window still cannot be narrowed (e.g. >1,000 records share
  one coarse bucket down to an unsplittable window) the connector raises
  an actionable error rather than truncating — same failure posture as
  buildkite's deep-page limit.
- **User search is eventually consistent with a ~2s query limit** and
  heavy queries can 503 (documented on the endpoint). Narrow per-window
  `q` predicates keep queries light; a 503/429 surfaces as an actionable
  error and the orchestrator's rerun is idempotent.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/valkey).
- **Page-level column presence** means a page where every log lacks,
  say, `connection` raises a drift error; that is the mandated
  zero-batch drift guarantee working as specified, and the declared
  columns were chosen to be near-universal for their stream (core user
  profile attributes; common log fields).
- **Creation-time windows do not capture profile updates**, by design
  (Decision 4); tenants needing change sync should use Auth0 Event
  Streams alongside this connector.
- **Free-tier tenants (2 requests/second)** will hit 429s on large
  windows; the actionable error plus idempotent rerun is the house
  answer, accepted over in-process sleeping that would fight the
  orchestrator's own retry policy.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): a `connections` stream if a
windowable field appears, bulk-export-backed full snapshots, and an
incremental `updated_at` stream only if Auth0 offers a stable order key
for it.
