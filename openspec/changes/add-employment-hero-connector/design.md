# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, and
deterministic `(time, id)` batch ordering. This connector follows that
pattern for the Employment Hero HR API (`api.employmenthero.com`).

Driver facts verified against official sources:

- **Base URL and error shape**: the HR API is served at
  `https://api.employmenthero.com`, versioned under `/api/v1/…`, returns
  JSON, uses conventional HTTP response codes (422 validation, 429 rate
  limit, etc.), and error bodies carry `code`, `error`, `errors[]`
  (https://developer.employmenthero.com/api-references).
- **Rate limits**: "Rate limits are currently set to 20 requests per
  second and 100 requests per minute"; over-limit answers are HTTP 429
  (same page as above).
- **Auth is NOT client-credentials**: the documented flow is OAuth 2.0
  authorization code with PKCE (`GET https://oauth.employmenthero.com/oauth2/authorize`
  requires `code_challenge` Base64URL(SHA256(verifier)) with
  `code_challenge_method=S256`), exchanged at
  `POST https://oauth.employmenthero.com/oauth2/token` with
  `grant_type=authorization_code`; the help centre states the HR
  Developer Portal "does not support long-lived personal access or
  bearer tokens, HR API keys, or OAuth client_credentials
  machine-to-machine flows"
  (https://developer.employmenthero.com/api-references/authentication,
  https://developer.employmenthero.com/api-references/authentication/obtain-access-token,
  https://help.employmenthero.com/hc/en-gb/articles/17426641029007-Accessing-the-Employment-Hero-API-and-Developer-Portal).
  No `client_credentials` grant appears anywhere in the official docs —
  the refresh-token grant is the only machine-usable path, so this
  connector uses it (Decision 9) instead of the client-credentials flow
  sketched in the task brief.
- **Refresh grant**: `POST https://oauth.employmenthero.com/oauth2/token`
  with `grant_type=refresh_token` and `refresh_token` sent as URL query
  parameters, `client_id` and `client_secret` as
  `application/x-www-form-urlencoded` body fields; the response carries
  `access_token`, `refresh_token`, `token_type`, `expires_in`. Access
  tokens live **15 minutes**; "the same refresh token can be used to
  refresh the access token each time", it "does not currently have an
  expiration time", and each response returns a refresh token the client
  should store
  (https://developer.employmenthero.com/api-references/authentication/refresh-access-token,
  https://developer.employmenthero.com/api-references/authentication/obtain-access-token).
  Only `Bearer` token type is supported.
- **Scopes**: application scopes are a one-time selection at OAuth app
  creation ("The scope list will be provided by Employment Hero"), not
  per-request parameters; configured scopes are visible on the OAuth
  application page in the Developer Portal
  (https://developer.employmenthero.com/api-references/authentication/obtain-credentials,
  https://developer.employmenthero.com/api-references/authentication/use-access-token).
- **PKCE provenance note**: third-party Airbyte docs report that since
  2026-09-30 Employment Hero requires PKCE for all authorization flows
  and that only PKCE-issued refresh tokens keep working
  (https://docs.airbyte.com/integrations/sources/employment-hero) — an
  operational README note about how the refresh token must be provisioned
  out of band, not a runtime dependency.
- **`GET /v1/organisations/:organisation_id/employees`**: optional
  filters `member_type`, `query`, `employee_status[]`, `work_location_ids`,
  `team_ids`, `department_ids`, `employing_entity_ids`, `updated_since`
  ("Only return employees whose record changed after this ISO 8601
  datetime"), `page_index` (default 1, min 1), `item_per_page` (default
  20, max 100); response envelope `data.items[]`, `data.total_items`,
  `data.total_pages`; item fields include `id`, scalar profile fields,
  `status`, `employment_type`, `start_date`, `termination_date`, and
  `updated_at` (ISO 8601 UTC, mutable, "last changed … use it with
  `updated_since`"). **No `created_at` and no sort parameter are
  documented** (https://developer.employmenthero.com/api-references/employee/get-employees/v1).
- **`GET /v1/organisations/:organisation_id/leave_requests`**: filters
  `start_date`/`end_date` (leave period, not submission), `statuses`,
  `leave_category_id(s)`, `employee_ids`, `submitted_from`/`submitted_to`
  (`YYYY-MM-DD`, inclusive, "Matches on `created_at`"), `updated_since`
  (ISO 8601, "Matches on `updated_at`"), `processed`, plus the same
  `page_index`/`item_per_page` pagination; items carry `created_at`
  (RFC 3339), `updated_at`, `edited_at`, `status`, `employee_id`,
  `leave_category_id`, `start_date`/`end_date`, `total_hours`,
  `total_units`, `unit_type`, `processed`, `processed_at`, etc., in the
  same `data.items`/`data.total_pages` envelope
  (https://developer.employmenthero.com/api-references/leave-request/get-leave-requests/v1).
  `created_at` was added to this endpoint by the 29 October 2026
  changelog entry (https://developer.employmenthero.com/api-changelog).
- **`GET /v1/organisations`**: returns the organisations the caller
  manages (`id`, `name`, `country`, …, same envelope) — the documented
  way to discover an `organisation_id`
  (https://developer.employmenthero.com/api-references/organisation/get-organisations/v1).
- **Employment histories rejected**: `GET /v1/organisations/:organisation_id/employees/:employee_id/employment_histories`
  is per-employee (N+1 fan-out) and its items (`title`, `start_date`,
  `end_date`, `employment_type`, `contract_type`, …) carry **no
  timestamp fields**, so it cannot satisfy the window contract
  (https://developer.employmenthero.com/api-references/employment-history/get-employment-histories/v1).
- **Acquisitions are separate APIs**: Kenjo, an Employment Hero
  acquisition, exposes an entirely different API (`https://api.kenjo.io/api/v1`,
  API-key-to-bearer `POST /auth/login`) with its own credential stack
  (https://kenjo.readme.io/reference/post_auth-login); it is not part of
  `api.employmenthero.com` and is out of scope. The ATS API likewise has
  its own static access token and references section
  (https://developer.employmenthero.com/api-references/ats).
- **Subscription gate**: API access requires a Platinum (HR) subscription
  and above; the OAuth application's scopes and credentials come from the
  Developer Portal (https://developer.employmenthero.com/api-references).

## Goals / Non-Goals

**Goals:**

- An `EmploymentHeroConnector` with `name = "employment_hero"` exposing
  the fixed `employees` and `leave_requests` streams, behaviorally
  isomorphic to the buildkite/auth0 obligations (same error wording
  shape, same zero-batch drift guarantee, same deterministic batching).
- Exact half-open client-side window filtering over verifiably narrow
  server-side pre-filters, with deterministic `(time, id)` batch order so
  reruns over an unchanged organisation are byte-identical.
- Refresh-token authentication configured through `BALT_EMPLOYMENT_HERO_*`
  environment variables with constructor-first precedence; stdlib-only
  HTTP behind an injectable transport seam so tests need no network.
- The mandated five test cases plus pagination, de-duplication,
  pre-filter, and token-request coverage, all with a mocked transport.

**Non-Goals:**

- No third-party SDK and therefore no `balt-etl[employment-hero]` extra —
  the house rule keeps the HTTP transport standard-library only, and a
  refresh POST plus bearer GETs needs no SDK.
- No interactive authorization-code/PKCE flow inside the connector: the
  one-time user-consent step happens out of band (README documents it);
  the connector only consumes the resulting long-lived refresh token.
- No org auto-discovery: `organisation_id` is required configuration
  (README points at `GET /v1/organisations` for finding it).
- No write endpoints (create/approve/decline/delete), no webhooks, no
  per-employee N+1 streams (employment histories, employee leave
  requests), no schema introspection or auto-discovery.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey design Decision 7).
- No `updated_at`-based change-data-capture semantics beyond what the
  window itself expresses (see Decision 4).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/employment_hero/` with `__init__.py`
   re-exporting `EmploymentHeroConnector`, `connector.py`,
   `schemas.py`, `README.md`, `CHANGELOG.md`. Employees and leave
   requests come from a SaaS API with documented fixed response schemas,
   so streams are declared once as module-level frozen `StreamSpec`
   constants in `schemas.py` — the postgres/buildkite pattern named in
   AGENTS.md (not the neo4j/valkey caller-binding pattern, which is for
   arbitrary/schemaless sources).
2. **Two streams: `employees` and `leave_requests`.** Both are the
   core HR entities with documented time fields. Employment histories
   were rejected (per-employee endpoint, zero timestamp fields —
   verified above); leave balances/categories, departments, teams, etc.
   are configuration-like and unwindowable; the ATS API is a different
   surface with different auth. All left for future changes if the API
   grows windowable org-level endpoints.
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   token POST and the paginated GETs behind an injectable `transport=`
   callable (the buildkite/ashby seam), so tests swap in a canned fake.
   `pyproject.toml` gains nothing; core stays `pyarrow` +
   `pydantic-settings`. zuora already validates stdlib token-POST +
   bearer-GET shapes in this repo.
4. **Window fields: `updated_at` for `employees`, `created_at` for
   `leave_requests`.** The target's preference for an immutable
   `created_at` is honored where the API provides one: leave requests
   expose RFC 3339 `created_at` (added 29 Oct 2026), which never changes,
   so ascending offset pagination over that window is stable under
   concurrent tenant activity. The employee object exposes **no
   `created_at` at all** (verified above) — `updated_at` is its only time
   field, so the `employees` stream windows on mutable `updated_at`,
   which makes it a change-window stream: an employee edited during
   extraction can shift pages (mitigated by Decision 6's de-duplication)
   and a later edit moves the record into a later window. That matches
   the API's own incremental-sync guidance ("store the latest
   `updated_at` and pass `updated_since`") and is the only window the
   data supports; the consequence is documented rather than papered over.
5. **Server-side pre-filters + exact client-side half-open re-check.**
   `employees` requests carry `updated_since = start − 1 second`: the
   docs say "changed **after** this datetime" (exclusive), so a 1-second
   widening guarantees a record exactly at the window start is never
   filtered out server-side. `leave_requests` requests carry
   `submitted_from`/`submitted_to` at `YYYY-MM-DD` granularity, which is
   inclusive but coarse and of unstated timezone, so the connector widens
   both ends by one calendar day. Both pre-filters may therefore return
   out-of-window records; every record is re-tested against
   `start <= t < end` exactly like buildkite's `created_from`/`created_to`
   handling — the pre-filter only narrows traffic, never decides
   membership, and the exactness of the window never depends on the
   server's bound semantics.
6. **Deterministic pagination without server-side ordering.** Neither
   endpoint documents a sort parameter or a stable record order, so the
   connector never relies on one: pages (`page_index` from 1,
   `item_per_page=100`) are fetched sequentially until a page is empty or
   `page_index > total_pages` (re-read from each response), records seen
   on more than one page are de-duplicated by `id` (keeping the
   observation with the later window-time value), and the final row set is
   sorted by `(time field, id)` — `updated_at`/`id` for employees,
   `created_at`/`id` for leave requests — before batches are emitted.
   There is **no result cap and no window-splitting** (unlike Auth0's
   1,000-result search cap): the docs document none, `total_pages` is
   authoritative per response, and splitting would buy nothing.
7. **Determinism and batching mirror buildkite.** The whole window is
   fetched before the first batch is yielded (a failed page can never
   emit partial results — the zero-batch guarantee), rows are emitted as
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   10,000 rows, and `event_date` is derived from the stream's time field
   so `overwrite_partition` reruns stay idempotent. No wall-clock time
   enters the pipeline: bounds come only from `ExtractWindow`, and the
   token's `expires_in` is ignored because the token is fetched once per
   `extract()` call (zuora precedent), never compared against a clock.
8. **Config: `EmploymentHeroSettings` (`pydantic-settings`) +
   constructor override.** Fields `client_id`, `client_secret`,
   `refresh_token`, `organisation_id` load from `BALT_EMPLOYMENT_HERO_CLIENT_ID`,
   `BALT_EMPLOYMENT_HERO_CLIENT_SECRET`, `BALT_EMPLOYMENT_HERO_REFRESH_TOKEN`,
   `BALT_EMPLOYMENT_HERO_ORGANISATION_ID` (each field description names
   its variable); explicit constructor arguments win; missing values
   raise naming the variable. The data base URL
   (`https://api.employmenthero.com`) and token endpoint
   (`https://oauth.employmenthero.com/oauth2/token`) are module constants
   — the API documents no alternates.
9. **Authentication: refresh-token grant once per extract.** `extract()`
   POSTs `grant_type=refresh_token&refresh_token=…` (query, per docs)
   with form-encoded `client_id`/`client_secret` in the body to the token
   endpoint, validates `access_token` is a non-empty string (else a
   `ValueError` naming the token endpoint), and sends
   `Authorization: Bearer <token>` on every data request. A 401/403 on a
   data request raises an actionable authentication error naming the
   endpoint — usual causes are a revoked/rotated refresh token or
   missing application scopes. The refreshed `refresh_token` from the
   response is **not** persisted (the connector is stateless; docs
   confirm the same refresh token remains usable). Token and HTTP
   failures chain to the original exception; connection failures raise
   `ConnectionError` preserving the cause.
10. **Rate limits: design around them, never retry in-process.** The
    100-requests-per-minute limit is the binding constraint, so requests
    are strictly sequential, `item_per_page=100` minimizes request count,
    pre-filters shrink the page count further, and exactly one token
    request is made per `extract()`. On HTTP 429 the connector raises an
    error identifying endpoint and status with the response body's
    `error`/`errors` (and `Retry-After` if present), with **no automatic
    retry** — the house precedent (gong reports `Retry-After` without
    retrying; hubspot and x_ads raise actionable 429s). The orchestrator
    re-runs the same window, which stays idempotent under Decision 6, so
    a retry is safe at exactly the layer that already owns backoff.
11. **Schema drift follows the buildkite rules exactly.** Each fetched
    page is checked before projection: a declared column absent from
    *every* record of a page raises naming stream and column with zero
    batches; a declared column missing from only some records emits NULL
    for those rows (JSON-absent ≡ SQL NULL), which is why every column is
    nullable in the schemas. Undeclared source fields are dropped.
    Timestamp columns are parsed to tz-aware UTC; a non-string or
    unparsable value raises naming the stream and column. A JSON `null`
    window time excludes the record (SQL NULL semantics, matching
    buildkite/valkey), while `null` on any other timestamp column emits
    NULL; other declared columns are copied with `bool`/`str`/`float`
    type checks per their declared Arrow type. `event_date` is derived
    from the window time field.
12. **Tests fake the transport.** `tests/test_employment_hero_connector.py`
    injects a canned transport implementing the refresh POST and paged
    GETs, covering the five mandated cases plus: query-string
    construction (`updated_since` widening, `submitted_from`/`submitted_to`
    day widening, `page_index`, `item_per_page`), boundary records,
    terminal-page conditions, cross-page de-duplication, the token
    request shape (query `grant_type`/`refresh_token`, form body
    credentials), constructor-over-env precedence, and batch flush at
    `_BATCH_ROWS=2`. The contract gate registers an
    `_employment_hero_contract_case` factory that sets the four
    `BALT_EMPLOYMENT_HERO_*` variables and monkeypatches the transport,
    mirroring `_zuora_contract_case`.

## Risks / Trade-offs

- **Mutable `updated_at` on employees.** Because offset pages have no
  documented order, an employee edited mid-extraction can move between
  pages; de-duplication prevents double emission, but a record whose
  `updated_at` changes during the run may be missed by this window and
  picked up by a later one (or, on rerun, re-emitted under its new
  time). This is inherent to the only time field the API exposes;
  windows over an unchanged organisation remain byte-identical, which is
  the idempotency contract.
- **Coarse pre-filters fetch extra rows.** The ±1-day submission bounds
  and the 1-second `updated_since` margin can pull in records the
  client-side check then drops — extra bytes, never wrong rows. Narrower
  bounds were rejected because bound inclusiveness/timezone are not
  contractual, and correctness must not depend on them.
- **100 requests/minute ceiling.** Large windows translate into many
  pages; sequential single-threaded paging plus 100-row pages keeps a
  10k-employee tenant at ~100 requests. If a tenant still hits 429, the
  actionable error plus the orchestrator's idempotent rerun is the house
  answer over in-process sleeping that would fight the orchestrator's
  retry policy.
- **Refresh-token provisioning is an operator prerequisite.** The
  connector cannot create its own credential (no client-credentials
  grant); someone must run the interactive PKCE flow once and store the
  refresh token. The README documents this, including the third-party
  note that refresh tokens must be PKCE-issued. A revoked token surfaces
  as an actionable token-endpoint error before any data request.
- **Full-window materialization in memory** before the first batch is
  required for de-duplication, the deterministic sort, and the zero-batch
  failure guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/auth0).
- **Page-level column presence** means a page where every record lacks a
  declared column raises a drift error; that is the mandated zero-batch
  drift guarantee working as specified, and declared columns were chosen
  from the documented response tables (near-universal fields).

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): an `employment_histories`
stream if an org-level, timestamped endpoint appears; leave balances or
timesheet entries if they gain windowable time fields; a separate ATS
API connector (different base surface and auth).
