# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, exact client-side
half-open re-checks, and midpoint window splitting when an API budget is
hit; the ashby connector is the same pattern on POST-style read
endpoints. This connector follows that pattern for the Kisi REST API.

Driver facts verified against official sources (the Kisi OpenAPI document
served by the official reference at https://api.kisi.io/docs, fetched from
https://api.getkisi.com/openapi/apps.yaml, plus docs.kisi.io):

- **Base URL and auth**: the API is served at `https://api.kisi.io`
  (OpenAPI `servers` entry) with an API-key header scheme `Kisi-Login`:
  "Authorize using a login. Prefix the value with `KISI-LOGIN`" →
  `Authorization: KISI-LOGIN <api_key>` (OpenAPI `securitySchemes`, and
  https://docs.kisi.io/platform/apis/get_started/add_necessary_headers/).
  Keys are created per integration under My Account → API; API keys expire
  after 6 months of inactivity by default
  (https://docs.kisi.io/platform/integrate_kisi/getting_started/generate_api_keys/).
  The body/response format is JSON only: "please set `Accept` and
  `Content-Type` to `application/json`" (OpenAPI `info.description`).
- **Rate limits**: "For authenticated API requests, you can make up to 5
  requests per second, per user"; custom limits table lists
  `POST /event_sets` at 1 per second; "If you exceed the rate limit, a
  429 response will be returned"; best practice is serial, not
  concurrent, requests for one user (OpenAPI `info.description`).
  The spec documents no rate-limit response headers, so none may be
  claimed in errors — only the endpoint, status, and body snippet.
- **`GET /groups`** (`fetchGroups`): query params `ids`, `query`,
  `limit` (default 10, **max 250**), `offset` (default 0, **max 20000**),
  `scope`, `place_id`, `lock_id`, `sort` (only `name`/`-name`); the
  response is a plain JSON array of `Group` with required `id`,
  `name`, `description`, `created_at`, `updated_at`, restriction flags,
  `users_count` (`members_count` is deprecated), and a nested `place`
  (OpenAPI `fetchGroups`).
- **`GET /users`** (`fetchUsers`): query params `ids`, `place_id`,
  `email`, `group_id`, `query`, `user_id`, `sort`
  (`name`/`unlock`/`access_enabled`, each `-`-reversible), `limit`
  (default 50, **max 100**), `offset` (max 20000); response array of
  `User` with required `id`, `name`, `email`, `created_at`,
  `updated_at`, `metadata`, `access_enabled`, `scim_access_enabled`,
  `last_accessed_at` (nullable), `notes`, `organization_id`, and an
  `X-Collection-Range` response header documenting offset pagination
  (OpenAPI `fetchUsers`). The older **`GET /members` (`fetchMembers`) is
  marked `deprecated: true`** in the same document and returns the same
  member records; `GET /users` is its non-deprecated equivalent, so the
  stream is named `users`.
- **`GET /locks`** (`fetchLocks`, "Returns a list of locks" — Kisi's
  doors): query params `ids`, `query`, `floor_id`, `place_id`, `limit`
  (default 50, **max 250**), `offset` (max 20000), `configured`,
  `online`, `unlocked`, `locked_down`, `favorite`, `sort`
  (`favorite`/`name`/`-name`); the full `Lock` object requires `id`,
  `name`, `description`, `created_at`, `updated_at`, `place_id`,
  `floor_id`, `configured`, `online`, restriction flags, plus a nested
  `place` (OpenAPI `fetchLocks`).
- **Event history**: the legacy `GET /events` endpoint was **deprecated
  and sunset on December 31, 2023** — "The GET /events endpoint is being
  deprecated in favor of two new endpoints: POST /event_sets and
  GET /event_sets/{id}" (https://docs.kisi.io/platform/apis/deprecations/).
  The successor flow (OpenAPI `createEventSet` / `fetchEventSet`):
  - `POST /event_sets` with `{"event_set": {"interval": "<start>/<end>"}}`
    filters "by the creation date of the event" in ISO-8601
    `Start/End` form; "The interval cannot be wider than 90 days" and
    defaults to the past 90 days; optional filters include
    `event_type`, `event_place_id`, `event_success`. The set "will be
    persisted and available for pagination for approximately 24 hours"
    and responds with `status` ∈ `in_progress | finished | failed`.
  - `GET /event_sets/{id}?limit=<n>&cursor=<c>` returns the set; when
    `status` is `finished`, `events` holds the event objects and
    `cursor` is the next page, "null if `status` is `in_progress` or if
    there are no more events". Events require `uuid` (the deprecation
    page retires event `id` in favor of `uuid`), `type`, `action`,
    `created_at` (ISO-8601), `success`, `actor_type`/`actor_id`/
    `actor_name`/`actor_email` (nullable), `authenticated_by_*`,
    `object_type`/`object_id`/`object_name`, `organization_id`,
    `place_id` (nullable), `message`, `sequence`, `error_code`,
    `error_message`.
  - The docs are explicit that event endpoints "have stricter rate
    limits than other endpoints" and recommend webhooks for real-time
    use (deprecations page above); `GET /events/types` only lists event
    type names (OpenAPI `fetchEventTypes`).
- **No other event/visit surface exists**: the official document
  contains no `access level` resource, no `/visits` path, and no
  list-events endpoint other than the event-set flow (144 paths; the only
  `/events*` path is `/events/types`). `GET /presences` requires a
  single `date` **and** a `place_id` (per-place, per-day, not a range);
  `GET /logins` defaults to the calling login (`user_id` "will default
  to `me`") with its org-wide `scope` parameter deprecated; `GET /reports`
  lists report *jobs* whose creation is a `POST` plus an async download;
  `GET /guests` exposes guest records but no visit/entry timestamps.
- **Errors**: non-2xx bodies use `Error {error, code}` (required) or
  `Errors {errors}` (OpenAPI `components.schemas`); 401 is returned for
  missing/invalid authentication (https://api.kisi.io/docs).
- **Nested/nullable fields**: `place`, `user`, and actor objects are
  nested; many actor/time fields are nullable — declared columns must be
  nullable and nested values flattened (the buildkite `pipeline.slug`
  pattern).

## Goals / Non-Goals

**Goals:**

- A `KisiConnector` with `name = "kisi"` exposing the fixed `groups`,
  `users`, `locks`, and `events` streams, behaviorally isomorphic to the
  buildkite connector's obligations (same error wording shape, same
  zero-batch drift guarantee, same whole-window-before-first-batch rule).
- Window placement on immutable `created_at` fields only, with exact
  half-open client-side filtering and deterministic
  `(created_at, id)` batch order, so reruns over an unchanged
  organization are byte-identical.
- API-key authentication through `BALT_KISI_API_KEY` with
  constructor-first precedence; stdlib-only HTTP behind an injectable
  transport seam so tests need no network.
- The five mandated test cases plus interval/split, cursor, polling, and
  header coverage, all with a mocked transport.

**Non-Goals:**

- No third-party Kisi SDK and therefore no `balt-etl[kisi]` extra — the
  house rule (AGENTS.md, ADR 0003) keeps the HTTP transport
  standard-library only, and an API-key header GET needs no SDK.
- No write operations of any kind: never `POST /locks/{id}/unlock`,
  never create/update/delete groups, members, locks, cards, guests, or
  reports (Decision 6 defines the single allowed non-GET).
- No webhook delivery (inbound push is outside the extract model), no
  `GET /events/types` metadata stream, no `include_totals`-style
  counting, no schema introspection or auto-discovery.
- No shared base class or module with any other connector — the protocol
  is structural; duplication over coupling is the house precedent
  (postgres/redshift; valkey design Decision 7).
- No profile-change/CDC semantics: windows key on creation time, so a
  later `updated_at` edit does not re-emit a row (Decision 4).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/kisi/` folder with `__init__.py` re-exporting
   `KisiConnector`, `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary, schemaless sources →
   caller-declared bindings, no `schemas.py`), Kisi serves documented
   fixed resources (OpenAPI `Group`, `User`, `Lock`, `Event` schemas with
   `required` arrays), so streams are declared once as module-level
   frozen `StreamSpec` constants in `schemas.py` — the postgres/buildkite
   pattern named in AGENTS.md.
2. **Four streams: `groups`, `users`, `locks`, `events`.** Each carries
   an immutable required `created_at` and real pipeline value (access
   provisioning analytics, door inventory, audit history). Everything the
   proposal lists as excluded is excluded for a verified reason:
   `access levels` is not a Kisi API resource at all (no such path or
   schema in the official document — Kisi models access as groups ×
   `group_locks` × `role_assignments`, left to a follow-up);
   `visits` does not exist as an endpoint (visitor management is
   `GET /guests`, which has no visit timestamp); `GET /members` is
   deprecated in favor of `GET /users`, which the `users` stream uses
   (naming the stream after the resource actually queried);
   `presences` requires one explicit `date` plus `place_id`, so it cannot
   honor an arbitrary `[start, end)` window; `logins` silently defaults
   to the calling login with its org-wide scope deprecated; `reports`
   requires creating a report job (a write) to read its data. This is
   the auth0 `connections` precedent: an unusable stream is named and
   left out, never faked.
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   entity GETs, the event-set POST, and the event-set GETs behind an
   injectable `transport=` callable (the buildkite seam, extended like
   ashby's to carry an optional JSON body and method), so tests swap in a
   canned fake. `pyproject.toml` gains nothing: core stays `pyarrow` +
   `pydantic-settings`.
4. **Windows key on immutable `created_at` everywhere.** For the entity
   streams, `updated_at` and `last_accessed_at` were considered (they
   would capture edits and access recency) but rejected: offset
   pagination over a field that mutates during extraction can reorder
   records between pages, producing duplicates or permanent misses, and
   rows would drift between `event_date` partitions on later runs.
   `created_at` never changes, so pagination is stable under concurrent
   organization activity; the consequence — later profile edits are not
   re-extracted — matches the house creation-time precedent (auth0
   Decision 4). For `events`, `created_at` is the API's own interval
   filter, so window and API agree by construction.
5. **Entity streams: full collection scan + exact client-side window
   check; events: interval pre-filter + exact re-check.** `GET /groups`,
   `GET /users`, and `GET /locks` expose **no** server-side time filter
   (verified params above), so extraction pages the collection with a
   fixed `limit`/ascending `offset` and applies
   `start <= created_at < end` client-side — the authoritative check.
   The collections are bounded by the API's own 20,000-offset ceiling and
   are small in practice (doors, groups, people), unlike high-volume
   events, which do get a server pre-filter: `POST /event_sets` carries
   `interval = "<start>/<end>"` built only from `ExtractWindow` bounds.
   Interval inclusiveness is not contractual, so every event is re-tested
   client-side; the pre-filter only narrows traffic.
6. **Read-only posture with one deliberate non-GET.** Every entity
   request is a `GET`. The event history's documented successor requires
   `POST /event_sets`, which materializes a transient read snapshot
   (~24 h) of *existing* events — a query, not a mutation of
   organization data, and the same shape as ashby's POST-style read
   endpoints. It is the only POST the connector may issue; unlock,
   report-creation, import, and CRUD endpoints are never called. The
   spec pins this as an observable obligation ("Extraction issues only
   read operations").
7. **90-day interval cap → midpoint window split (buildkite precedent).**
   A window wider than the API's 90-day maximum is split at its midpoint
   *before* creating a set (proactive check on `end - start`), and a 422
   on the interval triggers the same split reactively; each half
   recurses to `_MAX_SPLIT_DEPTH = 32` and then raises an actionable
   error naming the window (never silently truncating). Because
   sub-windows are half-open and the client-side filter is exact, an
   event landing exactly on a split boundary (even if the server treats
   interval ends inclusively) is emitted by exactly one half.
8. **Event-set lifecycle: bounded status polling, then cursor pages.**
   After creation, the connector polls `GET /event_sets/{id}` until
   `status` is `finished` (a short fixed delay between polls, bounded by
   `_MAX_POLLS`; `failed` or exhaustion raises naming the event set id).
   Polling advances a documented async read flow — it is not a retry of
   a failed request, so it does not violate the no-in-process-retry rule
   (Decision 10). Once finished, pages follow `cursor` with `limit=50`
   (the documented default; the endpoint specifies no maximum, so no
   larger value is assumed) until the cursor is null/absent or a page
   holds no events. No clock value ever enters window bounds: only the
   poll *count* and status transitions are observed.
9. **Determinism and batching mirror buildkite.** Each stream fetches its
   whole window before the first batch is yielded (a failed page can
   never emit partial results), sorts rows by
   `(created_at, id)` — `id` for `groups`/`users`/`locks`, `uuid` for
   `events` (the API's deprecated event `id` is not used) — and emits
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   10,000 rows. Entity pagination terminates on a short page
   (`len(page) < limit`); if a **full** page returns at `offset=20000`
   (the API's ceiling), extraction raises an actionable error naming the
   stream and ceiling instead of truncating — the deep-page failure
   posture of buildkite. `X-Collection-Range` totals exist on some
   endpoints but correctness never depends on them.
10. **Rate limits: design around them, never retry in-process.** Requests
    are strictly sequential (the API's own best practice), page sizes
    are the per-endpoint maxima (250/100/250, and `limit=50` for event
    cursor pages) to minimize request count, entity streams are scanned
    once per extract, and only one event set is created for windows ≤ 90
    days. On HTTP 429 the connector raises an error naming the endpoint,
    the status, and the documented limits (5 requests/second per user;
    1/second for `POST /event_sets`) with the body snippet — the API
    documents no rate-limit headers, so none are claimed — with **no
    automatic retry** (gong/hubspot/x_ads precedent). The orchestrator
    re-runs the same window, which stays idempotent under Decision 9.
11. **Config: `KisiSettings` (`pydantic-settings`) + constructor
    override.** The single field `api_key` loads from `BALT_KISI_API_KEY`
    (its field description names the variable); an explicit
    `api_key=` constructor argument wins; a missing value raises
    `ValueError` naming `BALT_KISI_API_KEY`. The base URL is the
    API's fixed production server `https://api.kisi.io`, a module
    constant rather than a knob (SaaS has one origin; tests use the
    transport seam, not a URL override).
12. **Auth is a static header, no token exchange.** `extract()` sends
    `Authorization: KISI-LOGIN <key>` plus
    `Accept: application/json` and `Content-Type: application/json` on
    every request (the API's JSON-only rule). Unlike auth0/zuora there is
    no token endpoint: the API key *is* the credential, so there is no
    token fetch, no `expires_in`, and no clock interaction. A 401/403
    raises an actionable authentication error naming the endpoint — the
    usual causes are a missing/rotated key or insufficient org rights
    (keys require organization admin/owner). Connection failures raise
    `ConnectionError` preserving the cause; HTTP failures raise chained
    `KisiAPIError`s carrying status, endpoint, and body snippet.
13. **Schema drift follows the buildkite rules exactly.** Each fetched
    page is checked before projection: a declared column absent from
    *every* record of a page raises naming stream and column with zero
    batches; a declared column missing from only some records emits NULL
    for those rows (JSON-absent ≡ SQL NULL), which is why every column is
    nullable. Undeclared source fields (including deprecated ones like
    `members_count`, `details`, `via`) are dropped. Timestamp columns are
    ISO-8601 strings parsed to tz-aware UTC; a non-string or unparsable
    value raises naming the stream and column; a JSON `null` window time
    excludes the record (SQL NULL semantics), while `null` on any other
    timestamp column emits NULL. Nested objects flatten to declared
    columns with dot names where needed (`place.name`, the buildkite
    `creator.email` precedent), and top-level IDs (`place_id`) are used
    when the API already provides them. `event_date` is derived from the
    stream's time field so `overwrite_partition` stays idempotent.
14. **Tests fake the transport.** `tests/test_kisi_connector.py`
    injects a canned transport implementing the entity GETs, the
    event-set POST, and the event-set GETs, covering the five mandated
    cases plus: query construction (`limit`, `offset`), interval
    construction from window bounds, boundary records, short-page and
    cursor termination, the >90-day split (each event emitted once),
    status polling (`finished`, `failed`), the `KISI-LOGIN` and JSON
    headers on every request, constructor-over-env precedence, 401/429
    error wording, malformed bodies, and batch flush at
    `_BATCH_ROWS = 2`. The contract gate registers a
    `_kisi_contract_case` factory that sets `BALT_KISI_API_KEY` and
    monkeypatches the transport, mirroring `_buildkite_contract_case`.

## Risks / Trade-offs

- **Entity streams scan the whole collection per extract** because their
  endpoints have no server-side time filter. Bounded by small
  collection sizes and the API's 20,000-offset ceiling (which raises,
  never truncates); windows only reduce client-side work, not requests.
  High-volume history lives on `events`, which does get the interval
  pre-filter — accepted split of cost.
- **Offset pagination can shift under concurrent organization
  edits** (a record added/removed mid-scan changes later page
  boundaries). `created_at` sorting makes the *emitted* order stable and
  the orchestrator's rerun is idempotent; a rare duplicate/missed entity
  row is corrected by the next run over the same window. Cursor
  pagination is unavailable on these endpoints, so this is the honest
  ceiling of the API.
- **Interval inclusiveness is not contractual.** If Kisi applies the
  event-set interval inclusively at either edge, the exact client-side
  half-open check still decides membership; the worst case is one extra
  record transferred per edge, never an incorrect emission.
- **Event-set materialization is asynchronous and expires (~24 h).**
  Polling is bounded (`_MAX_POLLS`) and `failed` status raises an
  actionable error naming the set id; a rerun creates a fresh set, which
  stays idempotent. The 1 request/second creation limit means wide
  windows cost seconds per split level — sequential by design.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/valkey).
- **Page-level column presence** means a page where every user lacks,
  say, `notes`, raises a drift error; that is the mandated zero-batch
  drift guarantee working as specified, and the declared columns are
  chosen from `required` arrays or near-universal fields.
- **Deprecated surfaces rot** (`GET /members` was deprecated; event `id`
  retired). The streams query only non-deprecated endpoints, declare no
  deprecated columns, and pin behavior to the official OpenAPI document,
  so a future removal surfaces as a loud drift/config error rather than
  silent emptiness.
- **No rate-limit headers are documented**, so 429 errors carry less
  machine-readable detail than auth0's; the actionable message plus
  idempotent orchestrator rerun is the house answer over in-process
  sleeping that would fight the orchestrator's retry policy.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): `role_assignments` (the
access-grant edge between users and groups) and `guests` (visitor
records) as additional entity streams, a `group_locks`/`cards` projection,
per-place/per-day `presences` fan-out if a windowable access stream is
needed, and a webhook-fed event sink (inbound push) if balt grows a
push mode.
