# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, server-side time
bounds on every request plus an exact client-side half-open re-check, and
deterministic `(time, id)` batch order. The auth0 connector is the same
pattern for a token-authenticated API. This connector follows that
pattern for the Cursor Team Admin API.

Driver facts verified against official sources:

- **Base URL and auth**: all endpoints are served at
  `https://api.cursor.com` and use HTTP Basic authentication with the API
  key as the username and an empty password
  (`curl https://api.cursor.com/teams/members -u YOUR_API_KEY:`, i.e.
  `Authorization: Basic base64("YOUR_API_KEY:")`); keys are created on
  the dashboard API Keys page, have the format
  `crsr_xxxx…` (64 hex chars after the prefix), and are shown once at
  creation (https://cursor.com/docs/api.md).
- **Availability**: the Admin API is listed as available to
  **Enterprise teams** in the API overview's availability table; the
  Analytics API (not used here) is likewise enterprise-only
  (https://cursor.com/docs/api.md, https://cursor.com/docs/account/teams/analytics-api).
- **Rate limits**: the default is 20 requests per minute per endpoint;
  the Admin API's 429 response carries `Retry-After: 60` and the body
  `{"code": "error", "message": "Rate limit exceeded"}`. Documented
  per-endpoint limits: `GET /teams/audit-logs` 20 req/min per team,
  `POST /teams/daily-usage-data` 20 req/min per team
  (https://cursor.com/docs/api.md,
  https://cursor.com/docs/account/teams/admin-api).
- **`GET /teams/members`** returns `teamMembers[]` with `id` (encoded
  `user_…` string), `email`, `name`, `role`, `isRemoved` — and **no
  timestamp field of any kind**
  (https://cursor.com/docs/account/teams/admin-api).
- **`GET /teams/audit-logs`** supports `startTime`/`endTime` (ISO-8601
  strings such as `2024-01-15T12:00:00Z`, unix timestamps, or relative
  shortcuts; defaults are 7 days ago → now when omitted), `eventTypes`,
  `search`, `users`, `page` (1-indexed, default 1) and `pageSize`
  (1–500, default 100); "Events are returned oldest first"; the response
  carries `events[]` (`event_id`, `timestamp` ISO-8601 with
  milliseconds and `Z`, `ip_address`, `user_email`, `event_type`,
  `application_type`, `event_data` object) and a `pagination` object with
  `page`, `pageSize`, `totalCount`, `totalPages`, `hasNextPage`,
  `hasPreviousPage`; **"Date range cannot exceed 30 days. Make multiple
  requests for longer periods."**
  (https://cursor.com/docs/account/teams/admin-api).
- **`POST /teams/daily-usage-data`** takes required `startDate`/`endDate`
  in **epoch milliseconds**, optional `page`/`pageSize`; without them it
  returns only active users, with them it returns data "for all team
  members with a membership during the requested date range" plus an
  `isActive` field — the documented example sends `pageSize: 1000`;
  **the date range cannot exceed 30 days**; rows in `data[]` carry
  `userId` (number), `day` (ISO date), `date` (epoch milliseconds;
  `1710720000000` = `2024-03-18T00:00:00Z` in the example), `email`,
  `isActive`, integer counters (`totalLinesAdded`, `totalAccepts`,
  `composerRequests`, `chatRequests`, `agentRequests`, `cmdkUsages`,
  `subscriptionIncludedReqs`, `apiKeyReqs`, `usageBasedReqs`,
  `bugbotUsages`, …) and nullable strings (`mostUsedModel`,
  `applyMostUsedExtension`, `tabMostUsedExtension`, `clientVersion`); the
  paginated response's `pagination` object carries `page`, `pageSize`,
  `totalUsers`, `totalPages`, `hasNextPage`, `hasPreviousPage`; data is
  aggregated hourly and Cursor recommends polling at most once per hour
  (https://cursor.com/docs/account/teams/admin-api).
- **`POST /teams/spend`** was considered: its windows are half-open
  `[startDate, endDate)` with a 31-day cap, but its rows (`userId`,
  `name`, `email`, `role`, `spendCents`, …) carry **no per-record
  timestamp** — the window is the query, not the record — so it cannot
  satisfy the record-time window contract (same doc page).
- The cursor.com docs pages above are served (after redirect) from the
  same content under `docs.grok.com/build/agents-window/…`; the API host
  remains `https://api.cursor.com` in every documented example.

## Goals / Non-Goals

**Goals:**

- A `CursorConnector` with `name = "cursor"` exposing the fixed
  `daily_usage` and `audit_logs` streams, behaviorally isomorphic to the
  buildkite/auth0 connectors' obligations (same error wording shape,
  same zero-batch drift guarantee, same deterministic batch order).
- Window placement on immutable time fields only (`date`, `timestamp`),
  exact half-open client-side filtering, and deterministic `(time, id)`
  batch order, so reruns over an unchanged team are byte-identical.
- Basic authentication configured through `BALT_CURSOR_API_KEY` with
  constructor-first precedence; stdlib-only HTTP behind an injectable
  transport seam so tests need no network.
- Correct handling of both documented range caps (30 days per request)
  and both documented rate limits (20 req/min), with no in-process retry.
- The five mandated test cases plus chunking, request-construction, and
  pagination coverage, all with a mocked transport.

**Non-Goals:**

- No third-party Cursor SDK and therefore no `balt-etl[cursor]` extra —
  the house rule (AGENTS.md, ADR 0003) keeps the HTTP transport
  standard-library only, and a static Basic-auth GET/POST needs no SDK.
- No `members` stream: `GET /teams/members` returns no timestamp field
  (verified above), so it cannot satisfy the half-open window contract —
  the same precedent as auth0 excluding `connections`. Per-member
  coverage instead comes from `daily_usage` in paginated mode, which
  returns a row per member-day for every member with membership in the
  range.
- No `spend` stream (no per-record timestamp, verified above) and no
  `filtered-usage-events` stream in this change: its per-event
  projection and inclusive-bound semantics deserve their own verified
  design pass; both are listed as follow-ups.
- No write/admin endpoints (member invites, seat limits, key
  management), no Analytics API (enterprise-only, separate ETag caching
  contract), no ETag/`If-None-Match` handling, no writes of any kind, no
  schema introspection or auto-discovery.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey design Decision 7).
- No in-process rate-limit waiting or retry: 429 is reported, the
  orchestrator owns backoff (gong/auth0 precedent).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/cursor/` folder with `__init__.py` re-exporting
   `CursorConnector`, `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary, schemaless sources →
   caller-declared bindings, no `schemas.py`), Cursor's usage rows and
   audit events come from a SaaS API with documented fixed response
   shapes (field lists verified above), so streams are declared once as
   module-level frozen `StreamSpec` constants in `schemas.py` — the
   postgres/buildkite pattern named in AGENTS.md.
2. **Two streams, `daily_usage` and `audit_logs`; members and spend
   excluded.** Both chosen streams are windowable on immutable,
   record-level times and carry real pipeline value (per-member AI
   productivity/usage analytics, security audit reporting).
   `GET /teams/members` and `POST /teams/spend` rows have no record-level
   timestamp (verified above) and cannot satisfy the window contract.
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   paginated GET and the JSON POST bodies behind an injectable
   `transport=` callable (the buildkite/ashby/auth0 seam), so tests swap
   in a canned fake. `pyproject.toml` gains nothing: core stays
   `pyarrow` + `pydantic-settings`.
4. **Windows key on immutable record times: `date` for `daily_usage`,
   `timestamp` for `audit_logs`.** Daily usage rows are fixed aggregates
   for one UTC day and audit events are immutable, so ascending page
   order is stable under concurrent team activity; nothing is keyed on a
   mutable field, so reruns of the same window cannot drift between
   `event_date` partitions. `date` arrives as epoch milliseconds and is
   normalized to tz-aware UTC; `timestamp` arrives as an ISO-8601 `Z`
   string and is parsed to tz-aware UTC.
5. **The window itself is the server-side range; the client-side check
   is authoritative.** `audit_logs` sends `startTime`/`endTime` as
   ISO-8601 UTC instants derived only from the window (never the
   documented relative shortcuts or omitted bounds, whose defaults are
   wall-clock-relative); `daily_usage` sends `startDate`/`endDate` as
   epoch milliseconds. Neither endpoint documents its bound
   inclusiveness, so every returned record is re-checked against the
   exact half-open bounds client-side — the request range only narrows
   traffic, it never decides membership (auth0 Decision 5 posture).
6. **30-day range cap → deterministic segment split, not midpoint
   recursion.** Both endpoints reject ranges over 30 days, so any window
   longer than 30 days is split into consecutive half-open segments of
   at most 720 hours that exactly partition `[start, end)`, requested in
   ascending order. Because the segments are half-open and the
   client-side check is against the segment's own bounds, a record on a
   segment boundary is emitted exactly once (inclusive server bounds may
   return it twice; the checks drop the wrong-side copy). Midpoint
   recursion (buildkite/auth0's answer to a *result-count* cap) is not
   needed: the constraint here is on the request range, which the window
   alone determines.
7. **Determinism and batching mirror buildkite/auth0.** The whole window
   is fetched before the first batch is yielded (a failed page can never
   emit partial results), rows are sorted by `(time field, id)` —
   `date`+`user_id` for `daily_usage`, `timestamp`+`event_id` for
   `audit_logs` — and emitted as
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   10,000 rows (`_BATCH_ROWS`). `event_data` objects are serialized to a
   canonical JSON string (`sort_keys=True`, compact separators) so
   byte-identical reruns hold even for nested payloads. No wall-clock
   time enters the pipeline: bounds come only from `ExtractWindow`.
8. **Config: `CursorSettings` (`pydantic-settings`) + constructor
   override.** The single field `api_key` loads from
   `BALT_CURSOR_API_KEY` (its description names the variable); an
   explicit constructor `api_key` wins; a missing value raises naming
   the variable. The base URL stays a module constant
   (`https://api.cursor.com`) because it is not tenant-specific — tests
   inject the transport rather than repointing the URL.
9. **Authentication: static Basic key, no token exchange.** Every data
   request sends `Authorization: Basic base64("<api_key>:")` (empty
   password, as documented). There is no token endpoint and therefore
   nothing expiring to track — no clock comparison anywhere. A 401/403
   raises an actionable error naming the endpoint and the likely causes
   (invalid/revoked key, or a fine-grained key missing the endpoint's
   scope); both statuses are treated as "a key that can't make this
   call", per the docs' guidance on `GET /teams/members`.
10. **Rate limits: design around them, never retry in-process.**
    Requests are strictly sequential (no parallelism that would multiply
    bursts), `pageSize=500` (audit logs) and `pageSize=1000` (daily
    usage, the documented example value) minimize request count, and no
    polling loop runs inside `extract()`. On HTTP 429 the connector
    raises an error that includes the `Retry-After` value verbatim with
    **no automatic retry** (house precedent: gong, auth0, hubspot). The
    orchestrator re-runs the same window, which stays idempotent under
    Decision 7. Cursor's "poll at most once per hour" guidance for
    daily usage is a cadence constraint on the orchestrator, documented
    in the README, not something a single extract can violate.
11. **Schema drift follows the buildkite/auth0 rules exactly.** Each
    fetched page is checked before projection: a declared column absent
    from *every* record of a page raises naming stream and column with
    zero batches; a declared column missing from only some records emits
    NULL for those rows (JSON-absent ≡ SQL NULL), which is why every
    column is nullable in the schemas. Undeclared source fields are
    dropped. The window time value must parse (epoch-ms int or ISO-8601
    string); an unparsable or null window time excludes the record (SQL
    NULL semantics, matching buildkite and valkey); documented
    JSON-`null` fields (`mostUsedModel`, `clientVersion`, …) emit NULL;
    other declared columns are copied with `bool`/`str`/`int` type
    checks per their declared Arrow type. `event_date` is derived from
    the stream's time field so `overwrite_partition` stays idempotent.
12. **Tests fake the transport.** `tests/test_cursor_connector.py`
    injects a canned transport implementing the paginated GET and the
    JSON POST, covering the five mandated cases plus: request
    construction (ISO `startTime`/`endTime` and `page`/`pageSize` query
    for audit logs; epoch-ms `startDate`/`endDate` and always-on
    `page`/`pageSize` body for usage), boundary records at window and
    segment edges, short-page and `hasNextPage=false` termination, a
    45-day window split into exactly two ordered segment requests,
    the Basic auth header, constructor-over-env precedence, canonical
    `event_data` serialization, and batch flush at `_BATCH_ROWS=2`. The
    contract gate registers a `_cursor_contract_case` factory that sets
    `BALT_CURSOR_API_KEY` and monkeypatches the transport, mirroring
    `_auth0_contract_case`.

## Risks / Trade-offs

- **Server bound inclusiveness is not documented** for either endpoint.
  The client-side half-open check keeps *membership* exact for everything
  the server returns; the residual risk is a record sitting on an exact
  segment-boundary millisecond that the server declines to return for
  either segment. This is measure-zero in practice (segment boundaries
  are whole hours offset from typical event times only by coincidence of
  the window start) and matches the accepted posture for auth0's
  undocumented search-bound precision; if Cursor ever documents
  exclusive bounds, sending overlapping boundary instants costs nothing
  to add.
- **Rate limits are low (20 req/min for both endpoints)** and the
  audit-logs surface is dense: a quarter of daily audit events at
  `pageSize=500` is ~18 requests, fine, but a year-long window is ~24
  chunked ranges and large teams can approach the limit. The actionable
  429 plus idempotent rerun is the house answer over in-process sleeping,
  which would fight the orchestrator's own retry policy.
- **`daily_usage` data is aggregated hourly** and Cursor recommends
  polling at most once per hour, so extracting a window that includes
  the current day can capture still-settling counts. Windows keyed on
  completed days are stable; the README will note that the current day
  may change upstream (same class of lag as buildkite's in-flight
  builds).
- **Page-level column presence** means a page where every row lacks a
  declared column (e.g. every `audit_logs` row in a page omitting
  `event_data`) raises a drift error; that is the mandated zero-batch
  drift guarantee working as specified, and the declared columns are the
  documented fields of each response.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/valkey/auth0).
- **Enterprise-only availability** means the connector is inert on
  lower tiers (the key itself cannot be created there); the README states
  the plan requirement up front rather than surfacing it as a runtime
  mystery.
- **No member-dimension stream** (Decision 2): teams wanting
  `GET /teams/members` verbatim must wait for a change that can give it a
  legitimate window semantic; `daily_usage`'s per-member rows cover the
  join key (`userId`/`email`) for the streams that do have one.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): a
`filtered-usage-events` stream (per-event usage with inclusive bounds
and its own dedup design), a members or spend stream only if Cursor
adds a record-level timestamp, and Analytics API streams behind the same
stdlib seam.
