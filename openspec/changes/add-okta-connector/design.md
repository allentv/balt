# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
and jira connectors establish the house pattern for fixed-schema SaaS REST
sources: module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, and deterministic
whole-window batching. This connector follows that pattern for the Okta
REST API (Users + System Log).

Driver facts verified against official sources:

- **Auth schemes.** The Core Okta API documents exactly two options for
  the management endpoints: OAuth 2.0/OpenID Connect access tokens and
  API tokens sent as `Authorization: SSWS <token>`; the API-token guide
  carries an explicit note that "Okta strongly recommends using the
  OAuth 2.0 authentication scheme … rather than relying on the
  Okta-proprietary `SSWS` API token scheme"
  (https://developer.okta.com/docs/reference/core-okta-api/,
  https://developer.okta.com/docs/guides/create-an-api-token/main/).
  Obtaining Okta-scoped OAuth 2.0 tokens for machine-to-machine use
  requires the client-credentials grant against the Okta org
  authorization server with a `private_key_jwt` client assertion
  (RS256-signed JWT registered as the service app's JWK) — the
  client-id/client-secret methods are rejected for that flow
  (https://developer.okta.com/docs/guides/set-up-oauth-api/main/,
  https://developer.okta.com/docs/guides/implement-oauth-for-okta-serviceapp/main/,
  https://developer.okta.com/docs/api/openapi/okta-oauth/guides/client-auth).
  HTTP Basic is documented only as a browser/web authentication option,
  not as a management-API credential
  (https://developer.okta.com/books/api-security/authn/api-authentication-options/).
- **List users**: `GET /api/v1/users`, OAuth scope `okta.users.read`,
  supports `search` (SCIM-derived expression: top-level `id`, `status`,
  `created`, `activated`, `statusChanged`, `lastUpdated`, plus profile
  attributes; operators `eq`, `gt`, `ge`, `lt`, `le`, `sw`, `co`;
  date literals in ISO-8601 `YYYY-MM-DDTHH:mm:ss.SSSZ`, URL-encoded),
  `filter` (a much narrower property set that does **not** include
  `created`), `q` (no pagination), `after` cursor, and `limit` (default
  200; 10 when `q` is given). "This operation supports pagination";
  `search` results come from an eventually consistent store and, unlike
  the plain listing, include `DEPROVISIONED` users
  (https://developer.okta.com/docs/api/openapi/okta-management/management/tags/user/other/listusers).
- **User object**: `created` is a read-only, server-managed ISO-8601
  timestamp ("The timestamp when the user was created"), alongside
  `activated`, `statusChanged`, `lastUpdated`, `lastLogin`; profile
  attributes (`login`, `email`, `firstName`, `lastName`, …) live in a
  nested `profile` object
  (https://developer.okta.com/docs/api/openapi/okta-management/management/tags/user/other/getuser,
  https://github.com/okta/okta-sdk-python/blob/master/docs/User.md).
- **List System Log events**: `GET /api/v1/logs`, OAuth scope
  `okta.logs.read`. `since`/`until` are ISO-8601 bounds on `published`;
  supplying **both** makes the request *bounded*, which "guarantees
  events are ordered and filtered by `published`", returns them in
  ascending `published` order by default (`sortOrder` default
  `ASCENDING`), and yields finite pages whose last page has **no**
  `next` link. `limit` is 0–1000 (default 100). A SCIM `filter`
  expression supports `eventType eq "user.session.start"` style event
  filters, but "the `published` attribute can't be used in a filter
  expression" — it conflicts with `since`/`after`/`until`
  (https://developer.okta.com/docs/reference/system-log-query/,
  https://developer.okta.com/docs/api/openapi/okta-management/management/tags/systemlog/other/listlogevents).
- **LogEvent shape**: `uuid`, `published` (ISO-8601, millisecond
  precision, e.g. `2024-06-11T22:23:07.777Z`), `eventType` (string such
  as `user.session.start`), `displayMessage`, `severity`
  (`DEBUG|INFO|WARN|ERROR`), `outcome.result` (enum `SUCCESS`,
  `FAILURE`, …), a always-present `actor` object (`id`, `type`,
  `alternateId`, `displayName`), and a `client` object whose
  `ipAddress` is only present when the event was HTTP-triggered; the
  `target[]` array's ordering is not stable
  (https://developer.okta.com/docs/reference/api/system-log/#logevent-object-annotated-example,
  https://github.com/okta/okta-sdk-golang/blob/v7.0.0/okta/model_log_event.go).
- **Pagination**: cursor-based, "not on page number"; the cursor is
  opaque and specified in `before`/`after`, and links arrive in the
  `Link` response header (`rel="self"`, `rel="next"`). Okta warns to
  follow the returned link values instead of building URLs, since query
  parameters and cursor formats may change without notice; end of list
  = response with no `next` link (https://developer.okta.com/docs/api,
  https://developer.okta.com/docs/reference/core-okta-api/).
  The System Log is the documented exception: *polling* queries
  (ascending with no `until`) always carry a `next` link — bounded
  queries do not (https://developer.okta.com/docs/reference/system-log-query/).
- **Rate limits**: org/endpoint buckets answered with HTTP 429 Too Many
  Requests; responses carry `X-Rate-Limit-Limit`, `X-Rate-Limit-Remaining`,
  and `X-Rate-Limit-Reset` (UTC epoch seconds); the error code is
  `E0000047`
  (https://developer.okta.com/docs/reference/rate-limits/,
  https://developer.okta.com/docs/reference/rl2-monitor/,
  https://developer.okta.com/docs/reference/error-codes/).

## Goals / Non-Goals

**Goals:**

- An `OktaConnector` with `name = "okta"` exposing the fixed `users` and
  `logs` streams, behaviorally isomorphic to the buildkite/jira
  obligations (same error wording shape, same zero-batch drift
  guarantee).
- Window placement on immutable time fields only (`created`,
  `published`), with exact half-open client-side filtering and
  deterministic `(time, id)` batch order, so reruns over an unchanged
  org are byte-identical.
- `BALT_OKTA_ORG_URL` / `BALT_OKTA_API_TOKEN` configuration with
  constructor-first precedence; stdlib-only HTTP behind an injectable
  transport seam so tests need no network.
- The mandated five test cases plus query-construction, cursor
  following, and error-translation coverage, all with a mocked
  transport.

**Non-Goals:**

- No OAuth 2.0 `private_key_jwt` flow and therefore no
  `balt-etl[okta]` extra — minting Okta-scoped access tokens requires
  RS256 JWT signing (a crypto dependency) and registered service-app
  keys, while `SSWS` is one of the two officially supported schemes and
  needs only a static header (Decision 3). A follow-up change can add
  the OAuth flow behind an extra if a tenant's policy demands it.
- No third-party Okta SDK (`okta-sdk-python` PyPI package): a
  read-only GET pipeline over two endpoints needs no client library.
- No event-type or attribute pre-filtering: the `logs` stream captures
  all event types and the `users` stream all users created in the
  window; downstream consumers filter (a constructor-level
  `event_types` filter can be a follow-up).
- No `groups`/`apps`/directories or other admin-inventory streams, no
  writes of any kind, no schema introspection or auto-discovery.
- No shared base class or shared module with the concurrent
  `add-auth0-connector` change — both solve "identity provider → users
  + system-event logs", but the protocol is structural and duplication
  over coupling is the house precedent (postgres/redshift,
  valkey/redis). This change is an independent duplicate, authored
  without reading that change's in-progress directory.

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/okta/` folder with `__init__.py` re-exporting
   `OktaConnector`, `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary, schemaless sources →
   caller-declared bindings, no `schemas.py`), Okta users and System
   Log events come from a documented API with fixed object schemas, so
   streams are declared once as module-level frozen `StreamSpec`
   constants in `schemas.py` — the postgres/buildkite pattern named in
   AGENTS.md.
2. **Two streams, `users` and `logs`.** They are the identity and audit
   records this change targets and both window on immutable server-set
   times. `groups`, `apps`, and other admin resources are inventory
   configuration rather than windowed records; they can be added by a
   follow-up change if a windowable field and pipeline need appear.
3. **Authentication: static `SSWS` API token, deliberately not OAuth
   2.0.** Every request sends `Authorization: SSWS <token>` with the
   org-scoped token from `BALT_OKTA_API_TOKEN`. Okta's current
   recommendation is OAuth 2.0 (verified above), but its
   management-API token flow mandates `private_key_jwt` — RS256
   signing would pull a crypto library into a connector that otherwise
   needs only `urllib`, plus private-key provisioning and rotation
   ops, all for two read-only endpoints. The `SSWS` scheme remains
   officially supported, is a static header with **no token exchange
   at all** (no expiry math, no wall-clock anywhere in `extract()`),
   and pairs with the read-only `okta.users.read`/`okta.logs.read`
   scopes granted to a dedicated service-account admin — Okta's own
   API-token guidance. Basic auth is not a management-API option
   (verified above). Token rotation is an env-var update.
4. **Windows key on immutable times: `created` for users, `published`
   for logs.** `lastUpdated`/`statusChanged` were considered for
   `users` (they would capture profile edits) but rejected: paging a
   list ordered or filtered by a field that mutates during extraction
   can reorder records between cursors, producing duplicates or
   misses, and rows would drift between `event_date` partitions on
   later runs. `created` is read-only and `published` is the System
   Log's own ordering key, so both traversals are stable under
   concurrent org activity. The consequence — profile updates are not
   re-extracted — is the same trade-off the Auth0 and buildkite
   connectors make.
5. **Server-side pre-filter + exact client-side half-open re-check,
   with one-second widening.** `users` sends
   `search=created ge "<start−1s>" and created lt "<end+1s>"`
   (URL-encoded; `created` is a documented `search` property and
   `filter` cannot express it), and `logs` sends
   `since=<start−1s>&until=<end+1s>` with `sortOrder=ASCENDING`.
   The pre-filter bounds are widened by one second on each side so no
   server-side inclusivity or timestamp-truncation behavior can drop a
   boundary record (the same reasoning as jira's second-precision JQL
   literals); Okta's literals are millisecond-precision, so widening
   only admits a few extra records that the exact client-side check
   discards. Membership is **always** decided by
   `start <= t < end` on the parsed value — the pre-filter only narrows
   traffic. A `null` window time excludes the record (SQL NULL
   semantics, matching buildkite/valkey).
6. **Cursor pagination, no result cap, no window splitting.** Both
   endpoints paginate with `Link: rel="next"` + opaque `after`
   cursors; the connector follows each returned link verbatim (never
   rebuilds URLs, per Okta's warning) and stops when a response has no
   `next` link. `users` requests `limit=200`, `logs` `limit=1000`.
   Unlike Auth0's 1,000-result search cap, Okta documents no result
   ceiling on cursor pagination, and bounded System Log queries are
   guaranteed finite — so the Auth0/buildkite midpoint-split machinery
   is unnecessary here and is explicitly not built.
7. **Determinism and batching mirror buildkite.** The whole window is
   fetched before the first batch is yielded (a failed page can never
   emit partial results), rows are sorted by `(time field, id)` —
   `id` for users, `uuid` for logs — and emitted as
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   10,000 rows. No wall-clock time enters the pipeline: bounds come
   only from `ExtractWindow`, and there is no token-expiry clock to
   consult because the `SSWS` header is static.
8. **Config: `OktaSettings` (`pydantic-settings`) + constructor
   override.** Fields `org_url` and `api_token` load from
   `BALT_OKTA_ORG_URL` and `BALT_OKTA_API_TOKEN` (each field
   description names its variable); explicit constructor arguments win;
   missing values raise naming the variable. The org URL may appear
   with or without scheme and with a trailing slash (all normalized);
   data requests always target `https://<host>/api/v1/...`.
9. **Error translation over a github-style transport seam.**
   `Transport = Callable[[url, headers], TransportResponse]` where
   `TransportResponse` carries `body` plus the `Link` header (the
   github/buildkite seam — pagination here needs the header). The
   stdlib implementation raises `urllib.error.HTTPError` on non-2xx
   (carrying status and headers) and `urllib.error.URLError` on
   connection failure; the connector translates: 401/403 → actionable
   error naming the endpoint, status, and the required
   `okta.users.read`/`okta.logs.read` scopes (usual causes: missing or
   rotated token, insufficient grants); 429 → error including
   `X-Rate-Limit-Limit`, `X-Rate-Limit-Remaining`, and
   `X-Rate-Limit-Reset` verbatim plus `E0000047`, with **no automatic
   retry** — the house precedent (gong reports `Retry-After` without
   retrying; hubspot and x_ads raise actionable 429s), and the
   orchestrator's rerun of the same window stays idempotent under
   Decision 7; `URLError` → chained `ConnectionError` preserving the
   cause; success bodies that are not JSON arrays → `ValueError`
   naming the endpoint, raised before any batch.
10. **Schema drift follows the buildkite rules exactly.** Each page is
    checked before projection: a declared column absent from *every*
    record of a page raises naming stream and column with zero batches;
    a declared column missing from only some records emits NULL for
    those rows (JSON-absent ≡ SQL NULL), which is why every column is
    nullable. Undeclared source fields are dropped — notably the whole
    `credentials` object, `target[]`, `securityContext`, and other
    payload baggage. Timestamp columns are ISO-8601 strings parsed to
    tz-aware UTC (non-string or unparsable → error naming stream and
    column). Nested Okta objects are flattened at declaration time
    (`profile.login` → `login`, `outcome.result` → `outcome_result`,
    `client.ipAddress` → `client_ip`). `event_date` is derived from
    the stream's time field so `overwrite_partition` stays idempotent.
11. **Tests fake the transport.** `tests/test_okta_connector.py`
    injects a canned transport returning `TransportResponse(body,
    link)` (and raising constructed `HTTPError`s), covering the five
    mandated cases plus: `Authorization: SSWS` header construction,
    users `search` literal (widened bounds, URL encoding), logs
    `since`/`until`/`sortOrder`/`limit`, boundary records,
    `rel="next"` following across pages and no-link termination,
    constructor-over-env precedence, 401/429/malformed-body
    translation, and batch flush at `_BATCH_ROWS=2`. The contract gate
    registers an `_okta_contract_case` factory that sets both
    `BALT_OKTA_*` variables and monkeypatches the transport, mirroring
    `_jira_contract_case`.

## Risks / Trade-offs

- **`search` on users is eventually consistent** (documented): a
  user created milliseconds before extraction may be absent from the
  window. Because `created` is immutable, a rerun over the same window
  deterministically picks the record up — accepted over the alternative
  (`filter` cannot express `created` ranges at all).
- **Bounded System Log queries can lag**: Okta documents that "some
  events may be delayed, so not all events for the range may be
  present". The idempotent rerun of the same window is the house
  answer; `event_date` partition overwrite makes the retry a clean
  replacement.
- **Page-level column presence**: `displayMessage` and especially
  `client.ipAddress` (absent for non-HTTP-sourced events) are not
  guaranteed on every event; a page where every record lacks a
  declared column raises the mandated drift error rather than
  NULL-filling. The declared columns were chosen as near-universal
  (guaranteed or near-guaranteed per the LogEvent schema), and the
  failure names the exact stream/column to drop if a tenant's event
  mix trips it.
- **Dependence on `Link`-header semantics**: if Okta ever changes the
  cursor format, following links verbatim (per Okta's own guidance)
  is the only resilient strategy; end-of-list is the documented
  absence of `next` on bounded/paginated queries.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/valkey).
- **Free/org-default rate-limit buckets** will 429 on large windows;
  sequential requests, `limit=200`/`limit=1000` page sizes, and the
  pre-filter minimize request count, while the actionable error plus
  idempotent rerun is the house answer over in-process sleeping that
  would fight the orchestrator's retry policy.
- **SSWS tokens are org-wide and unscoped** (Okta's stated objection):
  mitigated by issuing the token from a dedicated least-privilege
  service account whose admin grants are limited to
  `okta.users.read`/`okta.logs.read`, and by the connector being
  strictly read-only GETs.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): an OAuth 2.0
`private_key_jwt` mode behind `balt-etl[okta]` if tenant policy
requires it, an optional `event_types` pre-filter for the `logs`
stream, and additional fixed streams (`groups`, `apps`) if windowable
fields and pipeline need appear.
