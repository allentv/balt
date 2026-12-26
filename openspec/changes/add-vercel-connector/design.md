# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, a server-side time
pre-filter plus an exact client-side half-open re-check, fetch-all-then-sort
determinism, and page-budget recovery. The auth0 change applies the same
pattern to bearer-token APIs. This connector follows that pattern for the
Vercel REST API.

Driver facts verified against official sources:

- **Base URL and auth**: all endpoints live under `https://api.vercel.com`
  (HTTP/1 and HTTP/2 over SSL) and authenticate with an access token in the
  `Authorization: Bearer <TOKEN>` header; tokens are created and managed on
  the Account Tokens page
  (https://vercel.com/docs/rest-api, https://vercel.com/docs/accounts/access-tokens).
  Team resources are addressed by appending `teamId` or `slug` as a query
  string parameter
  (https://vercel.com/docs/rest-api#accessing-team-resources).
- **Rate limits** are reported via `X-RateLimit-Limit`,
  `X-RateLimit-Remaining`, and `X-RateLimit-Reset` (Unix timestamp in
  seconds); when a limit is hit the API responds HTTP 429 with a
  `rate_limit_exceeded` error and also sends `Retry-After` (seconds)
  (https://vercel.com/docs/limits#rate-limits).
- **`GET /v7/deployments`** ("List deployments") authenticates with
  `bearerToken` and supports query parameters `since` ("Get Deployments
  created after this JavaScript timestamp"), `until` ("created before this
  JavaScript timestamp"), `limit` ("Maximum number of deployments to list
  from a request"), plus `projectId`, `target`, `state`, `teamId`, `slug`
  (https://vercel.com/docs/rest-api/deployments/list-deployments). The
  response is `{deployments, pagination}` where `pagination` carries
  `count`, `next`, `prev` and `next` is a "Timestamp that must be used to
  request the next page". In the deployment object, `created` is a
  **required** `number` — "Timestamp of when the deployment got created" —
  and `ready`/`buildingAt` are timestamps; `readyState`, `name`, `id`,
  `projectId`, `url` are required while `state` and `target` are optional
  strings and `url` is `null` while a deployment is still incomplete
  (same page).
- **Cursor direction**: the official Vercel CLI feeds the cursor back as
  the upper bound — `query.set('until', String(nextTimestamp))` from
  `pagination.next` — i.e. the list pages newest-to-oldest
  (https://github.com/vercel/vercel/blob/17d9ebaf/packages/cli/src/commands/list/index.ts).
- **`GET /v10/projects`** ("Retrieve a list of projects") supports `from`
  ("Query only projects updated after the given timestamp or continuation
  token"), `since`/`until` ("Query only projects updated after/before this
  JavaScript timestamp"), `limit`, `ids`, `search`, `teamId`, `slug`
  (https://vercel.com/docs/rest-api/projects/retrieve-a-list-of-projects).
  The response is `{projects, pagination}`; `pagination` is a `oneOf` of
  continuation-token shapes (`count` + `next`, or `count` + `next` +
  `prev`), which is why `from` accepts "timestamp **or** continuation
  token". Project objects require `accountId` and `name`/`id`, and carry
  optional numeric `createdAt` and `updatedAt`.
- **Projects time filters key on `updated`, not `created`** (the `from`,
  `since`, and `until` wording above), which makes them unusable as a
  server-side pre-filter for a creation-time window (see Decision 5).
- **`GET /v5/domains`** was evaluated and deferred: `createdAt` is
  required ("Timestamp in milliseconds when the domain was created in the
  registry") and `since`/`until` filter on creation time, but the docs
  only say `pagination.next` is a "Timestamp that must be used to request
  the next page" without naming the parameter that receives it; unlike
  deployments, no official client source disambiguates it
  (https://vercel.com/docs/rest-api/domains/list-all-the-domains).

## Goals / Non-Goals

**Goals:**

- A `VercelConnector` with `name = "vercel"` exposing the fixed
  `deployments` and `projects` streams, behaviorally isomorphic to the
  buildkite connector's obligations (same error wording shape, same
  zero-batch drift guarantee, same deterministic batch order).
- Window placement on immutable creation times only, with exact half-open
  client-side filtering and deterministic `(time, id)` batch order, so
  reruns over an unchanged account are byte-identical.
- Access-token configuration through `BALT_VERCEL_*` environment
  variables with constructor-first precedence; stdlib-only HTTP behind an
  injectable transport seam so tests need no network.
- The mandated five test cases plus query-construction, cursor-termination,
  and deduplication coverage, all with a mocked transport.

**Non-Goals:**

- No official `vercel` Python/JS SDK and therefore no
  `balt-etl[vercel]` extra — the house rule (AGENTS.md, ADR 0003) keeps
  the HTTP transport standard-library only, and unlike valkey (where the
  driver *is* the protocol) a static bearer-token GET needs no SDK.
- Read-only: no deployment creation/deletion, no domain or environment
  writes, no mutation endpoints of any kind.
- No `domains` stream in this change (cursor parameter unverifiable from
  official docs, above), no deployment events or analytics endpoints.
- No server-side creation-window pre-filter for `projects` — the API's
  time filters key on `updated` (Decision 5).
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift; valkey design Decision 7).
- No `updated`-keyed incremental stream: a mutable order key breaks
  stable pagination and drifts between `event_date` partitions (auth0
  Decision 4 rationale).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/vercel/` folder with `__init__.py` re-exporting
   `VercelConnector`, plus `connector.py`, `schemas.py`, `README.md`,
   `CHANGELOG.md`. Unlike neo4j/valkey (arbitrary, schemaless sources →
   caller-declared bindings, no `schemas.py`), Vercel deployments and
   projects come from a documented SaaS API with fixed object shapes, so
   streams are declared once as module-level frozen `StreamSpec`
   constants in `schemas.py` — the postgres/buildkite pattern mandated by
   AGENTS.md ("Schema Definition"), with no second schema source.
2. **Two streams: `deployments` and `projects`.** Both window on
   immutable creation times and carry real pipeline value (deployment
   history/DTLR analytics, project inventory). `domains` is documented
   above as deferred; other candidates (deployment events, billing,
   observability) are per-resource or non-windowable list endpoints and
   are left for future changes. `DEPLOYMENTS_SCHEMA` declares `id`,
   `project_id`, `name`, `url` (nullable — incomplete deployments carry
   `null`), `ready_state`, `state` (nullable), `target` (nullable),
   `created_at` (window field, `tz="UTC"`), `ready_at` (nullable,
   `tz="UTC"`), and the derived `event_date`. `PROJECTS_SCHEMA`
   declares `id`, `name`, `account_id`, `framework` (nullable),
   `created_at` (nullable `tz="UTC"` — the API marks `createdAt`
   optional), and `event_date`. Every `StreamSpec` uses the default
   `write_mode="overwrite_partition"` keyed on `("event_date",)`, so
   retries and backfills are idempotent without Iceberg equality deletes.
3. **Stdlib transport, no SDK, no extra.** `_stdlib_transport(url,
   headers)` performs GETs via `urllib.request` behind an injectable
   `transport=` callable (the buildkite/ashby seam), returning body plus
   response headers so rate-limit headers are readable; tests swap in a
   canned fake. `pyproject.toml` gains nothing: core stays `pyarrow` +
   `pydantic-settings`, and ADR 0003's optional-extra machinery is not
   triggered.
4. **Windows key on immutable creation times: `created` for deployments,
   `createdAt` for projects** (exposed as `created_at`). Rejected
   alternatives: deployments `ready` is `null` until/unless a build
   finishes, so windowing on it would silently drop failed/canceled
   deployments; projects `updatedAt` mutates, so cursor pages ordered by
   it can reorder records mid-extraction (duplicates/permanent misses)
   and rows would drift between `event_date` partitions on later runs.
   Creation times never change, so pagination is stable under account
   activity. The consequence — later updates are not re-extracted — is
   the same accepted posture as auth0/buildkite.
5. **Server-side pre-filter only where it filters the window's own
   field.** Deployments requests carry `since=start_ms` and
   `until=end_ms` (JavaScript epoch milliseconds derived from the
   tz-aware UTC window) — the API documents both as creation-time bounds.
   Projects get **no** server-side time filter: its `since`/`until`/
   `from` filter on *updated* time, and `updated >= created` only makes
   `since` a safe narrowing of a created-window — `until` would wrongly
   drop projects created inside the window but updated after it — so the
   connector walks the full continuation cursor and filters client-side.
   Regardless of what the server sends, every record is re-tested
   against `start <= t < end` exactly like buildkite's
   `created_from`/`created_to` handling: server bound inclusiveness is
   not contractual, so the pre-filter narrows traffic but never decides
   membership.
6. **Deterministic cursor pagination with explicit stop conditions.**
   Deployments: request `limit`-sized pages with `since` held at the
   window start and `until` at the window end, feed
   `pagination.next` back as `until` (official CLI semantics), and stop
   when the cursor is absent, `<= start_ms` (the remainder of the walk
   lies outside the window), or equal to the previous cursor (no-progress
   guard — a repeated cursor can never loop). Projects: request with
   `from=<pagination.next>` until the cursor is absent or repeats.
   Records are deduplicated by `id` across pages (page overlap or cursor
   boundary repeats cannot double-emit). All pages are fetched before the
   first batch is yielded (a failed page can never emit partial results,
   per the zero-batch drift guarantee), rows are sorted by
   `(created_at, id)`, and emitted as
   `pa.RecordBatch.from_pylist(records, schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000`. No wall-clock time enters the pipeline:
   bounds come only from `ExtractWindow`.
7. **Millisecond timestamps convert with integer arithmetic.** Window
   bounds go to the API as `int(dt.timestamp() * 1000)` millisecond
   bounds; API millisecond values become
   `datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=v)` —
   exact, with no float rounding at sub-millisecond precision. The
   window field must be an integer number; a boolean, string, or
   non-integer value raises naming the stream and column before any
   batch. `ready_at` parses the same way and may be `null` (emitted as
   SQL NULL). `event_date` is derived from `created_at` so
   `overwrite_partition` stays idempotent.
8. **Config: `VercelSettings` (`pydantic-settings`) + constructor
   override.** Fields `token` and optional `team_id` load from
   `BALT_VERCEL_TOKEN` and `BALT_VERCEL_TEAM_ID` (each field description
   names its variable; `SettingsConfigDict(env_prefix="BALT_VERCEL_")`);
   explicit constructor arguments win; a missing token raises naming
   `BALT_VERCEL_TOKEN`. When a team is resolved, `teamId` is appended to
   every request URL. Authentication is the static access token in the
   `Authorization: Bearer` header — there is no token endpoint, so no
   `expires_in` is read and no clock is consulted (zuora/auth0 token
   exchanges are not needed here).
9. **Failures are actionable; no in-process retry.** HTTP errors surface
   as `urllib.error.HTTPError` from the transport and are translated to
   `VercelAPIError` naming the endpoint and status (body excerpt when
   present): 401/403 adds guidance to check `BALT_VERCEL_TOKEN` scope and
   `BALT_VERCEL_TEAM_ID`; 429 additionally includes `Retry-After`,
   `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and
   `X-RateLimit-Reset` verbatim, with **no automatic retry** — the house
   precedent (gong/auth0 report rate-limit headers without retrying).
   Connection-level failures raise `ConnectionError` chained to the
   original `URLError`. A body that is not valid JSON, or a JSON object
   missing the documented `deployments`/`projects` array, raises naming
   the endpoint before any batch. The orchestrator re-runs the same
   window, which stays idempotent under Decision 6.
10. **Schema drift follows the buildkite/auth0 rules.** Each fetched page
    is checked before projection: a declared column (other than the
    window time field) absent from *every* record of the page raises
    naming stream and column with zero batches; a declared column missing
    from only some records emits NULL for those rows (JSON-absent ≡ SQL
    NULL), which is why every non-window column is nullable in the
    schemas. Undeclared source fields are dropped. A missing/NULL window
    time excludes the record instead of raising (SQL NULL semantics,
    matching valkey) — this is also what makes projects' optional
    `createdAt` well-defined. Nested Vercel objects (`creator`,
    `team`, `link`) are deliberately not projected; only scalar declared
    columns are read.
11. **No cross-connector shared code.** `balt.connectors.vercel` imports
    nothing from any other connector package; the transport seam,
    error class, and settings class are defined locally even though
    buildkite/auth0 have near-identical shapes — independent duplication
    is the house precedent (postgres/redshift; AGENTS.md prohibits shared
    registries/base classes).
12. **Tests fake the transport.** `tests/test_vercel_connector.py`
    injects a canned transport implementing the paginated GETs, covering
    the five mandated cases plus: query-string construction
    (`since`/`until` in ms, `limit`, `teamId`, `from`), boundary
    records, cursor stop conditions (absent / at-or-before window start /
    repeated), page-overlap deduplication, constructor-over-env
    precedence, 429 header surfacing, and batch flush at
    `_BATCH_ROWS=2`. The contract gate registers a
    `_vercel_contract_case` factory that sets `BALT_VERCEL_TOKEN` and
    monkeypatches the transport, mirroring `_buildkite_contract_case`.

## Risks / Trade-offs

- **Server pre-filter precision is not contractual.** If Vercel
  interprets `since`/`until` inclusiveness differently than expected,
  the client-side check keeps results correct; the worst case is a denser
  page walk or an extra empty page request.
- **`projects` walks the full continuation cursor on every extract** —
  the API offers no creation-time filter, and fetching all pages is the
  only sound way to window on `createdAt`. Project counts are small
  (bounded by the account), so this costs a handful of requests; the
  cursor itself is keyed on *updated*, so relying on it for ordering
  metadata is avoided entirely by fetch-all-then-sort.
- **Optional `createdAt` on projects** means a project without one is
  excluded from every window. This is documented spec behavior (SQL NULL
  semantics), not a silent drop of otherwise-windowable data.
- **Cursor semantics rest on the official CLI's `until` feed.** The
  docs alone do not state which parameter receives `pagination.next`; if
  Vercel ever changes the direction, the no-progress guard prevents
  infinite looping and the client-side window filter still keeps output
  correct — but rows could go missing, which is why the choice is pinned
  to the official CLI source and covered by cursor-termination tests.
- **Full-window materialization in memory** before the first batch is
  required for the deterministic sort and the zero-batch failure
  guarantee; bounded by the orchestrator's window slicing (same
  trade-off as buildkite/auth0/valkey).
- **Page-level column presence** means a page where every record lacks a
  declared non-time column raises a drift error; that is the mandated
  zero-batch drift guarantee working as specified, and the declared
  columns are required or near-universal in Vercel's documented
  responses (`id`, `name`, `projectId`, `readyState`, `accountId`).
- **Rate limits (429)** surface as actionable errors carrying
  `Retry-After` and the `X-RateLimit-*` headers; the orchestrator's
  rerun is idempotent, so retrying at that layer is safe — accepted over
  in-process sleeping that would fight the orchestrator's own retry
  policy.
- **No live integration test**: same seam as the other connectors — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): a `domains` stream once
the cursor parameter for `pagination.next` is verifiable from official
sources, and optional stream bindings for `target`/`state`/`projectId`
filters on `deployments`.
