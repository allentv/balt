# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, server-side time
bounds on every request plus an exact client-side half-open re-check, and
deterministic `(time, id)` batch order. The cursor/auth0 changes are the
same pattern for token-authenticated APIs. This connector follows that
pattern for the LaunchDarkly REST API.

Driver facts verified against official sources:

- **Auth**: all requests are served at `https://app.launchdarkly.com` and
  authenticate with an `Authorization` header whose value is the access
  token itself — no `Bearer` prefix (the OpenAPI security scheme is
  `type: apiKey, in: header, name: Authorization`; "The preferred way to
  authenticate with the API is by adding an `Authorization` header
  containing your access token"; SDK/mobile/client-side keys "cannot be
  used to access our REST API")
  (https://launchdarkly.com/docs/api/environments/list-environments —
  embedded OpenAPI; https://launchdarkly.com/docs/guides/api/rest-api).
- **API version**: `LD-API-Version: 20240415` is the current version; the
  `20220603` version reaches end of life on December 31, 2026 and LaunchDarkly
  recommends setting the header explicitly on every request rather than
  relying on the token's default
  (https://launchdarkly.com/docs/guides/api/api-migration-guide).
- **`GET /api/v2/flags/{projectKey}`** accepts `limit` (default 20, max 100
  in version `20240415`), `offset`, `env`, `tag`, `summary`, `filter`,
  `sort`; responses carry `items`, `_links` and `totalCount`, and paging
  repeats with increasing `offset` until `items` is empty or `offset`
  exceeds `totalCount`; when `archived` is absent only unarchived flags are
  returned
  (https://launchdarkly.com/docs/api/feature-flags/list-feature-flags).
  The documented flag representation carries `key`, `name`, `description`,
  `kind`, `_version`, `creationDate` (epoch **milliseconds**, e.g.
  `1418684722483`), `temporary`, `tags`, `variations`, `defaults`,
  `clientSideAvailability`, and an `environments` map of per-environment
  targeting configuration (same docs, "Sample feature flag
  representation"). The list response has **no per-flag modification
  timestamp** — changes are recorded in the audit log instead.
- **`GET /api/v2/projects/{projectKey}/environments`** returns `items` +
  `_links` paginated (default 20). The `Environment` schema requires
  `_links`, `_id`, `key`, `name`, `apiKey`, `mobileKey`, `color`,
  `defaultTtl`, `secureMode`, `defaultTrackEvents`, `requireComments`,
  `confirmChanges`, `tags`, `critical` — and **no timestamp field of any
  kind**, although the endpoint supports `sort=createdOn` (LaunchDarkly
  tracks creation internally but does not surface it)
  (https://launchdarkly.com/docs/api/environments/list-environments).
- **`GET /api/v2/auditlog`** takes `before` and `after` ("A timestamp
  filter, expressed as a Unix epoch time in milliseconds. All entries this
  returns occurred before/after the timestamp"), `limit` (1–20, default
  10), `q`, `spec` (resource specifier), `member` (repeatable), `token`
  (repeatable). The collection is `items` + `_links`; paginated
  collections carry `first`/`prev`/`next`/`last` links. Each
  `AuditLogEntryListingRep` requires `_links`, `_id`, `_accountId`,
  `date` (UnixMillis, epoch ms), `accesses[]` (`action`, `resource`),
  `kind`, `name`, `description`, `shortDescription`; optional `comment`,
  `title`, `titleVerb`, `member` (`_id`, `email`, …), `token` (`_id`,
  `name`, …), `target` (`name`, `resources[]` of resource specifiers such
  as `proj/example-project:env/production:flag/example-flag`), `parent`
  (`resource`). Error bodies are `{code, message}` with codes such as
  `unauthorized`, `forbidden`, `rate_limited`, `invalid_request`
  (https://launchdarkly.com/docs/api/audit-log/list-audit-log-entries).
- **Resource specifiers**: environment resources are addressed
  `proj/<project-key>:env/<environment-key>`, flag resources deeper
  (`proj/*:env/*:flag/*`); the `spec` query parameter filters audit
  listings by resource
  (https://launchdarkly.com/docs/home/account/roles/role-resources,
  https://support.launchdarkly.com/hc/en-us/articles/16567840321179-How-to-filter-audit-log-entries-using-a-resource-specifier).

## Goals / Non-Goals

**Goals:**

- A `LaunchDarklyConnector` with `name = "launchdarkly"` exposing the
  fixed `flags`, `environments`, and `audit_events` streams,
  behaviorally isomorphic to the buildkite/auth0/cursor obligations (same
  error wording shape, same zero-batch drift guarantee, same deterministic
  batch order).
- Window placement on immutable or explicitly derived time fields
  (`creationDate`, audit `date`, join-derived `changed_at`), exact
  half-open client-side filtering, and deterministic batch order, so
  reruns over an unchanged account are byte-identical.
- Token + project configuration through `BALT_LAUNCHDARKLY_*` variables
  with constructor-first precedence; stdlib-only HTTP behind an
  injectable transport seam so tests need no network.
- The five mandated test cases plus audit-bound, join, and pagination
  coverage, all with a mocked transport.

**Non-Goals:**

- No third-party LaunchDarkly SDK (the generated `launchdarkly-api-client`
  packages) and therefore no `balt-etl[launchdarkly]` extra — the house
  rule (AGENTS.md, ADR 0003) keeps HTTP standard-library only, and these
  are plain authenticated GETs.
- No write endpoints (flag updates, segment management, audit-log
  subscriptions), no `expand` payloads, no `POST /api/v2/auditlog`
  search endpoint, no SDK-key-gated endpoints.
- No `segments`, `projects`, or `account-members` streams in this change —
  deferred, not rejected on windowability, except where noted in Risks.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey Decision 7, cursor Non-Goals).
- No in-process rate-limit waiting or retry: HTTP 429 is reported, the
  orchestrator owns backoff (gong/auth0/cursor precedent).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/launchdarkly/` folder with `__init__.py`
   re-exporting `LaunchDarklyConnector`, plus `connector.py`,
   `schemas.py`, `README.md`, `CHANGELOG.md`. LaunchDarkly flags,
   environments, and audit entries come from a SaaS API with documented
   fixed response shapes (verified above), so streams are declared once
   as module-level frozen `StreamSpec` constants in `schemas.py` — the
   postgres/buildkite pattern named in AGENTS.md. Unlike neo4j/valkey
   (arbitrary, schemaless sources → caller-declared bindings), nothing
   here is caller-declared.
2. **Three streams.** `flags` (flag inventory keyed on creation),
   `audit_events` (the change record), and `environments`. The hard
   problem is `environments`: the `Environment` schema has **no timestamp
   field** (verified above), so it can neither be window-filtered
   client-side nor sent bounds server-side. Three alternatives were
   considered:
   - *Full-snapshot stream (emit all environments for every window)* —
     rejected: it cannot produce a zero-row stream for an empty window,
     breaking the mandated empty-window case, and no connector in the
     repo window-independently emits rows (every implemented stream
     filters on a record timestamp).
   - *Excluding the stream* (the auth0 `connections` / cursor `members`
     / navan `users` precedent for timestampless resources) — rejected
     here because environments are named project configuration the
     change is explicitly scoped to; excluding them would silently drop
     a requested capability.
   - *Audit-correlated change window* — chosen: an environment is
     emitted when its **own resource** has at least one audit event
     inside the window. The audit log "maintains a record of all the
     changes made to any resource in the system", environments are
     addressable resources (`proj/<key>:env/<key>`), and audit `date` is
     epoch ms — a legitimate record-level time derived only from the
     window. Empty window → no matching audit events → zero rows;
     unchanged account → identical rows (Decision 6).
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   paginated GETs behind an injectable `transport=` callable (the
   buildkite/ashby/auth0/cursor seam), so tests swap in canned
   `{"items": [...], "_links": {...}}` payloads. `pyproject.toml` gains
   nothing: core stays `pyarrow` + `pydantic-settings`.
4. **Window placement.**
   - `flags`: `creationDate` (immutable epoch ms). The list endpoint
     exposes no modification timestamp (verified), and keying on a
     mutable field under offset pagination is exactly what auth0
     Decision 4 rejected (rows can move between pages mid-extraction).
     Consequence: a flag's *modifications* are captured by
     `audit_events`, not by re-emitting the flag — recorded here as an
     explicit semantic, not an omission.
   - `audit_events`: the entry's `date`. The request carries
     `after = window.start − 1 ms` and `before = window.end` (epoch ms),
     both computed only from `ExtractWindow`. The docs state `after`
     returns entries that "occurred after" the timestamp — read as
     strictly exclusive, subtracting 1 ms makes an entry at exactly
     `window.start` reachable at millisecond precision; if the server is
     in fact inclusive, the extra millisecond-earlier entry is dropped by
     the authoritative client-side check `start <= date < end`.
     `before = window.end` is correct whether the server treats it as
     exclusive (excludes `end` itself) or inclusive (client drops the
     boundary entry). Bounds are always sent; they are never omitted in
     favor of server defaults.
   - `environments`: join-derived `changed_at` (Decision 6), then the
     exact client-side half-open check on `changed_at`.
5. **The client-side check is authoritative; server bounds only narrow
   traffic.** Every returned record (flag `creationDate`, audit `date`,
   join-derived `changed_at`) is re-checked against the exact half-open
   `[start, end)` bounds before projection — the same posture as auth0
   Decision 5 and cursor Decision 5. The environment audit fetch narrows
   server-side with `spec=proj/<projectKey>:env/*` (verified syntax) so a
   dense account's flag/member churn does not dominate the join.
6. **The environment join is specifier-based, not kind-based.** For each
   in-window audit page, an entry *marks* an environment when one of its
   `target.resources[]` specifiers has `env/<key>` as its **terminal**
   segment (`proj/P:env/E` marks environment `E`; `proj/P:env/E:flag/F`
   is a flag change and does not mark `E` — flag changes belong to
   `audit_events`). The environment key is parsed from that segment; the
   marked key's `changed_at` is the maximum in-window audit `date` for
   the key (one row per environment, even when it changed many times in
   the window). After the audit pages are drained, the connector pages
   `GET /api/v2/projects/{projectKey}/environments` and emits the current
   configuration of every marked environment. Entries whose
   `target.resources` is absent or unparseable simply mark nothing —
   JSON-absent ≡ SQL NULL, never an error (an environment change whose
   entry omits the specifier is the residual gap recorded under Risks).
   The row carries current configuration with a window-time column —
   exactly the semantics of `flags` (current state, window membership by
   time), so the two streams compose consistently with `audit_events` as
   the per-event change record.
7. **Secrets never leave the API.** `apiKey` and `mobileKey` (environment
   SDK keys) are deliberately **not** projected even though they are in
   the response: SDK keys are credentials and must not land in a
   lakehouse. Declared columns are `key`, `name`, `changed_at`, `color`,
   `default_ttl`, `secure_mode`, `default_track_events`,
   `require_comments`, `confirm_changes`, `critical`, `tags` (canonical
   JSON).
8. **Determinism and batching mirror cursor.** The whole window is
   fetched before the first batch is yielded (a failed page can never
   emit partial results); rows sort by `key` (flags, environments) or
   `(date, id)` (audit events — `_id` is unique, a total order);
   JSON-valued columns (`tags`, `variations`, `defaults`,
   `environments`, `target_resources`, `accesses`) serialize to
   canonical JSON (`sort_keys=True`, compact separators) so byte-identical
   reruns hold for nested payloads; batches are
   `pa.RecordBatch.from_pylist(..., schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000`. `event_date` derives from the stream's time
   field so `overwrite_partition` stays idempotent; `primary_key` is the
   stream's id column (`key` / `_id`-derived `id`). No wall-clock time
   enters the pipeline.
9. **Config: `LaunchDarklySettings` (`pydantic-settings`) + constructor
   override.** `api_token` ↔ `BALT_LAUNCHDARKLY_API_TOKEN` and
   `project_key` ↔ `BALT_LAUNCHDARKLY_PROJECT_KEY`, each field's
   description naming its variable; an explicit constructor argument
   wins; a missing value raises naming the variable. The base URL stays
   a module constant (`https://app.launchdarkly.com`) — tests inject the
   transport rather than repointing the URL. Every request sends
   `LD-API-Version: 20240415` explicitly (verified recommendation).
10. **Error translation.** Error bodies are `{code, message}`:
    401/403 raise an actionable error including the `code`
    (`unauthorized`/`forbidden`) and the likely causes (invalid/revoked
    token, token lacking `read` scope on the project); 429 raises the
    `rate_limited` message with **no in-process retry**; HTTP-level
    failures and non-JSON or wrong-shape bodies raise naming the
    endpoint and status/context; connection failures raise chained
    `ConnectionError` preserving the original. A failure on any page of
    any stream happens before the first batch → zero batches.
11. **Schema drift follows the buildkite/auth0/cursor rules exactly.**
    Per fetched page: a declared column absent from *every* record of
    the page raises naming stream and column with zero batches; a
    declared column absent from only some records emits NULL for those
    rows (JSON-absent ≡ SQL NULL, which is why every column is
    nullable); undeclared source fields (e.g. `_version`,
    `clientSideAvailability`, `relatedFlag`, `_accountId`) are dropped,
    never read. The window time value must parse as epoch milliseconds —
    tolerant of the numeric *string* form, because the OpenAPI types
    `date` as `int64` while rendering its example as a quoted string;
    an unparsable or null window time excludes the record (SQL NULL
    semantics).
12. **Tests fake the transport.** `tests/test_launchdarkly_connector.py`
    injects a canned transport implementing the three GETs, covering the
    five mandated cases plus: audit request bounds (`after = start−1`,
    `before = end`, `spec=proj/<key>:env/*`, `limit=20`), `_links.next`
    termination and empty-`items`/`offset ≥ totalCount` termination for
    flags, the environment join (marked vs. unmarked entries, deep
    `flag`-under-`env` specifiers not marking the environment,
    `changed_at` = max in-window date, SDK keys absent from output),
    boundary records at both window edges, constructor-over-env
    precedence for both variables, missing-config wording, canonical
    JSON stability, and batch flush at `_BATCH_ROWS=2`. The contract
    gate registers a `_launchdarkly_contract_case` factory that sets the
    two `BALT_LAUNCHDARKLY_*` variables and monkeypatches the transport
    with populated fakes for all three streams.

## Risks / Trade-offs

- **Audit pagination is capped at 20 entries per request** and dense
  accounts generate many entries per window; a quarter of heavy audit
  traffic at `limit=20` is dozens of sequential requests. HTTP 429 is
  reported actionably with no in-process retry — the orchestrator re-runs
  the same window, which stays idempotent (house posture: cursor, gong).
- **An environment change whose audit entry carries no parseable
  `target.resources[]` specifier does not mark its environment**, so the
  current-configuration row is not emitted for that window. The entry
  itself still appears in `audit_events` (nothing is silently lost), and
  the next change to the environment re-emits it; this trades a rare
  missed snapshot row for a purely syntactic, kind-value-independent join
  rule (Decision 6).
- **Historical windows carry current configuration.** `flags` and
  `environments` rows are state-at-extract with window membership derived
  from time — a flag edited after the window shows its *current* body
  when its creation/change window is re-extracted. This is inherent to
  configuration-state streams without versioned reads; `audit_events` is
  the authoritative change record, and reruns only differ if the source
  changed (idempotency's precondition).
- **`changed_at` collapses multiple in-window environment changes to the
  latest one.** The full sequence lives in `audit_events`; the snapshot
  stream intentionally carries one row per environment.
- **Full-window materialization** before the first batch is required for
  the zero-batch failure guarantee and the deterministic sort; bounded by
  the orchestrator's window slicing (same trade-off as cursor, valkey,
  auth0).
- **Flag creation windowing fetches every page of the project's flags**
  before filtering client-side (the endpoint has no verified
  `creationDate` range filter that this design relies on). Project flag
  counts are typically thousands, well within one extract's budget.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): `segments` or
`projects` streams (both carry timestamped resources worth their own
window-mapping pass), an `env`-scoped flag-configuration stream, and
chunked audit windows if LaunchDarkly ever documents a range cap.
