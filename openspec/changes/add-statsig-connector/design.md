# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, server-side time
bounds where the API offers them plus an exact client-side half-open
re-check, and deterministic `(time, id)` batch order. The cursor change is
the same pattern for a key-authenticated JSON API. This connector follows
that pattern for the Statsig Console API.

Driver facts verified against official sources:

- **Base URL and auth**: Console API requests go to
  `https://statsigapi.net` and must carry the `STATSIG-API-KEY` header
  with a **Console API key** (created in Project Settings → Environments
  & Keys; of the three key types — client, server secret, Console — only
  the Console API key can call these endpoints, and personal Console keys
  are scoped to the creator's role)
  (https://docs.statsig.com/console-api/introduction,
  https://docs.statsig.com/access-management/api-keys). The
  `STATSIG-API-VERSION: 20240601` header is currently optional but
  documented as becoming required; it is the only version that exists
  (https://docs.statsig.com/console-api/introduction).
- **`GET /console/v1/gates`** lists gates with query parameters including
  `limit`, `page`, `includeArchived`, `type`, `tags`, `creatorName`, …
  and returns `{message, data: [...], pagination: {itemsPerPage,
  pageNumber, nextPage, previousPage, totalItems}}`; the documented
  examples use `?limit=10&page=1`
  (https://docs.statsig.com/api-reference/gates/list-gates).
- **`GET /console/v1/dynamic_configs`** is the sibling list endpoint with
  the same pagination envelope; its documented query parameters are
  `creatorName`, `creatorID`, `tags`, `limit`, `page` (no
  `includeArchived`)
  (https://docs.statsig.com/api-reference/dynamic-configs/list-dynamic-configs).
- **Timestamps on gate/config objects** use the `*Time` convention:
  `createdTime` (number, epoch ms, required) and `lastModifiedTime`
  (number, epoch ms, **nullable**); dynamic configs follow the identical
  pattern (`DynamicConfigDto`)
  (https://docs.statsig.com/api-reference/gates/read-gate,
  https://docs.statsig.com/api-reference/dynamic-configs/get-dynamic-config,
  community `statsig-console-sdk` `DynamicConfigDto.md`). Gates also carry
  `id`, `name`, `idType`, `description`, `type` (`TEMPORARY`,
  `PERMANENT`, `STALE`, `TEMPLATE`), `tags`, `rules`, `version`,
  `creatorName`/`creatorID`, `lastModifierName`/`lastModifierID`,
  `isEnabled` (https://docs.statsig.com/api-reference/gates/list-gates,
  https://docs.statsig.com/api-reference/gates/create-gate).
- **`GET /console/v1/audit_logs`** takes no request body; query params
  are `startDate`/`endDate` (`YYYY-MM-DD`; when both are omitted the
  endpoint searches the **last 90 days**, with `startDate` defaulting to
  90 days before `endDate`), `startTime`/`endTime` (epoch ms, applied
  within the date range — **when both are provided the range must be
  less than 7 days**), `limit`, `page`, `sortKey` (`id`, `name`,
  `changeLog`, `actionType`, `date`, `time`, `updatedBy`,
  `updatedByUserID`), `sortOrder`, `tags`, `actionType(s)`, `id`,
  `latestID`. Entries carry `id`, `name`, `changeLog`, `actionType`,
  `date` (`YYYY-MM-DD`), `time` (`HH:MM:SS`), `updatedBy`,
  `updatedByUserID`, `modifierEmail`, `changes` (object), `tags`,
  `targetAppIDs`; the envelope carries the same `pagination` object
  (https://docs.statsig.com/api-reference/audit-logs/list-audit-logs).
- **Rate limits**: mutation endpoints share a per-project quota (default
  ~1,800 attempts per 15-minute window across all Console keys), burst
  protection can return `429` even under quota, and rejected attempts
  still count toward the quota
  (https://docs.statsig.com/console-api/introduction).

## Goals / Non-Goals

**Goals:**

- A `StatsigConnector` with `name = "statsig"` exposing the fixed
  `gates`, `configs`, and `audit_logs` streams, behaviorally isomorphic
  to the buildkite/auth0/cursor obligations (same error wording shape,
  same zero-batch drift guarantee, same deterministic batch order).
- Window placement on record-level times (effective change time for
  gates/configs, reconstructed `date`+`time` for audit entries), exact
  half-open client-side filtering, deterministic batch order — reruns
  over an unchanged project are byte-identical.
- Console-API-key authentication through `BALT_STATSIG_API_KEY` with
  constructor-first precedence; stdlib-only HTTP behind an injectable
  transport seam so tests need no network.
- The five mandated test cases plus date-bound construction, effective-
  time windowing, and pagination coverage, all with a mocked transport.

**Non-Goals:**

- No third-party Statsig SDK (server SDKs are for event logging, not
  Console CRUD) and therefore no `balt-etl[statsig]` extra — the house
  rule keeps HTTP standard-library only.
- No write endpoints (gate/config CRUD, audit-log mutation — none
  exist), no experiments/segments/feature-reuse/holdout streams in this
  change, no `x-respect-review-settings` header behavior, no event
  logging (`/v1/track`, `/v1/rgstr`) — this is a read-only source
  connector.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey Decision 7, cursor Non-Goals).
- No in-process rate-limit waiting or retry: 429 is reported, the
  orchestrator owns backoff (gong/auth0/cursor precedent).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/statsig/` folder with `__init__.py`
   re-exporting `StatsigConnector`, plus `connector.py`, `schemas.py`,
   `README.md`, `CHANGELOG.md`; streams declared once as module-level
   frozen `StreamSpec` constants in `schemas.py` (the postgres/buildkite
   pattern named in AGENTS.md). Unlike neo4j/valkey, nothing here is
   caller-declared.
2. **Three streams: `gates`, `configs`, `audit_logs`.** Gates and
   dynamic configs are the two configuration families this change is
   scoped to; audit logs are the change record that makes the windows
   meaningful. Other Console resources (experiments, segments, holdouts,
   metrics) are deferred, not rejected — they can follow the identical
   shape in a later change.
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   paginated GETs behind an injectable `transport=` callable (the
   buildkite/ashby/auth0/cursor seam), so tests swap in canned
   `{"message": …, "data": [...], "pagination": {...}}` payloads.
   `pyproject.toml` gains nothing: core stays `pyarrow` +
   `pydantic-settings`.
4. **Window placement.**
   - `gates` / `configs`: the **effective change time**
     `lastModifiedTime ?? createdTime` (epoch ms). `createdTime` is
     required and immutable; `lastModifiedTime` is nullable, so a never-
     modified object falls back to its creation time — every record thus
     has exactly one window timestamp, and a record created or edited in
     the window qualifies. The list endpoints document no time-range
     parameters (verified above), so the filter is client-side and
     exact. Keying a window on a mutable field under page-number
     pagination is the one place this design departs from auth0
     Decision 4's immutability preference: Statsig documents no sort
     parameter for these list endpoints, so pages are not ordered by the
     mutating field and pages cannot reshuffle under our own sort; the
     residual concurrent-edit race is recorded under Risks.
   - `audit_logs`: the entry timestamp is reconstructed from `date` +
     `time` (parsed as UTC — recorded as an explicit assumption below)
     and checked client-side against `[start, end)`. The request sends
     `startDate` = UTC date of `window.start` and `endDate` = UTC date of
     `window.end` — day-granular server bounds that always contain the
     window. The alternative (`startTime`/`endTime` epoch-ms bounds)
     was rejected because the docs cap a `startTime`+`endTime` range at
     under 7 days, which would force chunking; the date range has no
     documented cap, so one request set covers any window. Bounds are
     always sent — never omitted, which would silently substitute the
     wall-clock-relative "last 90 days" default.
5. **The client-side check is authoritative; server bounds only narrow
   traffic** (auth0 Decision 5 / cursor Decision 5 posture): every
   returned gate, config, and audit entry is re-checked against the exact
   half-open bounds before projection. Since `startDate`/`endDate` are
   inclusive dates, entries on the window's boundary days are fetched
   and the exact check decides membership.
6. **Pagination is page-number driven and terminates on three
   conditions.** `gates` and `configs` send explicit `limit`/`page`
   starting at 1 and stop when `pagination.nextPage` is null/absent or a
   page returns an empty `data` array; `audit_logs` uses the same loop.
   `limit` is set to the documented example value **10** (`_PAGE_LIMIT`)
   because no maximum is documented for these endpoints — a conservative
   value trades requests for immunity from an undocumented cap, and 429
   handling covers the rest. Requests are strictly sequential (no
   parallelism that would multiply bursts), matching cursor Decision 10.
   `includeArchived=true` is sent for `gates` (verified parameter) so
   archived gates keep their change-window rows; it is **not** sent for
   `dynamic_configs`, where the parameter is not documented — that
   endpoint's default applies, and archivals are still visible in
   `audit_logs`. The asymmetry is an API fact, recorded rather than
   papered over.
7. **Determinism and batching mirror cursor.** The whole window is
   fetched before the first batch is yielded (a failed page can never
   emit partial results); rows sort by `id` (gates, configs — ids are
   unique) or `(event_time, id)` (audit entries); JSON-valued columns
   (`tags`, `rules`, `default_value`, `changes`, `target_app_ids`)
   serialize to canonical JSON (`sort_keys=True`, compact separators);
   batches are `pa.RecordBatch.from_pylist(..., schema=spec.schema)`
   slices of `_BATCH_ROWS = 10_000`. `event_date` derives from the
   stream's time field so `overwrite_partition` stays idempotent;
   `primary_key` is the stream's `id`. No wall-clock time enters the
   pipeline: bounds come only from `ExtractWindow`.
8. **Config: `StatsigSettings` (`pydantic-settings`) + constructor
   override.** `api_key` ↔ `BALT_STATSIG_API_KEY`, the field description
   naming the variable; an explicit constructor `api_key` wins; a missing
   value raises naming the variable. The base URL stays a module constant
   (`https://statsigapi.net`) — tests inject the transport rather than
   repointing the URL. Every request carries both `STATSIG-API-KEY` and
   `STATSIG-API-VERSION: 20240601` (sending the version header
   proactively avoids the documented future breakage).
9. **Error translation.** Non-2xx responses raise an error including the
   status and the response `message`; a 401 raises an actionable error
   naming the likely causes (not a Console API key — client/server keys
   cannot call the Console API — or a revoked key); a 403 names the
   personal key's missing role scope; a 429 surfaces the response
   message with **no automatic retry** (the documented burst behavior
   makes in-process retry counterproductive — rejected attempts still
   count). Connection failures raise chained `ConnectionError`
   preserving the original; bodies that are not the documented
   `{message, data, pagination}` envelope (or `{message}` errors) raise
   naming the endpoint before any batch exists.
10. **Schema drift follows the buildkite/auth0/cursor rules exactly.**
    Per fetched page: a declared column absent from *every* record of
    the page raises naming stream and column with zero batches; a
    declared column absent from only some records emits NULL for those
    rows (JSON-absent ≡ SQL NULL, which is why every column is
    nullable); undeclared source fields (`permalink`, `targetApps`,
    `holdoutIDs`, `checksPerHour`) are dropped without being read.
    The window time value must parse (epoch-ms number for
    gates/configs; `date`+`time` strings for audit entries); an
    unparsable or null window time excludes the record (SQL NULL
    semantics, matching buildkite/valkey/cursor). `event_time` for audit
    rows is a derived column: `date` and `time` must both parse or the
    record is excluded.
11. **Assumptions recorded explicitly.**
    - Audit `date` + `time` are UTC. The docs do not state a timezone
      for the `time` string; every other Statsig timestamp is epoch ms
      (UTC), so UTC is the only self-consistent reading. If Statsig
      ever documents a project-local timezone, only the `event_time`
      derivation changes — membership checks and partitions recompute
      from the same column.
    - No maximum span is documented for `startDate`+`endDate` (the
      90-day language describes *defaults*, not caps); windows longer
      than 90 days therefore send their own explicit dates. If the API
      ever rejects a long range, the actionable 400 surfaces and a
      deterministic date-segment split (cursor Decision 6 shape) is the
      recorded follow-up.
    - `limit` has no documented maximum; 10 is used (the documented
      example) rather than guessing a cap.
12. **Tests fake the transport.** `tests/test_statsig_connector.py`
    injects a canned transport covering the five mandated cases plus:
    effective-change-time windowing (never-modified gate falls back to
    `createdTime`; `lastModifiedTime` outside the window excludes the
    row), audit `startDate`/`endDate` construction from window dates and
    exact client-side half-open correction of inclusive date bounds
    (entry at `end` dropped, entry at `start` kept), `nextPage`
    termination and empty-`data` termination, the `STATSIG-API-KEY` and
    `STATSIG-API-VERSION` headers, constructor-over-env precedence,
    missing-config wording, canonical JSON stability, and batch flush at
    `_BATCH_ROWS = 2`. The contract gate registers a
    `_statsig_contract_case` factory that sets `BALT_STATSIG_API_KEY`
    and monkeypatches the transport with populated fakes for all three
    streams.

## Risks / Trade-offs

- **UTC assumption for audit `date`/`time`** (Decision 11): if Statsig
  ever declares another timezone, `event_time` and every `event_date`
  partition shift accordingly. Isolated to one derivation function; the
  recorded assumption makes the correction mechanical.
- **Mutable `lastModifiedTime` under page-number pagination**: a gate or
  config edited while pages are being fetched may appear twice (moved to
  a later page) or be skipped, because pages are numbered snapshots of a
  changing list. Windows are orchestrator-sliced (hours to a day) and
  console edits are rare relative to page counts, so exposure is small;
  the rerun of the same window after the source settles is idempotent.
  This is the same accepted class as qdrant/chromadb's "paging is not a
  snapshot" posture.
- **Audit windows can be page-heavy** (limit 10): a busy day of console
  activity is tens of sequential requests; burst 429s are reported
  actionably without retry, and rejected attempts counting against the
  quota means the orchestrator's backoff — not a tighter client loop —
  is the correct recovery (documented behavior, Decision 9).
- **No verified cap on `startDate`+`endDate` span** (Decision 11): a
  future documented cap fails loudly with an actionable 400 rather than
  silently truncating; the segment-split follow-up is already sketched.
- **Current-state rows in historical windows**: gates/configs rows are
  state-at-extract with window membership by change time — re-extracting
  an old window shows the object's *current* body, same class as the
  LaunchDarkly `flags` stream and any configuration-state stream without
  versioned reads; `audit_logs` is the change record.
- **`includeArchived` asymmetry** (Decision 6): archived dynamic configs
  are subject to the API's default behavior (documented param absent);
  archivals are always visible in `audit_logs`, so nothing is silently
  lost.
- **Full-window materialization** before the first batch is required for
  the zero-batch failure guarantee and the deterministic sort; bounded by
  the orchestrator's window slicing (cursor/valkey/auth0 trade-off).
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): experiments/segments
streams behind the same seam, a deterministic `startDate`/`endDate`
segment split if a range cap is ever documented, and an
`includeArchived` flag for `dynamic_configs` if Statsig documents one.
