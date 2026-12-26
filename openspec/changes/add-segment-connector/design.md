# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
buildkite/ashby pattern governs fixed-schema SaaS REST sources, and the
slack exemplar (archived) establishes the caller-bound stream variant:
fixed module-level `StreamSpec` schema constants in `schemas.py` with
per-stream bindings passed to the constructor (`channels={...}`). This
connector combines both: one fixed workspace-level stream plus one
binding-declared rules stream per tracking plan, over Segment's Public
API.

## Retrieval model decision (explicit, per change scope)

Segment's **raw event firehose is not publicly pullable**: the public
HTTP API (`api.segmentapis.com`) is an *ingest* surface (server-side
HTTP destinations send events **to** Segment), exported-event access is
destination-side (warehouses/destinations, no public pull endpoint), and
the Event Stream export add-on is not a public HTTP pull API. The
candidate public pull models were evaluated as follows:

- **Tracking Plan model (chosen)**: the Public API exposes
  `GET /tracking-plans` and `GET /tracking-plans/{id}/rules` as plain
  authenticated GETs, with `createdAt`/`updatedAt` timestamps on both
  plans and rules — fully windowable, no special onboarding beyond a
  Public API token, and it is the data Segment documents for Protocols
  customers doing programmatic access
  (https://www.twilio.com/docs/segment/api/public-api,
  https://www.twilio.com/docs/segment/protocols/apis-and-extensions).
- **Config API (`platform.segmentapis.com/v1beta`, rejected)**: same
  resources but the legacy surface — Segment states all future API
  updates go to the Public API, and new Config API tokens can no longer
  be created in the app (since February 1, 2024)
  (https://www.twilio.com/docs/segment/api/config-api).
- **Profiles API (rejected)**: pull is per-identifier (`userIdId`-keyed
  profile lookup), not a window-bounded stream, and requires special
  access.
- **Exported-data access (rejected)**: event-level exports land in
  destinations (warehouses, object stores) under the customer's own
  infrastructure; there is no public pull endpoint balt could call as a
  source connector.

The connector therefore ships the **Tracking Plan model**: tracking-plan
inventory plus the validation rules of caller-bound plans. If Segment
later exposes a public windowable event-read API, an event stream can be
added as a separate change.

Driver facts verified against official sources:

- **Auth and base URL**: `GET https://api.segmentapis.com/...` with
  `Authorization: Bearer <PUBLIC_API_TOKEN>` and
  `Accept: application/json`; tokens are created by Workspace Owners
  under Settings → Access Management → Tokens, with read scopes such as
  *Tracking Plan Read-only*; the workspace must have **Protocols
  enabled** (https://www.twilio.com/docs/segment/api/public-api,
  https://www.twilio.com/docs/segment/protocols/apis-and-extensions).
- **`GET /tracking-plans`** requires `pagination.count` (integer
  **1–1000**) on *every* request including the first; optional
  `pagination.cursor` (opaque) and `type` (`ENGAGE`, `LIVE`,
  `PROPERTY_LIBRARY`, `RULE_LIBRARY`, `TEMPLATE`). The response is
  `{data: {trackingPlans: [...], pagination: {current, next, previous,
  totalEntries?}}, errors?}`; each plan carries `id` (`tp_…`), `name`,
  `slug`, `description`, `type`, `updatedAt`, `createdAt` (ISO-8601
  strings, e.g. `2024-06-14T16:22:31.000Z`); `pagination.next` is
  omitted on the last page; cursors must be treated as opaque; query
  params go in the URL query string, never the body
  (https://www.twilio.com/docs/segment/api/public-api and the
  endpoint's published schema, mirrored by
  https://apis.io/apis/segment/segment-tracking-plans-api/).
- **`GET /tracking-plans/{trackingPlanId}/rules`** likewise takes
  required `pagination.count` (1–1000) and opaque `pagination.cursor`;
  each rule carries `type` (`COMMON`, `GROUP`, `IDENTIFY`, `PAGE`,
  `SCREEN`, `TRACK`), `key` (free-form event/audience key),
  `jsonSchema`, `version`, `createdAt`, `updatedAt`, `deprecatedAt`
  (nullable) — same `data`/`pagination` envelope. The endpoint is
  documented with a **200 requests/minute** rate limit (lower than the
  Segment default because of access-pattern restrictions; exceeding it
  returns 429 with rate-limit headers) and requires the read scopes
  (https://www.twilio.com/docs/segment/api/public-api; endpoint
  details mirrored at https://docs.type.com/integrations/segment/).
- **Errors**: non-success responses carry `errors: [{status, message,
  data}]`; HTTP 401 is the unauthenticated response
  (https://www.twilio.com/docs/segment/api/public-api).

## Goals / Non-Goals

**Goals:**

- A `SegmentConnector` with `name = "segment"` exposing the fixed
  `tracking_plans` stream plus caller-bound rules streams
  (`plans={"<stream>": "<plan id>"}`, the slack `channels={...}`
  shape), behaviorally isomorphic to the buildkite/slack obligations
  (same error wording shape, same zero-batch drift guarantee, same
  deterministic batch order).
- Window placement on `updatedAt` for both plans and rules, exact
  half-open client-side filtering, deterministic batch order — reruns
  over an unchanged workspace are byte-identical.
- Token authentication through `BALT_SEGMENT_ACCESS_TOKEN` with
  constructor-first precedence; stdlib-only HTTP behind an injectable
  transport seam so tests need no network.
- The five mandated test cases plus cursor-pagination, binding, and
  request-construction coverage, all with a mocked transport.

**Non-Goals:**

- No third-party Segment SDK and therefore no `balt-etl[segment]` extra —
  the house rule keeps HTTP standard-library only.
- No event ingestion (HTTP API send endpoints), no Profiles/Config API,
  no `/tracking-plans/{id}/sources` join, no writes of any kind, no
  plan or rule introspection beyond the two documented list endpoints.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey Decision 7).
- No in-process rate-limit waiting or retry: 429 is reported, the
  orchestrator owns backoff (gong/auth0/cursor precedent) — especially
  important here because Segment documents that rejected attempts count
  against the per-minute budget.

## Decisions

1. **Package layout: fixed schemas, hybrid stream declaration.** New
   `src/balt/connectors/segment/` folder with `__init__.py`
   re-exporting `SegmentConnector`, plus `connector.py`, `schemas.py`,
   `README.md`, `CHANGELOG.md`. `schemas.py` holds two module-level
   frozen `StreamSpec` constants — `TRACKING_PLANS_SPEC` (fixed name)
   and `TRACKING_PLAN_RULES_SPEC` (shared by every bound rules stream) —
   the postgres/buildkite pattern. The *binding* of stream name → plan
   id follows the slack archived exemplar: the constructor takes
   `plans: dict[str, str]`, `streams()` returns `tracking_plans` plus
   one rules spec per binding (declared with the bound name), and an
   unknown extract stream raises listing the declared names. This is
   neither the pure fixed-three-stream shape (Statsig) nor the pure
   caller-declared shape (kafka/neo4j): the schema is house-fixed, the
   stream set is caller-scoped because a workspace's plan ids cannot be
   known statically.
2. **Retrieval model is the Tracking Plan pull** — see the explicit
   section above; no other model is contacted by this connector.
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   paginated GETs behind an injectable `transport=` callable (the
   buildkite/ashby/slack seam), so tests swap in canned
   `{data: {...}, pagination: {...}}` payloads. `pyproject.toml` gains
   nothing: core stays `pyarrow` + `pydantic-settings`.
4. **Window placement: `updatedAt` for both streams.** Plans and rules
   are mutable configuration; `updatedAt` (ISO-8601, on both resources,
   verified) gives every record exactly one window timestamp that covers
   creation (created == updated at birth) and every later edit —
   change-capture semantics, the same choice as the LaunchDarkly
   `environments` join window. Neither list endpoint offers server-side
   time filters (verified parameter lists), so the half-open check is
   client-side after paging. An unparsable or null `updatedAt` excludes
   the record (SQL NULL semantics); `createdAt` is emitted but is not
   the window field.
5. **Pagination: required count, opaque cursor, three-stop loop.**
   Every request sends `pagination.count = _PAGE_COUNT = 1000` (the
   documented maximum — fewest requests under the 200/min rules
   budget) and, after the first page, `pagination.cursor =
   data.pagination.next` verbatim; cursors are never parsed or
   constructed. Paging stops when `next` is absent/empty or a page
   returns an empty array. Requests are strictly sequential; the rules
   stream's documented 200 req/min limit is respected by page size, not
   by sleeping — 429 raises actionably with no in-process retry.
6. **The rules stream binds to plans the caller names.**
   `SegmentConnector( plans={"feedback_rules": "tp_2f0e5370-…"} )`
   declares `feedback_rules` with the shared rules schema; extracting it
   calls `/tracking-plans/tp_2f0e5370-…/rules`. With no bindings,
   `streams()` returns only `tracking_plans`. Rationale: rules are
   nested under a plan id that is workspace-specific and unknowable
   statically — mirroring slack's `channels={"general": "C0..."}` exactly
   (stream names double as dataset names, so caller-readable names
   matter). Each rules row carries its `plan_id` column so unioned
   loads keep provenance.
7. **Determinism and batching mirror buildkite/slack.** The whole window
   is fetched before the first batch is yielded (a failed page can never
   emit partial results); rows sort by `id` (`tracking_plans`, unique
   `tp_…` ids) or `(type, key, created_at)` (rules within one plan —
   deterministic under a stable sort given the API's fixed page order,
   and reruns of an unchanged source page identically); `jsonSchema`
   serializes to canonical JSON (`sort_keys=True`, compact
   separators); batches are `pa.RecordBatch.from_pylist(...,
   schema=spec.schema)` slices of `_BATCH_ROWS = 10_000`.
   `event_date` derives from the stream's time field so
   `overwrite_partition` stays idempotent; `primary_key` is `id` for
   plans; the rules stream sets no `primary_key` (a rule has no stable
   id in the response — `version` mutates — and `write_mode` is
   `overwrite_partition`, which does not require one). No wall-clock
   time enters the pipeline.
8. **Config: `SegmentSettings` (`pydantic-settings`) + constructor
   override.** `access_token` ↔ `BALT_SEGMENT_ACCESS_TOKEN`, the field
   description naming the variable; an explicit constructor
   `access_token` wins; a missing value raises naming the variable. The
   base URL stays a module constant (`https://api.segmentapis.com`) —
   tests inject the transport rather than repointing the URL. Every
   request sends `Authorization: Bearer <token>` and
   `Accept: application/json`.
9. **Error translation.** Non-success responses raise an error that
   includes the HTTP status and the `errors[].message` text Segment
   returned; 401/403 raise an actionable error naming the likely causes
   (missing/revoked token, token lacking *Tracking Plan Read-only*
   scope, workspace without **Protocols** enabled — the documented
   prerequisite); 429 surfaces the message with **no in-process
   retry**; connection failures raise chained `ConnectionError`
   preserving the original; bodies that are not the documented
   `{data: {...}, pagination}` envelope raise naming the endpoint
   before any batch exists. A failure on any page of any stream happens
   before the first batch → zero batches.
10. **Schema drift follows the buildkite/auth0/cursor rules exactly.**
    Per fetched page: a declared column absent from *every* record of
    the page raises naming stream and column with zero batches; a
    declared column absent from only some records emits NULL for those
    rows (JSON-absent ≡ SQL NULL, all columns nullable — including
    `description`, `deprecated_at`, `json_schema`); undeclared source
    fields (response `pagination` metadata, `totalEntries`, and any
    other field outside the declared schema) are dropped without being
    read. `jsonSchema` is declared as a string so a rule's nested
    schema shape changing is data, not drift.
11. **Tests fake the transport.** `tests/test_segment_connector.py`
    injects a canned transport covering the five mandated cases plus:
    `pagination.count` present on first and subsequent requests, cursor
    propagation of `data.pagination.next` and stop-when-absent, bound
    rules URL construction (`/tracking-plans/<id>/rules`), unknown
    stream listing declared names, boundary records at both window
    edges on `updatedAt`, constructor-over-env precedence,
    missing-config wording, `errors[]` message surfacing, canonical
    `json_schema` stability, and batch flush at `_BATCH_ROWS = 2`. The
    contract gate registers a `_segment_contract_case` factory that sets
    `BALT_SEGMENT_ACCESS_TOKEN`, binds a fake plan id, and
    monkeypatches the transport with populated fakes for both streams.

## Risks / Trade-offs

- **`updatedAt`-windowed cursor pagination is not a snapshot**: a plan
  or rule edited while pages are being followed may shift page contents
  (opaque cursors give no stable-order guarantee), producing a duplicate
  or missed row in that one extraction. Plans and rules change rarely
  relative to two-page-sized workspaces; the same window re-run after
  the source settles is idempotent — the accepted "pagination is not a
  snapshot" posture (qdrant/chromadb/redis/algolia).
- **Rules endpoint rate limit is 200 requests/minute** and rejected
  attempts count against Segment's budget: large plans at
  `count=1000` are single-digit requests, but a workspace with hundreds
  of bound plans extracted in sequence can approach the limit; 429 is
  reported actionably and the orchestrator's backoff owns recovery (no
  in-process sleeping, which would fight the orchestrator's policy).
- **Protocols prerequisite and read scopes are invisible until a 401/403**
  — the README states both up front so an inert connector is a
  configuration choice, not a runtime mystery (same class as cursor's
  Enterprise-plan note).
- **Historical windows carry current configuration**: plan/rule rows are
  state-at-extract with window membership by `updatedAt`; re-extracting
  an old window shows the current body of a rule that changed since.
  There is no versioned read in the API; `version` is emitted so
  consumers can at least detect drift. (Configuration-state semantics,
  same class as LaunchDarkly `flags`.)
- **`tracking_plans` is workspace-wide while rules are caller-scoped**:
  a consumer wanting rules for every plan must bind them all. Rejected
  alternative — implicit discovery of all plans inside the rules stream —
  because a fixed stream set must not vary with workspace state, and
  N+1 unbounded fan-out under a 200/min budget is an orchestrator
  decision, not a connector default.
- **Full-window materialization** before the first batch is required for
  the zero-batch failure guarantee and the deterministic sort; bounded by
  the orchestrator's window slicing (buildkite/slack trade-off).
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): an event-level stream if
Segment publishes a windowable event-read API, the
`/tracking-plans/{id}/sources` join stream (needs two extra scopes), and
the Config API surface only if Segment revives token self-service.
