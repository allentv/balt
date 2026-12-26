# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The buildkite
exemplar establishes the house pattern for fixed-schema SaaS REST sources:
module-level frozen `StreamSpec` constants in `schemas.py`, a
pydantic-settings `BaseSettings` class per `BALT_<NAME>_*` prefix,
stdlib-only HTTP behind an injectable transport seam, server-side time
bounds where the API offers them plus an exact client-side half-open
re-check, and deterministic `(time, id)` batch order. This connector
follows that pattern for the Productboard REST API v2.

Driver facts verified against official sources (the v2 reference embeds
its full OpenAPI document per endpoint):

- **Base URL and auth**: all v2 requests go to
  `https://api.productboard.com/v2` ("versioning is included in the URL" —
  no `X-Version` header on v2) and authenticate with
  `Authorization: Bearer <token>` where the token is a personal access
  token (BearerAuth security scheme: "Use your API token as the value of
  the Authorization header"); OAuth2 with `entities:read`/`notes:read`
  scopes is the alternative flow
  (https://developer.productboard.com/reference/getting-started,
  https://developer.productboard.com/reference/api-token,
  https://developer.productboard.com/reference/listentities).
- **`GET /v2/entities`** ("List entities") documents exactly these query
  parameters: `pageCursor`, `type[]`, `fields`, `PbBeta`, `name`,
  `owner[id]`, `owner[email]`, `status[id]`, `status[name]`, `teams[id]`,
  `teams[name]`, `archived`, `parent[id]`,
  `metadata[source][system]`, `metadata[source][recordId]` — **no
  `limit` parameter exists in the OpenAPI** (the public "Features
  export" recipe sends `limit=100`, but the reference defines none, so
  this connector sends only documented parameters). The response is
  `{data: [...], links: {next: "<url with pageCursor>"}}`;
  pagination is cursor-based: follow `links.next` until it is absent
  (https://developer.productboard.com/reference/listentities,
  https://developer.productboard.com/reference/pagination,
  https://developer.productboard.com/recipes/features-export).
- **Entity shape**: `Entity` = required `id` (UUID) + `type`, plus
  `fields` (an open, workspace-configured object — custom fields are
  UUID-keyed and typed by workspace configuration), `relationships`,
  `metadata`, and top-level `createdAt`/`updatedAt` (ISO-8601
  date-time, e.g. `2024-10-01T08:30:57.059002Z`); the official export
  recipe confirms `ID`, `Entity Type`, `Created At`, `Updated At` are
  system fields "always present regardless of configuration". Entity
  type values include `product`, `component`, `feature`, `subfeature`
  (https://developer.productboard.com/reference/listentities,
  https://developer.productboard.com/recipes/features-export).
  Because the workspace decides which configured fields exist, a fixed
  schema can only pin the system columns and carry the rest as JSON —
  there is no fixed per-field response shape to declare.
- **`GET /v2/notes`** documents `pageCursor`, `archived`, `processed`,
  `type[]` (`textNote`, `conversationNote`, `opportunityNote`),
  `owner[id]`/`owner[email]`, `creator[id]`/`creator[email]`,
  `metadata[source]…`, **`createdFrom`/`createdTo` and
  `updatedFrom`/`updatedTo` (ISO-8601, explicitly "inclusive" bounds)**,
  `fields`. Notes are "sorted by creation date, newest first". `Note`
  requires top-level `fields`, `relationships`, `createdAt`,
  `updatedAt` (ISO-8601); the response is `{data: [...], links:
  {next}}`. Without the `members:pii:read` scope, owner/creator emails
  come back as the literal string `[redacted]`
  (https://developer.productboard.com/reference/listnotes).
- **Errors**: 400 (`request.invalid`, e.g. date range `From > To`), 401,
  403, 404, 429, 500 are documented response codes on both endpoints
  (https://developer.productboard.com/reference/listentities).

## Goals / Non-Goals

**Goals:**

- A `ProductboardConnector` with `name = "productboard"` exposing the
  fixed `features`, `items`, and `notes` streams, behaviorally
  isomorphic to the buildkite/auth0/cursor obligations (same error
  wording shape, same zero-batch drift guarantee, same deterministic
  batch order).
- Window placement on immutable-ish record times (entity `updatedAt`,
  note `createdAt`), exact half-open client-side filtering, deterministic
  batch order — reruns over an unchanged workspace are byte-identical.
- Token authentication through `BALT_PRODUCTBOARD_API_TOKEN` with
  constructor-first precedence; stdlib-only HTTP behind an injectable
  transport seam so tests need no network.
- The five mandated test cases plus inclusive-bound correction, cursor
  pagination, and type-scoped request coverage, all with a mocked
  transport.

**Non-Goals:**

- No third-party Productboard SDK and therefore no
  `balt-etl[productboard]` extra — the house rule keeps HTTP
  standard-library only.
- No write endpoints (entity/note creation or update), no
  `/entities/configurations` introspection (the configuration endpoint
  exists to *adapt* schemas dynamically; this repo declares schemas as
  code — the JSON `fields` column absorbs workspace configuration
  differences without introspection), no relationship sub-pagination
  (`relationships.links.next`), no `PbBeta` headers, no v1 API
  (`X-Version`) surfaces.
- No shared base class or shared module with any other connector — the
  protocol is structural; duplication over coupling is the house
  precedent (postgres/redshift, valkey Decision 7, cursor Non-Goals).
- No in-process rate-limit waiting or retry: HTTP 429 is reported, the
  orchestrator owns backoff (gong/auth0/cursor precedent).

## Decisions

1. **Package layout follows the fixed-schema SaaS API pattern.** New
   `src/balt/connectors/productboard/` folder with `__init__.py`
   re-exporting `ProductboardConnector`, plus `connector.py`,
   `schemas.py`, `README.md`, `CHANGELOG.md`; streams declared once as
   module-level frozen `StreamSpec` constants in `schemas.py` — the
   postgres/buildkite pattern named in AGENTS.md. Unlike neo4j/valkey,
   nothing here is caller-declared.
2. **Three streams, and what "items" means.** The v2 API has **no
   `/items` resource** (verified: the reference's list-rows endpoint is
   `GET /v2/entities`). The assignment's *features/items* maps onto the
   entity-type system: `features` requests
   `type[]=feature&type[]=subfeature` (the flag hierarchy), `items`
   requests `type[]=product&type[]=component` (the structural container
   items of a workspace). The two requests partition the PM item
   hierarchy with no overlap, and both share one row schema; `notes` is
   the feedback stream. This type mapping is recorded here as the
   material naming assumption. A type value a workspace does not have is
   rejected by the API with a `request.invalid` error naming the valid
   types — surfaced actionably, never swallowed.
3. **Stdlib transport, no SDK, no extra.** `urllib.request` performs the
   paginated GETs behind an injectable `transport=` callable (the
   buildkite/ashby/auth0/cursor seam), so tests swap in canned
   `{data, links}` payloads. `pyproject.toml` gains nothing: core stays
   `pyarrow` + `pydantic-settings`.
4. **Window placement.**
   - `features` / `items`: the entity's `updatedAt`. The entities
     endpoint documents no time-range filter (verified parameter list),
     so the request pages through `links.next` with the type filter and
     the client applies the exact half-open check on `updatedAt`.
     `updatedAt` mutates and `pageCursor` is opaque — a workspace edited
     *during* extraction can shift cursor contents; this is the
     documented "pagination is not a snapshot" class (qdrant/chromadb
     posture), recorded under Risks. Reruns after the source settles are
     idempotent.
   - `notes`: server-side `createdFrom = window.start` and
     `createdTo = window.end` (both documented inclusive, ISO-8601,
     derived only from `ExtractWindow`) narrow the traffic — inclusive
     `createdFrom` already matches the half-open start exactly, and an
     inclusive `createdTo` may return a note stamped exactly at
     `window.end`, which the authoritative client-side check
     `start <= createdAt < end` drops. Notes are returned newest-first,
     so the window is buffered and re-sorted ascending.
5. **Configured fields travel as one canonical-JSON column.** Entity and
   note payloads put every workspace-defined value under an open `fields`
   object (verified schemas). Declaring those as Arrow columns would
   require per-workspace schema introspection — the second schema source
   AGENTS.md forbids. Instead each stream declares system columns
   (`id`, `type`, `created_at`, `updated_at`) plus a `fields` string
   column carrying the object as canonical JSON (`sort_keys=True`,
   compact separators): byte-identical reruns hold, and any workspace
   field change is data, not schema drift. `fields` absent or null emits
   NULL (JSON-absent ≡ SQL NULL).
6. **Determinism and batching mirror cursor.** The whole window is
   fetched before the first batch is yielded (a failed page can never
   emit partial results); rows sort by `(created_at, id)` for notes
   (stable under newest-first paging because the final sort is total —
   `id` is a UUID) and by `id` for `features`/`items` (UUIDs, unique);
   batches are `pa.RecordBatch.from_pylist(..., schema=spec.schema)`
   slices of `_BATCH_ROWS = 10_000`. `event_date` derives from the
   stream's time field so `overwrite_partition` stays idempotent;
   `primary_key` is `id`. No wall-clock time enters the pipeline.
7. **Config: `ProductboardSettings` (`pydantic-settings`) + constructor
   override.** `api_token` ↔ `BALT_PRODUCTBOARD_API_TOKEN`, the field
   description naming the variable; an explicit constructor `api_token`
   wins; a missing value raises naming the variable. The base URL stays
   a module constant (`https://api.productboard.com/v2`) — tests inject
   the transport rather than repointing the URL. Every request sends
   `Authorization: Bearer <token>` and `Accept: application/json`.
8. **PII redaction passes through, never errors.** Without the
   `members:pii:read` scope the API returns the literal `[redacted]` in
   email fields (verified). Those strings are ordinary values inside the
   `fields` JSON column — the connector neither parses nor validates
   them; the README documents the scope requirement for teams that need
   real emails. Redaction is a data-completeness note, not a failure.
9. **Error translation.** Non-2xx responses raise an error including the
   status and the API's error body context; 401/403 raise an actionable
   error naming the likely causes (missing/expired token, token lacking
   `entities:read`/`notes:read` scope); a 400 from an API-invalid request
   (e.g. `createdFrom > createdTo`, unknown type) surfaces the API
   message; 429 raises with **no in-process retry** (house posture);
   connection failures raise chained `ConnectionError` preserving the
   original; bodies that are not the documented `{data, links}` envelope
   raise naming the endpoint before any batch exists.
10. **Schema drift follows the buildkite/auth0/cursor rules exactly.**
    Per fetched page: a declared column absent from *every* record of
    the page raises naming stream and column with zero batches (the
    system columns are documented as always present, so this fires only
    on real contract drift); a declared column absent from only some
    records emits NULL for those rows; undeclared source fields —
    including everything inside `fields` — are never read as columns.
    The window time value must parse as an ISO-8601 instant; an
    unparsable or null window time excludes the record (SQL NULL
    semantics).
11. **Tests fake the transport.** `tests/test_productboard_connector.py`
    injects a canned transport covering the five mandated cases plus:
    `type[]`-scoped request construction for `features` and `items`,
    note `createdFrom`/`createdTo` construction with the inclusive-end
    boundary note dropped client-side and the inclusive-start note kept,
    `links.next` cursor termination (including a `next` URL that carries
    the cursor query, reused verbatim) and absent-`next` termination,
    newest-first pages re-sorted ascending, canonical `fields`
    serialization, constructor-over-env precedence, missing-config
    wording, and batch flush at `_BATCH_ROWS = 2`. The contract gate
    registers a `_productboard_contract_case` factory that sets
    `BALT_PRODUCTBOARD_API_TOKEN` and monkeypatches the transport with
    populated fakes for all three streams.

## Risks / Trade-offs

- **Cursor pagination over mutating `updatedAt`**: a workspace edited
  while `features`/`items` pages are being followed may duplicate or
  drop a row in that one extraction (opaque cursors give no stable
  ordering guarantee). Windows are orchestrator-sliced and PM-entity
  edits are rare relative to page counts; the same window re-run after
  the source settles is idempotent — the accepted "pagination is not a
  snapshot" posture (qdrant/chromadb/redis).
- **`fields` as JSON is opaque to the warehouse consumer**: querying a
  nested custom field means JSON functions rather than a typed column.
  The alternative (per-workspace typed columns) would require the schema
  introspection AGENTS.md forbids as a second schema source; typed
  promotion of specific fields can be a later change with a schema
  update, not hidden inference.
- **Server bounds are inclusive on both ends for notes** — already
  neutralized by the authoritative client-side half-open check, so
  membership never depends on Productboard's bound semantics (the same
  trade slack made with `inclusive=true`).
- **PII scope affects values, not shape** (Decision 8): pipelines
  depending on real emails must grant `members:pii:read`; otherwise rows
  carry `[redacted]` silently. Documented in the README so it is a
  configuration choice, not a surprise.
- **`updatedAt`-windowed entities are state-at-extract**: re-extracting
  an old window shows the entity's current body (configuration-state
  semantics, same class as LaunchDarkly `flags`); `notes` are
  append-windowed on immutable `createdAt` and do not have this
  property.
- **Full-window materialization** before the first batch is required for
  the zero-batch failure guarantee and the deterministic sort; bounded by
  the orchestrator's window slicing (cursor/valkey/auth0 trade-off).
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds no dependencies, and archives the change.
Possible later follow-ups (separate changes): additional entity-type
streams (initiatives, objectives, releases) behind the same seam, typed
promotion of specific `fields` entries, and relationship
sub-pagination if consumers need linked-object rows.
