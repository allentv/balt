# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `facebook_ads`
exemplar establishes the HTTP SaaS pattern this change follows: fixed
module-level `StreamSpec`s in `schemas.py`, an injectable stdlib-HTTP
transport seam, constructor-over-environment config through a
`pydantic-settings` `BaseSettings` class, exact client-side half-open
filtering, and contract tests via `balt.testing.assert_connector_contract`.
Core dependencies are pyarrow and pydantic-settings, so HTTP comes from the
standard library.

Endpoint facts verified against Webflow's official docs and the official
OpenAPI spec (developers.webflow.com; raw.githubusercontent.com/webflow/
openapi-spec/main/openapi/v2.yml) on 2026-12-26:

- Base URL `https://api.webflow.com`; authentication is
  `Authorization: Bearer <token>` with `Accept: application/json`
  (developers.webflow.com/data/reference/authentication). Site, Workspace,
  and OAuth tokens all work; the reads below need `sites:read` (List Sites)
  and `cms:read` (List Collections, List Items).
- **Versioning:** "API v2 versioning is explicit as part of the API endpoint
  URI" — two namespaces, `/v2/` (production) and `/beta/`
  (developers.webflow.com/data/reference/versioning). The v1 request headers
  `accept-version`/`api_version` were retired: "The Webflow Data API no
  longer requires the inclusion of `accept-version` or `api_version` in every
  API request. If a version isn't provided, the API will use the latest API
  version" (developers.webflow.com/home/changelog/2022/6/21). The current
  v2 OpenAPI spec contains **no** `X-Webflow-Version`-style request header —
  verified by grepping the spec for `x-webflow`/`X-API` (zero matches).
- `GET /v2/sites` → `{sites: [{id, workspaceId, displayName, shortName,
  previewUrl, timeZone, createdOn, lastUpdated, lastPublished, ...}]}`; the
  endpoint lists all sites the token can access and returns no pagination
  object.
- `GET /v2/sites/{site_id}/collections` → `{collections: [{id, displayName,
  singularName, slug, createdOn, lastUpdated, fields: [...]}]}`; no
  pagination object.
- `GET /v2/collections/{collection_id}/items` takes `offset`,
  `limit` ("Maximum number of records to be returned (max limit: 100)"),
  optional `cmsLocaleId`/`name`/`slug`/date filters, and returns
  `{items: [{id, cmsLocaleId, lastPublished, lastUpdated, createdOn,
  isArchived, isDraft, fieldData: {name, slug, ...}}], pagination: {limit,
  offset, total}}` (`items` and `pagination` required). `fieldData` is
  `additionalProperties: true` with `name`/`slug` required — every other
  key is collection-specific. The endpoint documents HTTP 429 rate limiting.

Material assumptions recorded explicitly:

- The item endpoint's standalone `createdOn`/`lastPublished`/`lastUpdated`
  query parameters say only "Filter by the ... date of the item(s)" with no
  documented operator/range format, so the connector does not rely on them;
  window bounds are enforced client-side (Decision 3).
- `lastPublished` can be absent/null for never-published sites and items
  (`isDraft: true`), so it is declared nullable; `createdOn`/`lastUpdated`
  are required fields whose absence from a successful response raises.
- Errors are surfaced with status, endpoint, and body snippet regardless of
  the exact error envelope, so no undocumented error-shape claim is needed.

Alternatives considered: the retired v1 header-style versioning and a
hypothetical `X-Webflow-Version` request header (rejected — neither exists
in the current API; version pinning is the URI namespace); a caller-supplied
`collection_id` per extract (rejected — the `items` stream doubles as one
dataset covering the site's CMS content, and per-run config would make the
dataset shape depend on runtime state); deriving `pa.Schema` from
collection field definitions (rejected — forbidden second schema source per
AGENTS.md, and it would drift against `batch.schema.equals(spec.schema)`);
`requests`/httpx or a Webflow SDK (rejected — core dependency rule).

## Goals / Non-Goals

**Goals:**

- A `WebflowConnector` with `name = "webflow"` and three fixed-schema
  streams (`sites`, `collections`, `items`) with exact half-open window
  semantics on `last_updated`, deterministic order, and zero-batch
  guarantees on every failure path.
- One `items` schema that fits every collection (promoted `name`/`slug` plus
  a compact-JSON `field_data` column).
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Writes of any kind (create/update/publish items, sites, redirects,
  forms/comments), the `/beta/` namespace, and the Designer API.
- Locale selection (`cmsLocaleId`) — the primary/default locale is read;
  secondary-locale fan-out is out of scope.
- Adaptive rate-limit handling (429 surfaces as an error; the orchestrator
  retries).
- A shared base class or shared module with any other connector — the
  protocol is structural.

## Decisions

1. **Package layout and schema style.** `src/balt/connectors/webflow/` with
   import-only `__init__.py` re-exporting `WebflowConnector` and the three
   declared `StreamSpec` constants, `schemas.py` with the fixed
   module-level schemas, `connector.py`, `README.md`, `CHANGELOG.md`. Fixed
   schemas (postgres/facebook camp): sites, collections, and item envelopes
   have stable vendor-documented shapes regardless of the site's content
   model.
2. **Transport: stdlib `urllib.request` + `json` with an injectable
   `transport=` constructor seam** (`Transport = Callable[[str,
   Mapping[str, str]], tuple[int, bytes]]`, the facebook_ads shape). Every
   request carries `Authorization: Bearer` and `Accept: application/json`
   and targets `/v2/` paths only — this is how the connector pins the API
   version (verified facts and URLs in Context); no retired v1 headers and
   no `/beta/` paths are ever sent.
3. **Window mapping.** All three streams window on `last_updated`:
   `extract()` applies the exact half-open `[start, end)` filter client-side
   to the parsed timestamp, deriving no bounds from wall-clock time.
   Server-side: `sites` and `collections` are single responses (no date
   filter exists or is needed beyond the client-side decision); `items` is
   fully paginated and then filtered. There is no documented server-side
   range filter to lean on (assumption recorded in Context), so correctness
   is decided client-side — a deliberate correctness-over-bytes trade-off
   (Risks).
4. **Stream ↔ endpoint binding and multi-collection items.**
   `sites` → `GET /v2/sites`; `collections` →
   `GET /v2/sites/{site_id}/collections` for the configured site; `items` →
   `GET /v2/collections/{collection_id}/items` for every collection returned
   by that collections read, with `collection_id` stamped onto each row
   before projection. Unknown stream names raise listing the declared
   streams. Alternative: enumerate collections per extract from a
   caller-supplied list — rejected (duplicates what the collections endpoint
   already provides; more config surface).
5. **Pagination.** Items page with explicit `offset`/`limit=100`, advancing
   `offset` by the number of records fetched and stopping when
   `offset >= pagination.total` (the response's `limit` echoes the request,
   so page completion is judged from `offset + len(items)` vs `total`, not
   from `limit`). A failure on any later page raises before emission → zero
   batches.
6. **One schema for every collection's items.** Declared columns: `id`,
   `collection_id`, `cms_locale_id` (nullable), `name`, `slug` (promoted
   from `fieldData`, required by Webflow on every item), `created_on`,
   `last_updated` (both mandatory, UTC), `last_published` (nullable),
   `is_draft`, `is_archived` (bool), `field_data` — the complete
   `fieldData` object rendered as a compact JSON string
   (`json.dumps(..., sort_keys=True, separators=(",", ":"))`, so reruns are
   byte-stable). A missing or non-object `fieldData` raises naming the
   stream before any batch. Extra response fields (e.g. `locales`,
   `draft` sub-objects) are dropped, never widening the schema.
7. **Deterministic order and batching.** Sites sorted ascending by `id`,
   collections ascending by `id`, items ascending by (`collection_id`,
   `id`); rows buffer (all pages collected) before emission, flushed in
   10,000-row batches (`_BATCH_ROWS`).
8. **Schema and load shape.** Every stream derives `event_date` (`date32`)
   from its window timestamp, uses `partition_by=("event_date",)`, and the
   default `write_mode="overwrite_partition"`; every timestamp field is
   `timestamp[us, tz="UTC"]`. Sites: `id`, `display_name`, `short_name`,
   `workspace_id`, `time_zone` (nullable), `created_on`, `last_updated`,
   `last_published` (nullable). Collections: `id`, `site_id`,
   `display_name`, `singular_name`, `slug`, `created_on`, `last_updated`,
   `fields` (compact JSON of the collection's field definitions, absent →
   `[]`).
9. **Config resolution.** `WebflowSettings(BaseSettings)` with
   `env_prefix="BALT_WEBFLOW_"` (`access_token`, `site_id`, field
   descriptions naming each variable); constructor arguments override the
   environment; a missing value raises naming the `BALT_...` variable; the
   token is never logged.
10. **Errors preserve context.** HTTP-level failures (including 401/403/429)
    raise with status, endpoint, and body snippet; a body that is not the
    expected JSON structure raises describing the parse failure. No partial
    batch is emitted from a failed page — rows buffer before emission.
11. **Tests fake the transport at one seam.**
    `tests/test_webflow_connector.py` injects a fake transport and covers
    the five mandated cases through `assert_connector_contract`, plus:
    offset/limit pagination advancing to `total`, items tagged with their
    `collection_id` across multiple collections, `field_data` compact-JSON
    projection across two differently-shaped collections, request assertions
    (`/v2/` paths, `Accept: application/json`, no `accept-version`/
    `api_version`/`X-Webflow-Version` header), exact boundary rows kept and
    dropped, config precedence and env-var naming, drift (extra response
    fields leave the stream unchanged; missing `last_updated` raises with
    zero batches), and batching at `_BATCH_ROWS = 2`. The contract gate
    registers a `_webflow_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`.

## Risks / Trade-offs

- **Full item scan per extract** → no documented server-side date range, so
  every extract pages a collection completely before filtering; accepted for
  correctness, bounded by the orchestrator's window slicing; a documented
  `filter[...]`/`sortBy` optimization is a follow-up if the documented
  semantics firm up.
- **Rate limits (429, `X-RateLimit-*` headers)** → surfaced as actionable
  errors; no adaptive backoff in-connector (house pattern: orchestrator
  retries the idempotent window).
- **`last_published` nullability** → declared nullable and absent → NULL;
  `createdOn`/`lastUpdated` absence raises instead of guessing.
- **Rich-text/components markup inside `field_data`** → stored verbatim as
  JSON text; no HTML interpretation happens in the connector.
- **Workspace with many sites while config names one `site_id`** → the
  `sites` stream still lists every site the token can see (its endpoint has
  no site scoping); `collections`/`items` are scoped to the configured site,
  which keeps those datasets bounded and deterministic.
- **No live integration test** → same seam as every other connector: the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
`_webflow_contract_case` factory, and the change archives with no SPEC.md or
pyproject.toml version edit.
