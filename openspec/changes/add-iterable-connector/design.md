# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
`postgres`/`buildkite`/`slack` exemplars establish the house pattern for
fixed-schema HTTP SaaS sources: module-level `StreamSpec` constants in
`schemas.py`, spec-driven projection, constructor-over-environment config
through a pydantic-settings `BaseSettings` class, stdlib `urllib` behind an
injectable `transport=` seam, deterministic ordering, and contract tests
via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings only; no HTTP library and no vendor SDK may
enter the core.

Iterable API facts verified against official sources:

- **Authentication**: "Include the key in an `Api-Key` or `Api_Key`
  header on every request"; JWT-enabled keys additionally need a signed
  JWT (not needed here); keys are scoped to one project + data center
  (https://support.iterable.com/hc/en-us/articles/41044692130196-Getting-Started-with-Iterable-s-API).
- **Base URLs by data center**: USDC `https://api.iterable.com`, EDC (EU)
  `https://api.eu.iterable.com`; interactive schema/rate-limit docs at
  `https://api.iterable.com/api/docs` — same article.
- **List campaigns**: `GET /api/campaigns` with `page` (starts at 1),
  `pageSize` (default 20, max 1000), `sort` as a direction-prefixed field
  (`-` descending, `+`/none ascending; sortable: `id`, `name`, `createdAt`,
  `updatedAt`, `startAt`), repeatable `campaignState` filters; response is
  `campaigns[]` plus `nextPageUrl`/`previousPageUrl`/
  `totalCampaignsCount`; fields include `id`, `name`, `type`
  (`Blast`|`Triggered`), `campaignState`, `messageMedium`, `templateId`,
  `createdAt`/`updatedAt`/`startAt`/`endedAt` as **epoch milliseconds**,
  `sendSize`, `listIds`, `labels`
  (https://support.iterable.com/hc/en-us/articles/204780579-Iterable-API-Endpoints-and-Sample-Payloads).
- **Catalogs**: `GET /api/catalogs` lists catalog names;
  `GET /api/catalogs/{catalogName}/items` with `page` (starts at 1) and
  `pageSize` returns `catalogItemsWithProperties[]` where each item is
  `{catalogName, itemId, lastModified: <epoch ms>, value: {...}}` plus
  `totalItemsCount` — same article.
- Pagination: responses may carry `previousPageUrl`/`nextPageUrl` to
  follow; a `page`/`pageSize` combination outside the available range
  returns an empty list rather than an error — same article.

Alternatives considered: **Iterable's `/api/events/byUserId/{userId}` (v2)
event reads** — rejected as a stream basis: events are readable only per
user id, so no request can express a project-wide time window (a
caller-supplied user-id fan-out would be a different, awkward capability);
**user profile streams** — Iterable exposes per-user lookup
(`/api/v2/users/byUserId`) but no user listing endpoint, same objection;
**an official SDK** (assumption A4: no official Python client is required
for these three GETs — per ADR 0003 an extra exists only when an SDK is
genuinely required, so stdlib HTTP stands).

## Goals / Non-Goals

**Goals:**

- An `IterableConnector` with `name = "iterable"` exposing a fixed
  `campaigns` stream plus caller-bound `catalog_items` streams with exact
  half-open `[start, end)` selection, deterministic ascending order, and
  zero-batch schema-drift guarantees.
- Tests green with HTTP entirely faked at one transport seam.

**Non-Goals:**

- No writes (no `/api/events/track`, no user or catalog mutations).
- No per-user event or user-profile streams (see Alternatives above), no
  channel/webhook metadata, no `GET /api/lists` (its records carry no
  window column).
- No catalog discovery — the caller binds stream names to catalog names.
- No shared base class or helpers with any other connector — the protocol
  is structural (postgres/redshift precedent).

## Decisions

1. **Package layout follows the postgres house pattern**: new
   `src/balt/connectors/iterable/` with `__init__.py` (connector +
   `StreamSpec` re-exports), `schemas.py` (fixed module-level schemas),
   `connector.py` (settings, transport, pagination, projection, ordering,
   errors), `README.md`, `CHANGELOG.md`. The fixed-schema camp is chosen
   because both streams have stable, platform-defined record shapes; the
   catalog item's free-form `value` object is carried as one declared
   string column (compact JSON) rather than driving the schema.
2. **Endpoint set.** Base `BALT_ITERABLE_BASE_URL` (default
   `https://api.iterable.com`); streams map to `GET /api/campaigns` and
   `GET /api/catalogs/{catalogName}/items`. Auth is the `Api-Key` header
   on every request.
3. **Stream ↔ catalog binding.** Constructor takes
   `catalogs={"<stream-name>": "<catalog-name>"}` (the slack
   `channels=` binding shape); `streams()` returns the fixed `campaigns`
   spec plus one `catalog_items` spec per entry, and `extract()` resolves
   unknown stream names to an error listing the declared names. The
   catalog name is path-quoted into the items URL.
4. **Window mapping — campaigns.** Request carries
   `page`/`pageSize=1000`/`sort=+createdAt`; pages follow `nextPageUrl`
   **verbatim** (it is a fully-formed URL, so the connector re-encodes
   nothing), and each record's `createdAt` (epoch ms) is re-checked
   client-side against `[start, end)`. Because the documented ascending
   sort orders the whole result set, extraction **stops paging** at the
   first page whose earliest record is at or after `window.end`
   (assumption A1: the server honors `sort=+createdAt` globally). Without
   the sort an early stop would be unsound, so `sort` is part of the
   request contract, not an optimization.
5. **Window mapping — catalog items.** The items endpoint exposes no time
   filter and no sort (assumption A2), so extraction pages through the
   bound catalog with `page`/`pageSize=1000` and filters client-side on
   `lastModified` (epoch ms). Full-scan cost is accepted (Risks).
6. **Two-phase extract: fetch, validate, then emit.** Phase 1 resolves
   settings, follows pagination, decodes pages, and keeps only in-window
   rows; phase 2 validates that every declared column is present across
   the window's rows (absent → `ValueError` naming stream and column with
   **zero batches**; a present-but-`null` value emits NULL); phase 3 sorts
   — `campaigns` by `(createdAt, id)`, `catalog_items` by `item_id` — and
   slices `pa.RecordBatch.from_pylist` at `_BATCH_ROWS = 10_000`. Nothing
   is emitted before validation.
7. **Projection and types.** Columns are declared snake_case with the
   Iterable source path mapped explicitly (buildkite `_SOURCE_PATHS`
   precedent): campaigns → `id`, `name`, `type`, `campaign_state`,
   `message_medium`, `template_id`, `created_at`, `updated_at`,
   `start_at`, `ended_at`, `send_size`, `labels` (compact JSON array of
   names), derived `event_date`; catalog items → `catalog_name`,
   `item_id`, `last_modified`, `value` (compact JSON of the item's
   `value` object, `null` when the API returns none), derived
   `event_date`. Epoch-millisecond integers parse to tz-aware UTC
   (`timestamp` fields are `tz="UTC"`); `event_date` is the UTC date of
   the window timestamp, the `partition_by` column for
   `overwrite_partition`.
8. **Config and errors.** `IterableSettings(BaseSettings)` exposes
   `api_key` ↔ `BALT_ITERABLE_API_KEY` and `base_url` ↔
   `BALT_ITERABLE_BASE_URL`; constructor arguments override the
   environment; a missing key raises naming the variable. Non-2xx
   responses (Iterable returns `{"code": "...", "msg": "..."}` with a
   status) raise `IterableAPIError` carrying status, endpoint, and body
   snippet — `403` for bad/under-scoped keys and `404` for missing catalogs
   therefore surface with Iterable's own message;
   `urllib.error.URLError` becomes a chained
   `ConnectionError("iterable connection failed: …")` preserving the
   original. `pyproject.toml` is untouched: no extra, no new dependency.
9. **Ordering is a total order from the source**: `(created_at, id)` for
   campaigns, `item_id` for catalog items — page arrival order never
   leaks, and an unchanged project yields byte-identical batches on rerun.
10. **Tests fake the transport at one seam.** `transport=` receives
    `(url, headers)` and returns the raw body; the fake records URLs and
    headers (asserting `Api-Key` present, key absent from URLs). The five
    mandated cases run through `assert_connector_contract`; extras cover
    `nextPageUrl` traversal, early stop at window end, catalog binding and
    URL quoting, boundary keep/drop, deterministic ordering under shuffled
    pages, declared-missing-field zero-batch drift, extra-field drop,
    config precedence and variable naming, and batching at
    `_BATCH_ROWS = 2`. An contract-case module joins
    `tests/contract_cases/iterable.py` in `tests/test_connector_contract_gate.py`.

## Assumptions

- **A1**: `sort=+createdAt` is applied server-side across the whole
  result set, so "first page entirely at/after `window.end`" implies no
  later page can contain in-window records. If a project ever observed
  unordered responses, the client-side half-open filter still keeps the
  stream correct; only the early stop would need removal.
- **A2**: the catalog items endpoint has no time-range filter or sort
  parameters (none documented); the full-catalog scan is therefore
  required.
- **A3**: response field names/types as documented: epoch-ms integers for
  all timestamps, `campaignState`/`messageMedium` strings, `itemId` a
  string, `totalItemsCount`/`nextPageUrl` present per the pagination
  docs. A shape change surfaces as the declared-missing-field zero-batch
  error, not silent null-fill.
- **A4**: no official Python SDK is required for three read-only GETs;
  stdlib HTTP satisfies ADR 0003 without an optional extra.

## Risks / Trade-offs

- **Catalog full scan**: every extract pages the entire bound catalog even
  for tiny windows — accepted (no server-side filter exists); large
  catalogs pay per-window cost proportional to catalog size, not window
  size. Catalogs are typically far smaller than event streams.
- **Early-stop correctness rests on the documented sort (A1)** — the sort
  is asserted in tests against the fake, and the client-side filter bounds
  damage to a missed early stop (extra fetching) rather than wrong rows.
  Worst case (sort not honored) is *skipped* records; A1 is called out in
  the README's behavior notes so integrators can verify against their
  project.
- **`nextPageUrl` followed verbatim** trusts Iterable to encode its own
  URLs; a malformed value surfaces as a URL/transport error naming the
  endpoint.
- **Catalog mutation during extraction** can shift page boundaries — the
  same listing-endpoint exposure every connector has; rerunning an
  unchanged window yields identical results.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory and archives the change. Possible later additions
(user-scoped event streams, lists/workflows metadata) are separate
changes.
