# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
`postgres`/`buildkite`/`slack` exemplars establish the house pattern for
fixed-schema HTTP SaaS sources: module-level `StreamSpec` constants in
`schemas.py`, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config through a pydantic-settings
`BaseSettings` class, stdlib `urllib` behind an injectable `transport=`
seam, deterministic ordering, and contract tests via
`balt.testing.assert_connector_contract`. Core dependencies are pyarrow and
pydantic-settings only, so no HTTP library and no vendor SDK may enter the
core.

Kit API facts verified against official sources:

- **API v4 is stable at `https://api.kit.com/v4/...`**; v3
  (`https://api.convertkit.com/v3/...`) "is still available but is
  deprecated and will be sunset in the future. We recommend using API V4"
  (https://developers.kit.com/api-reference/overview; migration details:
  https://developers.kit.com/api-reference/upgrading-to-v4 — "The URLs for
  the API endpoints are now `api.kit.com/v4/...` … they are otherwise
  unchanged unless called out specifically below").
- **Authentication**: two mechanisms, OAuth 2.0 and API keys; for API keys
  "Send the key only in the `X-Kit-Api-Key` header. Do not put it in
  `Authorization: Bearer` — the API reads `Bearer` as an OAuth token and
  returns `401`"; keys are scope presets (`Read-only` covers
  `subscribers:read`); API-key rate limit is 120 requests/60s
  (https://developers.kit.com/api-reference/authentication).
- **List subscribers**: `GET /v4/subscribers` is cursor-paginated;
  defaults to `status=active` (so extraction must pass `status=all`);
  supports `created_after`/`created_before` as `yyyy-mm-dd` date filters,
  `sort_field=created_at`/`sort_order=asc`, and `per_page` default 500,
  max 1000 (https://developers.kit.com/api-reference/subscribers/list-subscribers).
- **List campaigns**: Kit v4 renamed campaigns to broadcasts:
  `GET /v4/broadcasts` returns objects with `id`, `created_at`
  (`"2023-02-17T11:43:55Z"`), `subject`, `status`, `send_at`,
  `published_at`; its date filters are `sent_after`/`sent_before` — on
  *send* time, not creation time
  (https://developers.kit.com/api-reference/broadcasts/list-broadcasts).
- **Cursor pagination** is uniform: response carries
  `pagination.has_previous_page`/`has_next_page`/`end_cursor`; next page is
  `?after=<end_cursor>` (https://developers.kit.com/api-reference/pagination).
- Results "may briefly lag recent changes" (eventual consistency,
  list-subscribers page above).

Alternatives considered: **Kit API v3** (deprecated, sunset planned —
rejected); **OAuth 2.0** (requires registering an app, refresh-token
rotation, and only bulk endpoints require it — rejected: API keys are the
documented path for automating your own account); **an official Python
SDK** (Kit publishes no official Python client — assumption A5 below — and
per ADR 0003 an extra exists only when an SDK is genuinely required, so
stdlib HTTP stands).

## Goals / Non-Goals

**Goals:**

- A `ConvertKitConnector` with `name = "convertkit"` exposing fixed
  `subscribers` and `campaigns` streams with exact half-open
  `[start, end)` selection on `created_at`, deterministic ascending order,
  and zero-batch schema-drift guarantees.
- Tests green with HTTP entirely faked at one transport seam.

**Non-Goals:**

- No writes of any kind (no subscribe/tag endpoints), no OAuth flows, no
  bulk endpoints (`/v4/bulk/*` are OAuth-only).
- No event/automation/purchase/form streams, no per-subscriber detail
  lookups, no engagement metrics — this change starts with the two
  account-wide listing streams.
- No snapshot or CDC semantics for subscriber updates: `subscribers` is
  windowed on `created_at`, so a subscriber modified later is not
  re-emitted in a subsequent window (downstream merge on `id` is the
  reconciliation path).
- No shared base class or helpers with any other connector — the protocol
  is structural (postgres/redshift precedent).

## Decisions

1. **Package layout follows the postgres house pattern**: new
   `src/balt/connectors/convertkit/` with `__init__.py` re-exporting only
   the connector and its `StreamSpec`s, `schemas.py` holding the fixed
   module-level schemas, `connector.py` holding settings, transport,
   pagination, projection, ordering, and error handling, plus
   `README.md`/`CHANGELOG.md`. The fixed-schema camp is chosen over the
   neo4j/valkey caller-declared camp because Kit's subscriber and campaign
   shapes are stable platform records — nothing about them is
   caller-defined.
2. **Endpoint set: v4 only.** Base `https://api.kit.com/v4`; streams map to
   `GET /v4/subscribers` (with `status=all&sort_field=created_at&sort_order=asc&per_page=500`)
   and `GET /v4/broadcasts` (with `per_page=500`, exposed under the stream
   name `campaigns` — Kit's own docs still call broadcasts "email
   campaigns", and the assignment's stream vocabulary says `campaigns`).
3. **Window mapping — subscribers.** Server-side prefilter passes
   `created_after=<date of window.start>` and
   `created_before=<date of window.end>` (day granularity, padded to cover
   the window); the exact boundary is then enforced client-side by
   re-checking each parsed `created_at` against `[start, end)` — inclusive
   or exclusive API date semantics cannot widen or narrow the window
   (assumption A1: the date filters act on `created_at` and are inclusive;
   padding plus the client-side filter makes the inclusivity irrelevant).
4. **Window mapping — campaigns.** The only server-side date filters are
   `sent_after`/`sent_before`, which act on send time, so passing them
   would query the wrong column (a campaign created in-window but sent
   outside it would be dropped, and vice versa). The connector therefore
   pages all broadcasts with the cursor and filters client-side on
   `created_at`. Full-scan cost is accepted for correctness (Risks).
5. **Two-phase extract: fetch, validate, then emit.** `extract()` is a
   plain function: phase 1 resolves settings, lazily builds the request
   loop, follows `pagination.has_next_page`/`end_cursor` until exhausted,
   decodes pages, and keeps only in-window rows; phase 2 validates that
   every declared column is present across the window's rows (absent →
   `ValueError` naming stream and column with **zero batches**); phase 3
   sorts by `(created_at, id)` and slices `pa.RecordBatch.from_pylist` at
   `_BATCH_ROWS = 10_000`. Nothing is emitted before validation, so failed
   extracts emit nothing.
6. **Projection.** Declared columns are projected explicitly from response
   fields (`subscribers`: `id`, `email_address`, `state`, `first_name`,
   `created_at`, `updated_at`, derived `event_date`; `campaigns`: `id`,
   `subject`, `status`, `created_at`, `send_at`, `published_at`, derived
   `event_date`). ISO-8601 timestamps parse to tz-aware UTC (`timestamp`
   fields are `tz="UTC"`); a `null` timestamp emits NULL; extra response
   fields (`fields`, `tags`, `attribution`, `content`, …) are never read.
7. **Config and errors.** `ConvertKitSettings(BaseSettings)` exposes
   `api_key` ↔ `BALT_CONVERTKIT_API_KEY`; a constructor `api_key` argument
   overrides the environment; a missing value raises naming the variable.
   Every request carries `X-Kit-Api-Key`. Non-2xx responses raise
   `ConvertKitAPIError` carrying status, endpoint, and a body snippet
   (401/403 therefore surface with the API's own error text);
   `urllib.error.URLError` becomes a chained
   `ConnectionError("convertkit connection failed: …")` preserving the
   original (buildkite precedent). `pyproject.toml` is untouched: no extra,
   no new dependency.
8. **Ordering is `(created_at, id)` ascending**, a total order derived
   from the source itself; page arrival order never leaks. Combined with
   window-bounded queries, an unchanged account yields byte-identical
   batches on rerun (reconciliation on change happens downstream via
   `overwrite_partition` keyed on the derived `event_date`, the UTC date of
   `created_at`).
9. **Independent duplicate, by house precedent.** No cross-imports with
   other connector packages; window semantics come from
   `src/balt/contracts.py` unchanged.
10. **Tests fake the transport at one seam.** `transport=` constructor arg
    receives `(url, headers)` and returns the raw body; the fake records
    URLs and headers (asserting `X-Kit-Api-Key` present, key absent from
    URLs). The five mandated cases run through
    `assert_connector_contract`; extras cover cursor traversal, boundary
    keep/drop, campaigns client-side filtering, deterministic ordering
    under shuffled page order, declared-missing-field zero-batch drift,
    extra-field drop, config precedence and variable naming, and batching
    at `_BATCH_ROWS = 2`. A contract-case module joins
    `tests/contract_cases/convertkit.py` in `tests/test_connector_contract_gate.py`.

## Assumptions

- **A1**: Kit's `created_after`/`created_before` are inclusive
  `yyyy-mm-dd` filters on `created_at`; the day-padded request plus the
  client-side half-open filter makes the exact inclusivity unobservable.
- **A2**: v4 response shapes keep v4 field names as documented:
  `subscribers[]` with integer `id`, `email_address`, `state`,
  `first_name`, ISO `created_at`/`updated_at`; `broadcasts[]` with integer
  `id`, `subject`, `status`, ISO `created_at`/`send_at`/`published_at`.
  A shape change surfaces as the declared-missing-field zero-batch error,
  not silent null-fill.
- **A3**: `pagination.has_next_page`/`end_cursor` semantics are uniform
  across v4 list endpoints (documented under Pagination).
- **A4**: a `Read-only`-preset key is sufficient for both endpoints;
  insufficient scopes surface as 403 with the API's error body.
- **A5**: Kit ships no official Python SDK, so stdlib HTTP satisfies ADR
  0003 without an optional extra.

## Risks / Trade-offs

- **Campaigns full scan**: accounts with very large broadcast histories
  page through all of them per extract even for small windows — accepted
  for correctness (the send-time filters query the wrong column); windows
  are orchestrator-sliced and broadcast counts are typically modest.
- **Date-granularity server filter on subscribers** fetches up to two extra
  days of records per window — cheap, and the client-side filter removes
  them before batching.
- **Eventual consistency** in Kit's listings means a record created just
  before a window closes may briefly lag — the same eventual-consistency
  exposure every listing API has; rerunning the window after the lag
  resolves yields identical results under `overwrite_partition`.
- **Subscriber updates are not re-emitted** (window on `created_at`) —
  documented in the README; snapshot/CDC semantics are out of scope.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory and archives the change. Possible later additions
(tags/automations streams, engagement metrics) are separate changes.
