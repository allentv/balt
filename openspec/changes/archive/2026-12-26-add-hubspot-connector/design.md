# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec` constants in
`schemas.py`, spec-driven projection, constructor-over-environment config via
a `pydantic-settings` `BaseSettings` class, deterministic ordering, and
contract tests via `balt.testing.assert_connector_contract`. Core
dependencies are pyarrow and pydantic-settings, so HTTP comes from the
standard library behind an injectable `transport=` seam.

Endpoint facts verified against HubSpot's docs: the current CRM endpoints
use date-versioned paths (`POST /crm/objects/2026-09/contacts/search`; the
legacy `v3` paths still resolve); search bodies take `filterGroups`
(AND within a group), a single `sorts` rule, `limit` (default 10, max 200),
and an integer-string `after` cursor echoed from `paging.next.after` (no
`paging.next` → last page); datetime property filters compare against epoch
**milliseconds** with `GTE`/`LT`/`BETWEEN`; contacts' internal last-modified
property is `lastmodifieddate` (companies/deals use `hs_lastmodifieddate` —
reusing the wrong name yields a generic 400); the default contact properties
returned are `createdate`, `email`, `firstname`, `hs_object_id`,
`lastmodifieddate`, `lastname`; a single query is capped at **10,000 total
results** (paging beyond → 400), pages are limited to 200 records, the
endpoint is rate-limited to five requests per second, and failures return
JSON with `status`/`message`/`correlationId`. Auth is
`Authorization: Bearer <private-app-token>`.

## Goals / Non-Goals

**Goals:**

- One fixed-schema `contacts` stream with exact half-open
  `[start, end)` selection on `lastmodifieddate`, deterministic ascending
  order, full cursor pagination, and correct results even past the
  10,000-result search cap.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Other CRM objects (deals, companies, tickets) — this change starts with
  contacts; each future object gets its own stream and schema change.
- OAuth/private-app token provisioning, association expansion, custom
  property discovery, archived-record recovery (search omits archived
  records), automatic retry on 429, and webhook sync — all outside the
  connector.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"total": ..., "results": [...], "paging": {...}}` payloads).
   Alternatives: `requests`/`httpx` — rejected (the core dependency rule
   allows no HTTP libraries); monkeypatching urllib — rejected (brittle).
2. **Search endpoint instead of list-all paging.** The GET list endpoint
   (`/crm/objects/2026-09/contacts`) cannot filter by time and would require
   scanning the entire portal; the search endpoint filters server-side on
   `lastmodifieddate` within the window. The request uses two filters in one
   filter group (`GTE` start, `LT` end, epoch-millisecond strings) — an
   exactly half-open server-side predicate — plus `sorts:
   [{propertyName: "lastmodifieddate", direction: "ASCENDING"}]` and
   `limit: 200`. Alternative: filter on `hs_lastmodifieddate` — rejected:
   verified that contacts' filterable internal name is `lastmodifieddate`.
3. **Single fixed `contacts` stream (no binding map yet).** `streams()`
   returns one `StreamSpec` named `contacts`; `extract()` raises for any
   other stream name, listing `contacts`. Alternative: a
   stream-name → object-type binding map like Slack's channel binding —
   deferred: each HubSpot object needs its own declared schema, so a map
   adds configuration without removing work until a second object lands;
   the fixed schema would have to change either way.
4. **10,000-result cap handled by window bisection.** The first query of a
   window inspects `total`; if it is at/above the 10,000 cap, the window is
   split at its midpoint (integer milliseconds) into `[start, mid)` and
   `[mid, end)` and each sub-window is queried recursively with the same
   cap check. Splits are half-open, so sub-windows neither overlap nor leave
   gaps; recursion stops when a sub-query is under the cap, and a window
   that can no longer shrink (end − start ≤ 1 ms) while still capped raises
   an actionable error instead of truncating. Alternative: surface a
   "refine your window" error and fail — rejected: a daily window on a busy
   portal legitimately exceeds the cap, and the connector's contract is
   complete extraction.
5. **Deduplicate by record id, then order client-side.** `after` is an
   offset cursor over a sort key that is not unique, so a record can repeat
   across a page boundary (and again between bisection segments if the
   source changes mid-extract). Records are collected per extract,
   deduplicated by `id` (first occurrence wins), sorted by
   (`lastmodifieddate`, `id`) ascending, and emitted in batches of 10,000
   (postgres `_BATCH_ROWS`). Alternative: emit while paging — rejected:
   dedupe and the deterministic sort need the full window, which is bounded
   by the orchestrator's window slicing.
6. **Exact boundaries client-side.** The parsed `lastmodifieddate`
   (millisecond precision) of every record is re-checked against
   `[start, end)` during batch construction: `== start` is kept,
   `== end` is dropped. This keeps the BALT contract independent of filter
   encoding (floor/ceil of sub-millisecond bounds to epoch-ms filter values:
   start floored, end ceiled so the server can only over-select).
7. **Spec-driven projection.** The request body names exactly the declared
   properties (`email`, `firstname`, `lastname`, `lifecyclestage`,
   `createdate`, `lastmodifieddate`); a 200 payload missing a declared
   property from every record raises naming the stream and field before any
   batch; undeclared fields (extra properties, `archived`, associations)
   are dropped, never read. `event_date` is derived from `lastmodifieddate`
   so partitions match the window key.
8. **Auth and config.** Constructor `token` overrides
   `BALT_HUBSPOT_PRIVATE_APP_TOKEN`; environment loading goes through a
   `pydantic-settings` `BaseSettings` subclass (`HubSpotSettings`) whose
   field description names the variable; missing value raises naming the
   variable. The base URL is fixed to `https://api.hubspot.com`. Alternative:
   accepting a portal-id parameter — rejected: the token scopes the request
   to its portal.
9. **Package layout.** `src/balt/connectors/hubspot/` keeps `__init__.py`
   import-only (re-exports `HubSpotConnector` and the `StreamSpec`);
   `schemas.py` holds the fixed stream schema, `connector.py` holds
   transport, filter/sort body construction, cursor pagination, bisection,
   dedupe/order, and error handling, `README.md` documents the endpoint,
   auth, environment variables, stream schema, and usage example, and
   `CHANGELOG.md` tracks connector revisions.

## Risks / Trade-offs

- [Records modified while an extract is paging] → dedupe plus a single
  extract pass bounds the impact; the rerun/idempotency contract (same
  window, unchanged source → identical batches) is unaffected, and
  overlapping windows are reconciled by `overwrite_partition`.
- [Search index lag: very recent modifications may not appear immediately]
  → windows are expected to be historical/UTC-day aligned by the
  orchestrator, so index lag has passed before a window is extracted; noted
  in the README.
- [10,000-cap bisection issues many small queries on dense windows] →
  bounded by log₂(window span) recursion depth; the 5 req/s rate limit
  surfaces as an actionable 429 rather than silent loss (no auto-retry —
  non-goal).
- [Contacts without a value for a declared nullable property] → NULL, not
  drift (spec: record-level sparsity scenario).
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, filter property name, cursor shape, and cap handling are
settled above.
