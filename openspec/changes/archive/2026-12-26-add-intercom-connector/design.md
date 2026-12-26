# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec`-plus-binding
dataclasses, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings, so HTTP comes from the standard library.

Endpoint facts verified against Intercom's docs and their published OpenAPI
bundle (`https://developers.intercom.com/_bundle/docs/references/@2.19/rest-api/api.intercom.io.yaml`,
retrieved 2026-12-26): `POST https://api.intercom.io/conversations/search`
takes a body with `query` (single filter or composite `AND`/`OR`, max 2
levels of nesting, max 15 filters per group), optional `sort`
(`{field, order: ascending|descending}`; results default to `updated_at`
newest-first), and optional `pagination` (`{per_page: 1..150,
starting_after}`). `updated_at` is a searchable `Date (UNIX timestamp)`
field accepting `>=` and `<`, filtered to the exact second in UTC. Responses
are `conversation.list` objects: a `conversations` array plus `pages`
(`cursor_pages`) whose `next.starting_after` cursor is omitted on the last
page; the request cursor is passed as `pagination.starting_after`.
Authentication is `Authorization: Bearer <access token>`; the
`Intercom-Version` header selects the API version (enum runs `1.0`–`2.19`;
omitting it falls back to the app package version or `1.0`). Errors return
an `error.list` body with `errors[].code`/`message`/`request_id` — 400
(`invalid_query`, `invalid_operator`, `invalid_field`, `invalid_per_page`),
401 (`unauthorized`, "Access Token Invalid"), 403 (`api_plan_restricted`).
Regional hosts: `https://api.intercom.io` (default), `https://api.eu.intercom.io`,
`https://api.au.intercom.io`. Docs:
`https://developers.intercom.com/docs/references/rest-api/api.intercom.io/conversations/searchconversations`,
`https://developers.intercom.com/docs/build-an-integration/learn-more/rest-apis/pagination`.

Note: `GET /conversations` (list) has **no** time filter and no sort
parameter, so it cannot implement a bounded window efficiently; the search
endpoint exists precisely for attribute-filtered, sortable, cursor-paginated
fetches and is the correct window surface.

## Goals / Non-Goals

**Goals:**

- One fixed-schema `conversations` stream, exact half-open `[start, end)`
  `updated_at` selection driven by server-side filters plus a client-side
  re-check, deterministic ascending order, cursor pagination with an early
  stop at the window end.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Additional streams (`contacts`, `companies`, `tickets`,
  conversation parts/messages) — this change starts with one stream.
- Webhook-based incremental capture; token acquisition (Intercom OAuth
  flows) stays outside the connector.
- Automatic retry / backoff on throttling; failures surface as actionable
  errors instead.
- Reading `custom_attributes` (an untyped map) or nested conversation parts
  into the stream; rows carry flattened scalars only.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `conversation.list` payloads — including canned `pages` cursors).
   Alternatives: `requests`/`httpx` — rejected (the core dependency rule
   allows no HTTP libraries); monkeypatching urllib — rejected (brittle).
   The search endpoint is a POST with a JSON body, which the stdlib seam
   supports via `urllib.request.Request(..., data=..., method="POST")`.
2. **Single `conversations` stream; no binding map.** The endpoint returns
   every conversation in the workspace, so there is nothing to bind;
   `streams()` declares one `StreamSpec` named `conversations` and
   `extract()` validates the stream name (unknown stream → error listing
   configured names, mirroring postgres/jira). Alternative: scoping to a
   segment/inbox via extra filters — rejected for this change: it adds
   configuration surface the brief does not call for; the same search query
   body can grow a filter later without changing the window contract.
3. **Exact half-open boundaries.** The request body sends
   `query: {operator: AND, value: [{field: updated_at, operator: ">=",
   value: start_epoch}, {field: updated_at, operator: "<", value:
   end_epoch}]}` (epoch seconds as strings, mirroring the documented
   example) with `sort: {field: updated_at, order: "ascending"}`; every
   conversation's parsed `updated_at` is then re-checked against
   `[start, end)` while building rows (`== start` kept, `== end` dropped).
   This keeps the BALT window contract independent of API boundary
   semantics (`>=`/`<` are second-granularity and must not be trusted for
   microsecond-precise windows).
4. **Cursor pagination with an early stop.** Follow
   `pages.next.starting_after` → `pagination.starting_after` until the
   cursor is absent or the current page's first out-of-window conversation
   appears (`updated_at >= end`); conversations at exactly `end` are dropped
   anyway and later ones only increase, so stopping is safe and avoids
   paging through the whole inbox. `per_page: 150` (the documented maximum)
   minimizes round trips.
5. **Ordering requires buffering; ties are broken by `id`.** All in-window
   pages are collected, deduplicated by `id` (cursor pages can overlap while
   the workspace changes), sorted by `(updated_at, id)` ascending, and
   emitted in batches of 10,000 rows (`postgres` `_BATCH_ROWS`). `updated_at`
   has one-second granularity and cursor stability across ties is not
   documented, so API order alone cannot guarantee determinism. Alternative:
   stream rows in API order — rejected: a page boundary splitting an
   `updated_at` tie would make batch contents fragile across reruns.
6. **Spec-driven projection.** Parse only declared columns (`id`,
   `created_at`, `updated_at`, `state`, `open`, `read`, `priority`, `title`,
   `admin_assignee_id`, `team_assignee_id`, `source_type` ← `source.type`,
   `contact_ids` ← `contacts.contacts[].id`, `waiting_since`,
   `snoozed_until`, plus derived `event_date`); a 200 response missing a
   declared field raises naming the stream and field before any batch;
   undeclared payloads (`source.body`, `custom_attributes`, `ticket`,
   `statistics`, `conversation_rating`, nested `contacts` objects beyond
   ids) are dropped, never read.
7. **Auth and config.** Constructor `token`/`base_url` override
   `BALT_INTERCOM_ACCESS_TOKEN`/`BALT_INTERCOM_BASE_URL`; environment
   loading goes through a `pydantic-settings` `BaseSettings` subclass
   (`IntercomSettings`) whose field descriptions name each variable, so
   settings load directly from the environment; a missing token raises
   naming the variable. `base_url` defaults to `https://api.intercom.io` so
   EU/AU workspaces can point at `api.eu.intercom.io`/`api.au.intercom.io`
   without code changes. Non-2xx responses raise with status, endpoint, and
   the `error.list` code/message; malformed JSON raises with parse context.
8. **Schema and load shape.** Fixed module-level `pa.Schema` in
   `schemas.py` (house pattern: schema-as-code, never inferred); Intercom's
   UNIX-second `created_at`/`updated_at`/`waiting_since`/`snoozed_until`
   become `timestamp[us, tz="UTC"]`; derived `event_date` (UTC date of
   `updated_at`) as `partition_by=("event_date",)` with the default
   `overwrite_partition` write mode, so retries and backfills stay
   idempotent.
9. **Package layout.** `src/balt/connectors/intercom/` keeps `__init__.py`
   import-only: it re-exports `IntercomConnector` and the declared
   `StreamSpec`. `schemas.py` holds the fixed stream schema, `connector.py`
   holds transport, request construction, cursor pagination, boundary
   filtering, ordering, and error handling, `README.md` documents the
   endpoint, auth, environment variables, stream shape, and a usage
   example, and `CHANGELOG.md` tracks connector revisions.

## Risks / Trade-offs

- [Full-window buffering increases memory on very large windows] → bounded
  by window size (orchestrator slices daily); the early stop (Decision 4)
  caps pagination at the window, and batches flush at 10,000 rows after
  ordering.
- [Conversations updated during pagination shift cursor pages, duplicating or
  skipping a row] → in-run deduplication by `id` plus the deterministic
  `(updated_at, id)` sort keep emitted batches stable; the next windowed
  rerun picks up anything missed.
- [Search-filter second granularity vs. microsecond window bounds] →
  server-side `>= start` may include a conversation at `start` truncated to
  the second (correct) or, in theory, one just before it is excluded — the
  client-side `[start, end)` re-check (Decision 3) makes the emitted set
  exact either way.
- [`Intercom-Version` pin drifting from the workspace's app version] → the
  explicit header (`2.19`) freezes request/response behavior; upgrading is a
  deliberate connector change with fixtures updated alongside.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint choice (search over list), boundary handling, pagination,
and configuration are settled above.
