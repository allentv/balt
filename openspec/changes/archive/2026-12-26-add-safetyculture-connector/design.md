# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec` dataclasses,
spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings, so HTTP still comes from the standard library.

Endpoint facts verified against the vendor's docs (developer portal, OpenAPI
`Mitti API` v1.416.9): SafetyCulture rebranded to **Mitti**; the API's
long-term base URL is `https://api.mitti.com` and `https://api.safetyculture.io`
"still works and no shutoff date has been set". Auth is
`Authorization: Bearer {api_token}` (service-user tokens are recommended for
long-running integrations). `GET /feed/inspections` takes
`modified_after`/`modified_before` (Internet Date-Time / RFC 3339, e.g.
`2014-01-28T23:14:23.000Z`), `template[]`, `archived`
(`false`|`true`|`both`), `completed` (`true`|`false`|`both`), and
`web_report_link` (`private`|`public`). Responses wrap rows as
`{"metadata": {"next_page": "<path>", "remaining_records": N}, "data": [...]}`
— the docs state the `next_page` path MUST be used as returned and must not
be constructed, and `null` means no more records. Row fields include `id`,
`name`, `archived`, `owner_*`, `author_*`, `score`, `max_score`,
`score_percentage`, `duration`, `template_id`, `template_name`,
`date_started`, `date_completed`, `date_modified`, `created_at`,
`modified_at`, `location`, `conducted_on`, `web_report_link`, … Failures
return the `google.rpc.Status` shape (`{"code", "message", "details"}`);
429 carries `x-ratelimit-limit`/`x-ratelimit-remaining`/`x-ratelimit-reset`
headers. Boundary inclusivity of `modified_after`/`modified_before` is not
documented.

## Goals / Non-Goals

**Goals:**

- One fixed-schema `inspections` stream, exact half-open `[start, end)`
  selection on `modified_at`, deterministic ascending order.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Inspection question/answer content (`/feed/inspection_items`), actions,
  issues, users, templates, sites, or media downloads.
- The `/audits/search` endpoint as the window source: it returns only
  `audit_id`/`modified_at`/`template_id` and exposes a `limit` with **no
  offset/cursor parameter**, so windows larger than one page could not be
  enumerated reliably.
- Webhooks; writing inspections back; automatic retry on 429; token
  acquisition.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"metadata": ..., "data": [...]}` payloads). Alternatives: `requests`/
   `httpx` — rejected (the core dependency rule allows no HTTP libraries);
   monkeypatching urllib — rejected (brittle).
2. **Window → `modified_after`/`modified_before`, then exact client-side
   re-filter.** `extract()` builds both parameters purely from
   `ExtractWindow` (never wall clock), formatted RFC 3339 with `Z`.
   Because "after"/"before" inclusivity is undocumented, every returned
   inspection's parsed `modified_at` is re-checked against `[start, end)`
   while building rows: `== start` kept, `== end` dropped. Alternative:
   trust the API filter — rejected: undocumented boundary semantics could
   admit or drop rows exactly at the edges.
3. **`next_page` followed verbatim.** Each subsequent request uses the
   returned path exactly (it carries opaque, server-encoded parameters);
   only the first request is built from the window. The path is joined onto
   the configured base URL's host — never rewritten or re-encoded — and
   pagination stops at `next_page: null`.
4. **Explicit inclusion flags.** `archived=both` and `completed=both` are
   always sent so archived and in-progress inspections are not silently
   dropped by the defaults (`archived=false`).
5. **Spec-driven projection.** Parse only declared columns
   (`inspection_id`, `name`, `archived`, `owner_id`, `owner_name`,
   `author_id`, `author_name`, `template_id`, `template_name`, `score`,
   `max_score`, `score_percentage`, `duration`, `created_at`, `modified_at`,
   `date_completed`, `conducted_on`, `location`, derived `event_date`); a
   successful payload whose rows all lack a declared field raises naming the
   stream and field before any batch; undeclared fields
   (`organisation_id`, `template_author`, `document_no`, `prepared_by`,
   `personnel`, `client_site`, `web_report_link`, `date_modified`,
   `date_started`) are dropped, never read.
6. **Ordering requires buffering.** Pages are collected, then sorted by
   `modified_at` ascending with `inspection_id` as tie-breaker, and emitted
   in batches of 10,000 rows (postgres `_BATCH_ROWS`). Windowed extracts are
   bounded, so the buffer is acceptable.
7. **Auth and config.** Constructor `api_token`/`base_url` override
   `BALT_SAFETYCULTURE_API_TOKEN`/`BALT_SAFETYCULTURE_BASE_URL` (base URL
   defaults to `https://api.mitti.com`; the `api.safetyculture.io` alias
   works as an override for tenants with existing allowlists);
   environment loading goes through a `pydantic-settings` `BaseSettings`
   subclass (`SafetyCultureSettings`) whose field descriptions name each
   variable; a missing token raises naming the variable. Header:
   `Authorization: Bearer <token>`.
8. **Errors preserve context.** HTTP failures raise with status, endpoint,
   and the response body's `code`/`message` (401 invalid/expired token; 429
   includes the `x-ratelimit-*` values without auto-retrying); `URLError`
   → connection error; bad JSON or a body missing `metadata`/`data` → parse
   error. Each page is validated before its rows are buffered, so no partial
   batch is emitted from a failed page.
9. **Schema and load shape.** Fixed module-level `pa.Schema`; timestamps as
   `timestamp[us, tz="UTC"]` parsed from RFC 3339 values; `score`,
   `max_score`, `score_percentage` as `float64` (nullable), `duration` as
   `int64` seconds, `archived` as `bool`; derived `event_date` (UTC date of
   `modified_at`) as `partition_by=("event_date",)` with the default
   `write_mode="overwrite_partition"`; vendor IDs kept as strings
   (`audit_…`/`template_…` are opaque).
10. **Package layout.** `src/balt/connectors/safetyculture/` keeps
    `__init__.py` import-only: it re-exports `SafetyCultureConnector` and
    the declared `StreamSpec`. `schemas.py` holds the fixed stream schema,
    `connector.py` holds transport, window derivation, `next_page`
    pagination, boundary filtering, ordering, and error handling,
    `README.md` documents the endpoint, auth, environment variables, the
    SafetyCulture→Mitti rebrand, and a usage example, and `CHANGELOG.md`
    tracks connector revisions.

## Risks / Trade-offs

- [Vendor rebrand (SafetyCulture → Mitti) and dual hostnames] → default the
  documented long-term host, keep the `safetyculture` naming for the
  connector and env prefix, and allow `BALT_SAFETYCULTURE_BASE_URL` to pin
  either host.
- [The feed's modification dates include cloud-sync time and may lag the
  in-app edit] → the docs explicitly design `modified_after` polling around
  this; rerunning a window after the sync lands replaces the partition
  idempotently via `overwrite_partition`.
- [Full-window buffering increases memory on very large windows] → bounded
  by window size (orchestrator slices daily); batches flush at 10,000 rows
  after ordering.
- [Rate limits with no auto-retry] → a 429 raises with `x-ratelimit-*`
  context so the orchestrator can reschedule.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint choice, `next_page` handling, and boundary filtering are
settled above.
