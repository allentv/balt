# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec`-plus-binding
dataclasses, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings, so HTTP still comes from the standard library.

Endpoint facts verified against Gong's docs (help.gong.io API reference,
`GET /v2/calls` OpenAPI): the endpoint lives on a per-company base URL
(`https://<tenant>.api.gong.io`), takes required `fromDateTime`/`toDateTime`
query parameters plus optional `cursor` and `workspaceId`, returns up to 100
calls per page in `calls[]` with `records.cursor` when more results exist,
and authenticates with `Authorization: Basic base64(accessKey:accessKeySecret)`
(API keys) or Bearer (OAuth). `fromDateTime` returns calls that "started on
or after" it; `toDateTime` returns calls that "started before" it; for
web-conference calls the filtered date is the *scheduled* time. Responses
carry `requestId` + `errors[]`; failures are 400/401/404/429/500, and a 404
on this endpoint means "No calls match the request". Call timestamps are
ISO-8601 with an offset, without milliseconds. Docs:
https://help.gong.io/apidocs/retrieve-call-data-by-date-range-v2calls-2 and
https://help.gong.io/apidocs/gong-api-overview.

## Goals / Non-Goals

**Goals:**

- One fixed-schema `calls` stream, exact half-open `[start, end)` selection on
  `started`, deterministic ascending order.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Participants, transcripts, content, media URLs, or tracker/interaction
  data (`POST /v2/calls/extensive`, `/v2/calls/transcript`).
- Writing calls back to Gong (`POST /v2/calls`), user listing, stats, or
  Data Cloud/warehouse exports.
- Automatic retry on `429`/`Retry-After`; the orchestrator retries and loads
  are idempotent via `overwrite_partition`.
- OAuth token acquisition — the connector only consumes API-key credentials.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"calls": [...], "records": {...}}` payloads). Alternatives: `requests`/
   `httpx` — rejected (the core dependency rule allows no HTTP libraries);
   monkeypatching urllib — rejected (brittle).
2. **Window → request parameters, then exact client-side re-filter.**
   `extract()` builds `fromDateTime=start` and `toDateTime=end` purely from
   `ExtractWindow` (never wall clock). Gong's documented semantics are
   "on or after / before", i.e. half-open, but timestamps are second-precision
   and web-conference calls are narrowed by their *scheduled* time, so every
   returned call's parsed `started` value is re-checked against
   `[start, end)` while building rows. Alternative: trust the API filter —
   rejected: truncation at the boundary and scheduled-vs-started semantics
   could admit calls outside the window. Known limitation (documented, not
   hidden): a web-conference call scheduled before the window that actually
   started inside it may not be returned by the API; the connector cannot
   recover rows the endpoint never returns.
3. **Empty-window `404` is a valid empty result.** The endpoint documents
   404 as "No calls match the request", so a 404 from `/v2/calls` completes
   the extract with zero batches instead of raising. Every other status
   raises (Decision 6). Alternative: always raise on 404 — rejected: would
   make every zero-row window fail the contract's empty-window case.
4. **Cursor pagination.** Re-send the identical request with
   `cursor=records.cursor` until the response omits it, keeping other
   parameters unchanged. Pages are collected, then ordered, because the API's
   page order is not contractual.
5. **Ordering requires buffering.** All matching calls of the window are
   collected, sorted by `started` ascending with `call_id` as tie-breaker,
   and emitted in batches of 10,000 rows (postgres `_BATCH_ROWS`). Windowed
   extracts are bounded by the window, so the buffer is acceptable.
6. **Spec-driven projection.** Parse only declared columns (`call_id`,
   `title`, `started`, `scheduled`, `duration_seconds`, `primary_user_id`,
   `direction`, `system`, `scope`, `media`, `language`, `workspace_id`,
   plus derived `event_date`); a 200 payload whose calls all lack a declared
   field raises naming the stream and field before any batch; undeclared
   fields (`url`, `sdrDisposition`, `clientUniqueId`, `customData`,
   `meetingUrl`, …) are dropped, never read. Gong documents that it may add
   fields at any time, so undeclared keys are ignored by design.
7. **Auth and config.** Constructor `base_url`/`access_key`/`access_key_secret`
   override `BALT_GONG_BASE_URL`/`BALT_GONG_ACCESS_KEY`/
   `BALT_GONG_ACCESS_KEY_SECRET`; environment loading goes through a
   `pydantic-settings` `BaseSettings` subclass (`GongSettings`) whose field
   descriptions name each variable, so settings load directly from the
   environment; a missing value raises naming the variable. The request
   header is `Authorization: Basic base64(accessKey:accessKeySecret)`.
8. **Errors preserve context.** HTTP failures raise with status, endpoint,
   and the body's `errors`/`requestId` (401 names invalid credentials or
   scope; 400 names invalid parameter/expired cursor; 429 reports
   `Retry-After` without auto-retrying); `URLError` → connection error;
   bad JSON → parse error. No partial batch is emitted from a failed page.
9. **Schema and load shape.** Fixed module-level `pa.Schema`; `started` and
   `scheduled` emitted as `timestamp[us, tz="UTC"]` parsed from the offset
   timestamp; derived `event_date` (UTC date of `started`) as
   `partition_by=("event_date",)` with the default
   `write_mode="overwrite_partition"`; `call_id` kept as string (Gong IDs are
   up to 20 digits). Alternative: integer ids — rejected: 20-digit ids exceed
   exact float/JS integer ranges and Gong's own docs say store them as
   strings.
10. **Package layout.** `src/balt/connectors/gong/` keeps `__init__.py`
    import-only: it re-exports `GongConnector` and the declared
    `StreamSpec`. `schemas.py` holds the fixed stream schema,
    `connector.py` holds transport, window derivation, cursor pagination,
    boundary filtering, ordering, and error handling, `README.md` documents
    the endpoint, auth, environment variables, and a usage example, and
    `CHANGELOG.md` tracks connector revisions.

## Risks / Trade-offs

- [Full-window buffering increases memory on very large windows] → bounded by
  window size (orchestrator slices daily); batches flush at 10,000 rows after
  ordering.
- [Web-conference calls are filtered by scheduled time server-side] →
  exact client-side filter guarantees no out-of-window row is emitted
  (Decision 2); rows the API never returns are a documented endpoint
  limitation.
- [404 ambiguity between "no calls" and a wrong path] → the connector only
  issues the documented `/v2/calls` path against a configured base URL, so
  404 carries the endpoint's documented empty-result meaning; credentials
  failures surface as 401, not 404.
- [Company rate limit (default 3 rps / 10k requests per day)] → no
  auto-retry; a 429 raises with `Retry-After` context so the orchestrator
  can reschedule the task.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, auth scheme, empty-window behavior, and boundary handling
are settled above.
