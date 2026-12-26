# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec` dataclasses,
spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings, so HTTP still comes from the standard library.

Endpoint facts verified against Ashby's docs (developers.ashbyhq.com,
OpenAPI `Ashby API` v2026-01-01): both streams are JSON-RPC-style `POST`
endpoints on the single host `https://api.ashbyhq.com` —
`/application.list` (permission `candidatesRead`) and
`/interviewSchedule.list` (permission `interviewsRead`) — authenticated with
HTTP Basic where the API key is the username and the password is blank
(`curl -u API_KEY:`). Requests send `{"limit", "cursor", "syncToken"}`;
responses return `{"success", "results", "moreDataAvailable", "nextCursor",
"syncToken"}`. First page: omit `cursor`; subsequent pages pass back the
exact `nextCursor`; `limit` caps the page size (100 max on sibling list
endpoints). Failures: 401 (missing key), 403 (wrong/deactivated key or
`missing_endpoint_permission`), and HTTP 200 bodies with
`success: false` + `errors[]` (codes such as `cursor_invalid`,
`next_cursor_expired`, `sync_token_expired`,
`incremental_sync_too_large`). Application records carry
`createdAt`/`updatedAt`; schedule records carry `createdAt`/`updatedAt` and a
nested `interviewEvents` array. Beyond `syncToken`, `cursor`, `limit` (plus
`interviewScheduleId` and `expand` on `interviewEvent.list`), the current
OpenAPI (v2026-01-01, re-checked 2026-12-26) also exposes
`createdAfter`/`createdBefore` on `application.list` (with `status`/`jobId`)
and `createdAfter` on `interviewSchedule.list` — but those filter creation
time, not `updatedAt`, so neither schema accepts a range capable of
expressing this connector's `updatedAt` window (artifact revision
2026-12-26).

## Goals / Non-Goals

**Goals:**

- Two fixed-schema streams (`applications`, `interview_schedules`) with exact
  half-open `[start, end)` selection on `updatedAt` and deterministic
  ascending order.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Candidate/job/user/jobPosting objects and write endpoints
  (`application.create`, `application.changeStage`, …).
- Webhook payloads (`applicationSubmit`, `applicationUpdate`).
- Automatic retry on 429/timeouts; token acquisition (the connector only
  consumes an API key).
- `interviewEvent.list` as its own stream: it *requires* an
  `interviewScheduleId` filter, so enumerating every event would need an
  N+1 fan-out over schedules; the nested events already ride along inside the
  `interview_schedules` stream (Decision 4).

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"success": true, "results": [...]}` payloads). Alternatives: `requests`/
   `httpx` — rejected (the core dependency rule allows no HTTP libraries);
   monkeypatching urllib — rejected (brittle).
2. **No server-side `updatedAt` filter exists — windowing is fully client-side.**
   Ashby's list endpoints accept no `updatedAfter` parameter; their
   `createdAfter`/`createdBefore` params filter creation time, which cannot
   express an `updatedAt` window (page controls are `limit`/`cursor`/
   `syncToken`), so `extract()` performs a stateless full
   pagination of the stream (`limit` page size, `cursor` until
   `moreDataAvailable` is false) and re-checks every record's parsed
   `updatedAt` against `[start, end)` while building rows: `== start` kept,
   `== end` dropped. Alternative: the incremental `syncToken` mode — rejected:
   it is stateful (the token must persist between runs, expires after 14
   days, and errors after 100 pages), which contradicts the stateless
   `ExtractWindow` contract where every extract derives its range from the
   window alone. Trade-off accepted and documented: each extract pages the
   full endpoint, so cost grows with total record count, not window size;
   daily windows against typical ATS volumes stay within one to a few pages.
3. **Exact half-open boundaries are the connector's job.** The window fields
   are second-precision ISO-8601 strings; parsed values are compared as
   timezone-aware UTC datetimes against `window.start`/`window.end`, so
   sub-second windows behave exactly as the BALT contract requires.
4. **Nested `interviewEvents` preserved as a JSON column.** The
   `interview_schedules` stream declares `interview_events` as a string
   column holding the schedule's `interviewEvents` array serialized with
   sorted keys and fixed separators, so reruns are byte-identical.
   Alternatives: dropping the array — rejected, it is the only place event
   times/interviewers appear without an N+1 fan-out; one row per event —
   rejected, it would change cardinality of a stream the spec declares as
   schedule-scoped.
5. **Spec-driven projection.** Parse only declared columns.
   `applications`: `application_id`, `created_at`, `updated_at`, `status`,
   `candidate_id`, `candidate_name`, `candidate_email`, `stage_id`,
   `stage_title`, `job_id`, `job_title`, `archived_at`, `archive_reason`,
   derived `event_date`. `interview_schedules`: `schedule_id`, `status`,
   `application_id`, `interview_stage_id`, `created_at`, `updated_at`,
   `interview_events`, derived `event_date`. A 200 `success: true` payload
   whose records all lack a declared field raises naming the stream and field
   before any batch; undeclared fields (`source`, `customFields`,
   `submitterClientIp`, …) are dropped, never read. Nested `candidate`/
   `job`/`currentInterviewStage` objects are flattened into the declared
   scalar columns.
6. **Ordering requires buffering.** Pages are collected, then sorted by
   `updatedAt` ascending with `id` as tie-breaker, and emitted in batches of
   10,000 rows (postgres `_BATCH_ROWS`). Windowed extracts are bounded, so
   the buffer is acceptable.
7. **Auth and config.** Constructor `api_key`/`base_url` override
   `BALT_ASHBY_API_KEY`/`BALT_ASHBY_BASE_URL` (base URL defaults to
   `https://api.ashbyhq.com`); environment loading goes through a
   `pydantic-settings` `BaseSettings` subclass (`AshbySettings`) whose field
   descriptions name each variable; a missing API key raises naming the
   variable. Header: `Authorization: Basic base64(apiKey + ":")`,
   `Accept: application/json; version=1`.
8. **Errors preserve context.** 401/403 raise with status, endpoint, and the
   response body text (403 distinguishes `missing_endpoint_permission`);
   a 200 with `success: false` raises with the joined `errors[].messages`
   (so `cursor_invalid`/`next_cursor_expired` surface verbatim); `URLError`
   → connection error; bad JSON → parse error. Pages are fully validated
   before rows are buffered, so no partial batch is emitted from a failed
   page.
9. **Schema and load shape.** Fixed module-level `pa.Schema` per stream;
   all timestamps `timestamp[us, tz="UTC"]` parsed from Ashby's ISO-8601
   values; derived `event_date` (UTC date of `updated_at`) as
   `partition_by=("event_date",)` with the default
   `write_mode="overwrite_partition"`; Ashby UUIDs kept as strings.
10. **Package layout.** `src/balt/connectors/ashby/` keeps `__init__.py`
    import-only: it re-exports `AshbyConnector` and the declared
    `StreamSpec`s. `schemas.py` holds the fixed stream schemas,
    `connector.py` holds transport, window derivation, cursor pagination,
    boundary filtering, ordering, and error handling, `README.md` documents
    the endpoints, auth, environment variables, and a usage example, and
    `CHANGELOG.md` tracks connector revisions.

## Risks / Trade-offs

- [Full pagination per extract costs more as ATS data grows] → accepted:
  stateless windowing requires it; pages are capped at `limit` and batches
  flush at 10,000 rows. If this becomes a bottleneck, a future change can add
  an opt-in persisted watermark — not part of this change.
- [Full-window buffering increases memory on very large windows] → bounded by
  the endpoint's total record count; orchestrator windows are daily.
- [Ashby silently requires endpoint permissions on the API key] → 403 with
  `missing_endpoint_permission` surfaces as an actionable error naming the
  stream's endpoint.
- [Fields nested under objects could change shape without notice] →
  projection reads only the flattened declared columns and treats the nested
  JSON array as an opaque deterministic column.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — the missing time filter is answered by client-side windowing
(Decision 2), and stream/field choices are settled above.
