# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec` dataclasses,
spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings, so HTTP still comes from the standard library.

Endpoint facts verified against HiBob's docs (apidocs.hibob.com OpenAPI):
`GET https://api.hibob.com/v1/timeoff/requests/changes` takes required
`since` (ISO 8601 date-time), optional `to` (must be later than `since` and
cannot extend more than 6 months beyond it; older ranges return an error),
and optional `includePending` (default `false` — set to `true` so changes on
pending requests are not silently dropped). It returns one
`{"changes": [...]}` payload with no pagination, filtered by *the date the
change occurred*, each item being a snapshot of the request at change time
(`changeType`, `requestId`, `employeeId`, `employeeDisplayName`,
`employeeEmail`, `policyTypeDisplayName`, `type`, `createdOn`,
`durationUnit`, `totalDuration`, `totalCost`, `changeReason`, `visibility`,
`startDate`, `endDate`, `timeZone`, nested `durations[]`, …). Auth is HTTP
Basic with a service-user ID and token:
`authorization: Basic base64(SERVICE-USER-ID:TOKEN)` (service users created
in Bob under Integrations → API service users; OAuth exists for marketplace
partners only). Production base URL `https://api.hibob.com/v1`, sandbox
`https://api.sandbox.hibob.com/v1`. The endpoint's boundary inclusivity
(`since`/`to`) is not documented.

## Goals / Non-Goals

**Goals:**

- One fixed-schema `time_off_changes` stream, exact half-open `[start, end)`
  selection on `createdOn`, deterministic ascending order.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- The employees snapshot (`POST /people/search`): it has no time filter, no
  pagination, and no documented update timestamp, so no honest window
  mapping exists for it (recorded in proposal.md).
- Whos-Out snapshots, time-off balances/policies, per-employee request
  detail endpoints, attendance entries (`POST /attendance/entries/search`
  requires a per-employee `employeeId` filter and a ≤33-day range, making it
  an N+1 fan-out), and webhooks.
- Automatic retry on 429; OAuth token acquisition; writing time-off data
  back to Bob.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"changes": [...]}` payloads). Alternatives: `requests`/`httpx` —
   rejected (the core dependency rule allows no HTTP libraries);
   monkeypatching urllib — rejected (brittle).
2. **Window → `since`/`to`, then exact client-side re-filter.** `extract()`
   builds `since=start` and `to=end` purely from `ExtractWindow` (never wall
   clock). Because the docs do not state whether `since`/`to` are inclusive,
   every returned change's parsed `createdOn` is re-checked against
   `[start, end)` while building rows: `== start` kept, `== end` dropped.
   Alternative: trust the API filter — rejected: undocumented boundary
   semantics could admit or drop rows exactly at the edges.
3. **Window length validated up front.** Bob rejects `since`/`to` ranges
   wider than 6 months; the connector raises a clear error naming the limit
   before sending any request, so a bad orchestrator window fails with an
   actionable message instead of an opaque 400.
4. **Naive `createdOn` is UTC.** The documented examples return
   `createdOn` without an offset (e.g. `2025-08-17T18:29:10.408597`) while
   other Bob timestamps are documented as UTC-style; the connector parses
   naive values as UTC and emits `timestamp[us, tz="UTC"]`. Alternative:
   use the request's `timeZone` field — rejected: that is the *request's*
   business time zone (e.g. `America/New_York`), not the write time.
   Recorded as an assumption; if a future API revision adds offsets, the
   parser honors them.
5. **Single-pass read, no pagination.** The endpoint returns the complete
   `changes` array for the range in one response; the connector reads it
   once, filters, sorts, and batches. `includePending=true` is always sent
   so pending-status changes are included (the documented default omits
   them).
6. **Spec-driven projection.** Parse only declared columns
   (`change_type`, `request_id`, `change_reason`, `employee_id`,
   `employee_name`, `employee_email`, `policy_type`, `request_type`,
   `duration_unit`, `total_duration`, `total_cost`, `start_date`,
   `end_date`, `time_zone`, `visibility`, `created_on`, `original_request_id`,
   `previous_request_id`, derived `event_date`); a successful payload whose
   changes all lack a declared field raises naming the stream and field
   before any batch; undeclared fields (nested `durations[]`, …) are
   dropped, never read.
7. **Auth and config.** Constructor `service_user_id`/`service_token`/
   `base_url` override `BALT_HIBOB_SERVICE_USER_ID`/
   `BALT_HIBOB_SERVICE_TOKEN`/`BALT_HIBOB_BASE_URL` (base URL defaults to
   `https://api.hibob.com/v1`); environment loading goes through a
   `pydantic-settings` `BaseSettings` subclass (`HiBobSettings`) whose field
   descriptions name each variable; a missing value raises naming the
   variable. Header: `Authorization: Basic base64(serviceUserId:serviceToken)`.
8. **Errors preserve context.** HTTP failures raise with status, endpoint,
   and a response-body snippet (400 names the rejected `since`/`to` range or
   format; 401 invalid credentials; 429 rate limit); `URLError` → connection
   error; bad JSON or a body without a `changes` array → parse error. The
   response is validated before rows are buffered, so no partial batch is
   emitted from a failed request.
9. **Ordering requires buffering.** The in-window changes are sorted by
   `createdOn` ascending with `request_id` then `change_type` as
   tie-breakers, then emitted in batches of 10,000 rows (postgres
   `_BATCH_ROWS`). A six-month-capped response set is bounded, so the buffer
   is acceptable.
10. **Schema and load shape.** Fixed module-level `pa.Schema`;
    `created_on` as `timestamp[us, tz="UTC"]`; `start_date`/`end_date` as
    `date32` (Bob returns plain dates); `request_id`/`original_request_id`/
    `previous_request_id` as `int64` (documented as JSON numbers);
    `total_duration`/`total_cost` as `float64`; derived `event_date` (UTC
    date of `created_on`) as `partition_by=("event_date",)` with the default
    `write_mode="overwrite_partition"`.
11. **Package layout.** `src/balt/connectors/hibob/` keeps `__init__.py`
    import-only: it re-exports `HiBobConnector` and the declared
    `StreamSpec`. `schemas.py` holds the fixed stream schema, `connector.py`
    holds transport, window derivation, boundary filtering, ordering, and
    error handling, `README.md` documents the endpoint, auth, environment
    variables, and a usage example, and `CHANGELOG.md` tracks connector
    revisions.

## Risks / Trade-offs

- [Naive `createdOn` may not actually be UTC] → documented assumption
  (Decision 4); the parser honors offsets if the API starts sending them.
- [6-month range limit constrains backfills] → orchestrator windows are
  daily; the connector fails fast with the limit named (Decision 3), so
  long backfills simply run as multiple windows.
- [Read-after-write lag: a change made right before extraction may not be
  visible yet] → same eventual-consistency trade-off as every polling
  connector; `overwrite_partition` makes the next window's rerun replace the
  partition idempotently.
- [Service-user permissions silently shape results] → 401/403 surface as
  actionable errors; documents that the token's audience determines which
  employees' changes appear.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint choice, `createdOn` time-zone handling, and boundary
filtering are settled above.
