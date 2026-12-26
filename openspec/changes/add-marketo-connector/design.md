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

Endpoint facts verified against Adobe's docs (2026-12-26):

- The **Bulk Activity Extract** API is a four-step job lifecycle: `POST
  /bulk/v1/activities/export/create.json` (body requires a `filter` object
  holding exactly one `createdAt` `DateRange` of `startAt`/`endAt` ISO-8601
  values **without milliseconds**, **31 days or fewer**; default columns are
  `marketoGUID`, `leadId`, `activityDate`, `activityTypeId`, `campaignId`,
  `primaryAttributeValueId`, `primaryAttributeValue`, `attributes`),
  `POST /bulk/v1/activities/export/{exportId}/enqueue.json` (a `Created` job
  never runs without this call), `GET .../status.json`, and `GET
  .../file.json` — https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-activity-extract
- The **Bulk Lead Extract** API mirrors the lifecycle at
  `/bulk/v1/leads/export/...`; `fields` is required, each job accepts
  **exactly one** filter type (`createdAt`, `updatedAt`, `status`,
  `smartListName`, `smartListId`), the date ranges share the 31-day limit,
  and `updatedAt`/smart-list filters are not enabled on every subscription
  (error `1035, Unsupported filter type for target subscription`) —
  https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-lead-extract
- Jobs move `Created → Queued → Processing → Completed | Failed | Canceled`;
  the shared queue holds at most **10 jobs** with at most **2 processing**
  (over-enqueue → error `1029, Too many jobs in queue`); status **updates at
  most once every 60 seconds** so polling more often gains nothing; export
  files are retained 10 days and job status 30 days; downloads support the
  `Range` header; the file endpoint returns a **plaintext 404** for an
  incomplete or unknown job (not the usual JSON error envelope); auth is
  `Authorization: Bearer <access_token>` with `access_token` query-parameter
  auth removed 2026-08-31 —
  https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-extract
- Access tokens come from the identity endpoint
  `https://<munchkin-id>.mktorest.com/identity/oauth/token` with the OAuth
  2.0 client-credentials grant (24-hour tokens) —
  https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/authentication
- The full endpoint list (paths, required permissions, request/response
  shapes) is the endpoint reference —
  https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/endpoint-reference

## Goals / Non-Goals

**Goals:**

- Two fixed-schema streams (`activities`, `leads`) with exact half-open
  `[start, end)` record selection derived solely from `ExtractWindow`,
  deterministic ascending order, and complete coverage of windows of any
  width through sequential sub-window jobs.
- A faithful, testable implementation of the asynchronous job lifecycle
  (create → enqueue → poll → download) that fails loudly instead of
  emitting partial data.
- Contract tests green with HTTP fully mocked and no real sleeping.

**Non-Goals:**

- Token acquisition (the client-credentials exchange), token refresh, and
  instance/munchkin discovery — tokens and base URL are supplied
  externally, per the salesforce/hubspot precedent.
- Other Marketo objects (program members, custom objects, campaigns) and
  non-activity/lead REST endpoints; each future stream is its own schema
  change.
- Activity-type filtering (`activityTypeIds`), smart-list filters, custom
  column headers, `Range`-based resumable downloads, automatic retry on
  queue-full/rate-limit errors, and webhook (Bulk) streaming.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   create/enqueue/status/file responses and record every request).
   Alternatives: `requests`/`httpx` — rejected (the core dependency rule
   allows no HTTP libraries); a Marketo SDK — rejected (none is needed, so
   ADR 0003's optional-extra mechanism stays unused); monkeypatching urllib
   — rejected (brittle).
2. **Two fixed module-level `StreamSpec`s in `schemas.py` (postgres camp),
   not caller-declared bindings.** Marketo's export columns are documented,
   stable, and identical across instances, so the schema-as-code house rule
   applies: `activities` (activity fields plus derived `event_date` from
   `activityDate`) and `leads` (`id`, `email`, `firstName`, `lastName`,
   `createdAt`, `updatedAt` plus derived `event_date` from the configured
   date field), both `partition_by=("event_date",)` with the default
   `overwrite_partition` write mode, tz="UTC" on every timestamp, and a
   non-empty primary key (`marketoGUID`; `id`). Alternatives:
   caller-declared bindings (neo4j/kafka camp) — rejected: Kafka topics
   carry whatever producers wrote, Marketo does not; a binding map would
   push a fixed schema onto the caller. One stream only — rejected: the
   assignment and the API cover both activity and lead history, and they
   have genuinely different shapes.
3. **Window → server filter.** `activities` is bound with the required
   `filter.createdAt` DateRange; `leads` with one allowed date filter
   chosen by a constructor `date_field` argument restricted to the
   allowlist `updatedAt` (default — the usual incremental key) and
   `createdAt`. `start` is floored and `end` is ceiled to whole seconds and
   formatted ISO-8601 without milliseconds (the documented literal
   precision), so the server can only over-select; each record's parsed
   timestamp is then re-checked against exact `[start, end)` during batch
   construction (salesforce Decision 3). Alternative: trust the server
   range — rejected: second-precision literals and unknown range
   inclusivity would emit out-of-window records.
4. **31-day limit handled by sequential sub-window jobs.** A window wider
   than 31 days is split at second-precision instants into consecutive
   sub-windows of at most 31 days covering `[start, end)` with no gaps, and
   each sub-window's job runs to `Completed` before the next starts — one
   job in flight at a time keeps the connector inside the 10-job queue /
   2-processing limits without contention handling. Because the server's
   range inclusivity at a shared boundary is not specified, records
   returned by more than one sub-window are deduplicated by primary key
   (first occurrence wins) before the exact window filter. Alternatives:
   one job per UTC day — rejected (up to 31× the job overhead for a normal
   month window); the asynchronous Export API for leads beyond 100k rows —
   rejected for now (different lifecycle; recorded as a follow-up, not this
   change).
5. **Job lifecycle as an explicit state machine with an injectable
   `sleep=`.** `extract()` is a plain function: phase 1 splits the window
   and, per sub-window, POSTs `create.json`, POSTs `enqueue.json` (never
   skipped), then polls `status.json` every `_POLL_INTERVAL_SECONDS = 60`
   (the documented status-update cadence) until `Completed`, `Failed`
   (raise naming the export id), or `_JOB_TIMEOUT_SECONDS = 3600`
   (raise naming the export id), and finally GETs `file.json` into memory;
   `sleep` is a constructor seam defaulting to `time.sleep` so tests run
   instantly. Phase 2 parses/validates/filters/sorts (Decision 6–7). Phase 3
   returns the batch iterator. Every failure in phases 1–2 raises with zero
   batches; sub-window jobs are only enqueued when reached, so an early
   failure cannot leave later jobs queued. A failed job is never re-enqueued
   automatically (retry policy belongs to the orchestrator).
6. **CSV parsed with pyarrow's native reader against the declared
   columns.** The downloaded bytes are parsed with `pa.csv.read_csv` using
   `ConvertOptions`: explicit per-column types matching `spec.schema`,
   only the declared columns selected, and Marketo's literal `null`
   treated as a NULL value while a quoted `"null"` stays a string. The file
   header is validated against the declared columns first: a declared
   column missing from the header raises naming stream/column with zero
   batches (the schema-drift guarantee), undeclared file columns are
   dropped by the selection and never widen the schema, and a malformed
   file raises a parse error before any batch. A file with no data rows
   (header-only or zero bytes) is a zero-row result, not drift. Alternative:
   stdlib `csv` + `from_pylist` — rejected (hand-rolled type coercion and
   Python-dict buffering; the house rule is to parse large dumps natively).
   Requesting exactly the fields the declared columns need keeps the wire
   payload aligned with the schema; `columnHeaderNames` is left unset so
   headers are the documented field API names.
7. **Deterministic order, then batch.** Rows are sorted by
   `(window date field, primary key)` ascending — `activityDate` +
   `marketoGUID` for `activities`, the configured date field + `id` for
   `leads` — using Arrow `sort_indices` (the export file has no guaranteed
   order), and sliced into `pa.RecordBatch` objects of `_BATCH_ROWS = 10_000`
   (postgres) whose schema is exactly `spec.schema`. The window's rows are
   materialized in Arrow (not Python dicts), giving byte-identical reruns
   on an unchanged source — the idempotency contract — while the memory
   footprint stays native and bounded by the orchestrator's window slicing.
8. **Auth and config: `MarketoSettings` + constructor override, token from
   outside.** Constructor `base_url`/`access_token` →
   `BALT_MARKETO_BASE_URL` (the instance identity host, e.g.
   `https://<munchkin-id>.mktorest.com`) / `BALT_MARKETO_ACCESS_TOKEN` →
   missing value raises naming the variable. Every request sends
   `Authorization: Bearer <token>`; the base URL is never hardcoded (each
   instance has its own munchkin host). Alternative: fetching a token
   inside the connector from client credentials — rejected: the house
   pattern (salesforce Decision 7, hubspot Decision 8) keeps OAuth
   acquisition and refresh with the orchestrator; the README documents the
   identity-endpoint exchange.
9. **Package layout.** `src/balt/connectors/marketo/` keeps `__init__.py`
   import-only (re-exports `MarketoConnector` and the `StreamSpec`s);
   `schemas.py` holds the two fixed stream specs; `connector.py` holds
   transport, settings, window splitting, the job state machine, CSV
   parsing, drift validation, ordering, and error translation; `README.md`
   documents endpoints, auth, environment variables, streams, the job
   lifecycle, and a usage example; `CHANGELOG.md` tracks revisions. The
   contract gate discovers `MarketoConnector` structurally.
10. **Tests fake the transport at one seam.** `tests/test_marketo_connector.py`
    injects a fake transport implementing the four endpoints (recording
    method/URL/body per call, returning sanitized fixtures; status answers
    `Completed` immediately, or `Failed`/never-completes for failure cases)
    plus a no-op `sleep`. The five mandated cases run through
    `assert_connector_contract`; extras assert the exact lifecycle call
    order (`create` before `enqueue` before `status` before `file`), the
    31-day split (a 65-day window → sub-window jobs covering the range,
    each filter ≤31 days), boundary dedupe, exact half-open filtering,
    drift (added file column leaves the stream unchanged; declared column
    missing raises with zero batches), config precedence and env-var
    naming, failed/timeout jobs raising with zero batches, unknown-stream
    listing, and batching at `_BATCH_ROWS = 2`. The contract gate registers
    a `_marketo_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, injecting the same fake.

## Risks / Trade-offs

- [Full-window materialization in Arrow memory before the first batch]
  → required for the deterministic sort and the zero-batch guarantees; the
  same trade-off valkey/kafka/hubspot accept, bounded by the orchestrator's
  window slicing.
- [Job queue contention: another process fills the 10-job queue] → jobs run
  one at a time and error `1029` surfaces as an actionable failure rather
  than silent loss; no auto-retry (orchestrator's call).
- [`updatedAt` filter unavailable on some subscriptions (error 1035)] →
  surfaced with the error code; the documented `date_field="createdAt"`
  fallback needs no subscription change.
- [Sub-window boundary overlap under unspecified DateRange inclusivity] →
  primary-key dedupe plus the exact client-side `[start, end)` filter make
  duplicates impossible while gap-free splits prevent loss.
- [Polling cadence vs. wall time: a large export occupies `extract()` for
  minutes] → bounded by `_JOB_TIMEOUT_SECONDS`, which raises naming the
  export id instead of hanging; the orchestrator's task timeout is the
  outer backstop.
- [Leads updated mid-extract can move out of the window while paging] → a
  single extract pass plus rerun idempotency bound the impact;
  `overwrite_partition` reconciles overlapping windows downstream.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to
  UTC days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.
Archive after implementation so `openspec/specs/connectors/marketo/`
receives the delta.

## Open Questions

None — endpoints, job lifecycle, window binding, sub-window splitting, and
config shape are settled above.
