# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
`postgres` connector establishes the house pattern — module-level frozen
`StreamSpec` constants in `schemas.py`, spec-driven projection,
constructor-over-environment config, deterministic ordering, contract
tests via `balt.testing.assert_connector_contract` — and the archived HTTP
SaaS connectors establish the stdlib `urllib` transport with an injectable
seam. Core dependencies are pyarrow and pydantic-settings, so HTTP, ZIP,
and gzip decoding all come from the standard library.

Endpoint facts verified against Amplitude's docs (2026-12-26):

- The Export API is `GET https://amplitude.com/api/2/export` with required
  `start` and `end` parameters formatted `YYYYMMDDTHH` (hour granularity),
  **both inclusive** and interpreted in **UTC**; the range is selected by
  `server_upload_time`, not `event_time`; the maximum span is 365 days;
  the response is a ZIP archive containing gzip-compressed files with one
  JSON event per line; HTTP 404 means no export files exist for that range
  (amplitude.com/docs/apis/analytics/export).
- Auth for the Export API is HTTP Basic with the project's **API key as
  username and secret key as password** — the ingestion APIs need no
  secret, the Export API does (amplitude.com/docs/apis/authentication).
- Rate limits: 4 concurrent requests, 360 requests per hour; status codes
  400 (bad range or export too large), 401/403 (auth), 404 (no data),
  429 (rate/concurrency), 504 (export timeout); export data becomes
  available roughly two hours after upload (same export docs).
- EU-residency projects use `https://analytics.eu.amplitude.com` with the
  same path (same docs).
- Event record fields verified from the official schema description and
  community references: `event_type`, `event_time` (UTC ISO-8601),
  `server_upload_time` (UTC ISO-8601), `user_id` (present only when the
  sender set one), `device_id`, `session_id` (long millisecond id or the
  `-1` placeholder), `event_properties`, `user_properties`, `platform`,
  `library`, `app`, `$insert_id`, and `uuid`
  (postman.com/amplitude-dev-docs/amplitude-developers/request/4v2djcu/get-export;
  amplitude.com/docs/apis/analytics/export).

Alternatives considered: **Amplitude's HTTP API v2 / Batch endpoints** —
rejected: they are *ingestion* endpoints (events flow in, not out);
the **Amplitude SDKs** — rejected per ADR 0003 (no client SDKs in a
connector; the transport seam tests need would be hidden); the **S3/Athena
export destination** — rejected: it moves credentials into cloud IAM
territory outside the dependency budget; **JQL/cohort/user-activity
endpoints** — rejected: different data model, no raw events.

## Goals / Non-Goals

**Goals:**

- An `AmplitudeConnector` with `name = "amplitude"` exposing one
  fixed-schema `events` stream with exact half-open `[start, end)` selection
  on `server_upload_time`, deterministic order, and complete ZIP/JSONL
  decoding using only the standard library.
- Tests green with the transport faked (a ZIP built in memory; no network).

**Non-Goals:**

- Sessionization, funnels, retention, cohort, or user-level exports —
  raw events only; sessions appear as the `session_id` column on events.
- Deduplicating re-uploaded events (Amplitude documents exports as
  non-deduplicated; `insert_id`/`uuid` are carried for downstream
  reconciliation).
- Amplitude's Amazon S3 export destination, EU-specific credentials, or
  the `where`/`event` server-side filters (window slicing bounds the data).
- Automatic retry/backoff on 429/5xx (the orchestrator retries the window
  idempotently via `overwrite_partition`).

## Decisions

1. **Package layout follows the house pattern**: a new
   `src/balt/connectors/amplitude/` folder with `__init__.py`,
   `schemas.py` (one frozen module-level `StreamSpec` for `events`),
   `connector.py`, `README.md`, `CHANGELOG.md`. The contract gate
   discovers the class structurally.
2. **stdlib transport with an injectable seam** (`transport=` constructor
   argument, default `urllib.request`), plus stdlib `zipfile`, `gzip`, and
   `json` for the archive payload. Alternatives: `requests` (breaks the
   core dependency rule), `python-snappy`/`ijson` (unnecessary — ZIP,
   gzip, and line-split JSON are stdlib).
3. **Window → inclusive hour slices → exact client-side half-open trim on
   `server_upload_time`.** The Export API can only select by upload time
   in whole inclusive UTC hours, so `extract()` derives
   `start= floor(window.start)` through `end = ceil(window.end) - 1h`
   (`YYYYMMDDTHH`), consecutive slices from `ExtractWindow` only (never
   wall clock), then applies the exact `start <= server_upload_time < end`
   filter to every event before it becomes a row. **Material assumption,
   recorded deliberately:** the window's timestamp is
   `server_upload_time` — the API's selection key — because it is the only
   key the endpoint can filter on; `event_time` (when the event actually
   happened) is carried as a column and MAY lie outside the window. This
   trades event-time alignment for completeness: every event uploaded in
   the window is guaranteed retrievable, where an event-time window could
   never guarantee late-uploaded events. Alternative: filter client-side
   on `event_time` — rejected: events uploaded after `window.end` fall
   outside every requested slice and would be silently, permanently missed.
4. **Hour-slice loop with 404 = empty.** One request per hour keeps each
   request small; a 404 response for a slice means no export files exist
   for it (empty hour, or not yet built — see Risks) and the loop
   continues. The total window span is validated against the documented
   365-day maximum with an actionable error before any request. Requests
   run sequentially (the 4-concurrent limit is never approached).
5. **Two-phase extract: fetch-and-decode fully, then validate, sort,
   emit.** `extract()` is a plain function: phase 1 walks the slices,
   validates each 200 body as a ZIP archive (`zipfile`), skips directory
   entries, parses every `.gz` member line by line as one JSON event, and
   raises on a malformed archive, gzip member, or JSON line **before any
   batch exists**; phase 2 validates declared fields per the rules below;
   phase 3 sorts and returns `pa.RecordBatch.from_pylist` slices of
   `_BATCH_ROWS = 10_000`. Nothing is yielded before phases 1–2 finish, so
   failures always surface with zero batches.
6. **Projection rules: documented-optional → NULL, documented-present →
   raise.** Declared columns: `event_time`, `server_upload_time`
   (`timestamp[us, tz="UTC"]` parsed from ISO-8601), `event_name` (from
   `event_type`), `user_id`, `device_id`, `uuid` (nullable — Amplitude
   documents `user_id` as present only when sent, `device_id` for
   anonymous, `uuid` as identity bookkeeping), `session_id` (nullable
   int64; the `-1` placeholder maps to NULL), `platform`, and
   `event_properties`/`user_properties` rendered as compact JSON with
   sorted keys (canonical, byte-stable across runs), plus `insert_id`
   (from `$insert_id`) and derived `event_date` (`date32` from
   `server_upload_time`, the partition column). A field Amplitude
   documents as always present but that an event lacks raises naming
   stream and field with zero batches; undeclared event keys are ignored
   and never widen the schema. Alternative: treat every absent key as NULL
   — rejected: it would silently null-fill and mask real schema drift.
7. **Config: `AmplitudeSettings` (`pydantic-settings`) + constructor
   override.** `api_key`/`secret_key`/`host` constructor arguments override
   `BALT_AMPLITUDE_API_KEY`/`BALT_AMPLITUDE_SECRET_KEY`/
   `BALT_AMPLITUDE_HOST` (default `https://amplitude.com`; EU projects set
   `https://analytics.eu.amplitude.com`); missing required values raise
   naming the variable. The Basic header is built from
   `base64(api_key:secret_key)`; neither value is ever logged.
8. **Errors preserve context.** 401/403 raise with status and response
   detail (bad or blocked credentials); 400 raises with the documented
   causes (invalid range, oversized export); 429 raises rather than
   retrying in place (orchestrator owns retries — same policy as the other
   HTTP connectors); 5xx/504 raise with status; non-ZIP or corrupt bodies
   raise describing the payload failure. No partial batch from a failed
   response.
9. **Deterministic order.** Rows are sorted by
   `(server_upload_time, event_time, event_name, insert_id, uuid)` with
   absent optional keys treated as the empty string — a total order
   derived from the source itself, so an unchanged window yields
   byte-identical batches on rerun (reconciliation on change happens
   downstream via `overwrite_partition`).
10. **Tests fake HTTP at one seam.** `tests/test_amplitude_connector.py`
    injects a fake transport serving an in-memory ZIP of gzipped JSONL
    fixtures and runs the five mandated cases through
    `assert_connector_contract`, plus extras for sub-hour boundary
    trimming, 404-as-empty, multi-file archives, corrupt payloads,
    documented-optional NULLs, `-1` session mapping, config precedence and
    env-var naming, and ordering. The contract gate registers an
    `_amplitude_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`.

## Risks / Trade-offs

- [Window on upload time, not event time] → deliberate (Decision 3):
  `event_time` is carried as a column and README documents that event-time
  slicing is unavailable from this endpoint; consumers slice downstream.
- [~2-hour export build delay] → a slice for a very recent hour can 404
  although events exist; treated as empty per spec, and a later rerun of
  the same window finds the data. README documents the delay.
- [Events uploaded late but occurring long before the window] → they land
  in the slice of their upload hour, which the window may exclude; same
  class of caveat as every upload-time-keyed replication (recorded as the
  core trade-off of Decision 3).
- [Single hour > export size limit (HTTP 400)] → fails fast with the
  status and detail; the documented remedy (S3 export) is outside scope.
- [Archive fully buffered in memory] → bounded by hourly slices (the
  endpoint's own unit of export) and the orchestrator's window slicing;
  accepted, matching the house two-phase validate-then-emit pattern.
- [Rate limit 360 requests/hour vs one request per hour-slice] → a
  365-day window is ≤ 8,760 requests worst case; README recommends
  day-scale windows; 429 raises for the orchestrator to schedule retries.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, hour-slice window mapping, auth, projection rules, and
ordering are settled above.
