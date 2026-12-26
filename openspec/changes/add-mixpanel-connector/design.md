# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
`postgres` connector establishes the house pattern — module-level frozen
`StreamSpec` constants in `schemas.py`, spec-driven projection,
constructor-over-environment config, deterministic ordering, contract
tests via `balt.testing.assert_connector_contract` — and the archived HTTP
SaaS connectors establish the stdlib `urllib` transport with an injectable
seam. Core dependencies are pyarrow and pydantic-settings, so HTTP and
JSONL parsing stay standard library.

Endpoint facts verified against Mixpanel's docs and official client
(2026-12-26):

- The Raw Event Export API is `GET https://data.mixpanel.com/api/2.0/export`
  with required `from_date`/`to_date` (`yyyy-mm-dd`, **inclusive**),
  optional `event` (JSON array of names), `where`, `limit` (maximum
  100,000), and `time_in_ms` (default `false` — timestamps in seconds;
  `true` returns milliseconds). The response is JSONL — one raw event
  object per line
  (developer.mixpanel.com/reference/raw-event-export;
  github.com/mixpanel/docs/blob/main/docs/export-methods.mdx).
- For projects created after 2023-01-01 the `from_date`/`to_date` range
  is interpreted in **UTC**; older projects use the current project time
  zone — same source.
- Auth is HTTP Basic; Mixpanel recommends **project service accounts**
  (username + secret shown once at creation) over the legacy project
  secret, and service-account requests must add `project_id` as a query
  parameter (github.com/mixpanel/docs export-methods; Mixpanel admin docs
  via the service-account research note
  github.com/mixpanel/mixpanel-headless/blob/main/specs/002-api-client/research.md).
- Regional hosts: `data.mixpanel.com` (US), `data-eu.mixpanel.com` (EU),
  `data-in.mixpanel.com` (India) — calling the wrong region returns errors
  or no data (Mixpanel data-residency docs, cited in the export-methods
  page).
- Raw exports are **not deduplicated**; downstream dedupe keys are event
  name, `distinct_id`, timestamp, and `$insert_id`; each event line
  carries `event`, `properties` (including `time`, `distinct_id`,
  `$insert_id`, and — when sessions are enabled — `$session_id`), and
  `mp_processing_time_ms` (Mixpanel export docs; official
  github.com/mixpanel/mixpanel-go `export.go` parses exactly this shape).

Alternatives considered: **JQL** (`POST /api/2.0/jql`) — rejected: Mixpanel
positions it as legacy in favor of the Query API, it requires writing
JavaScript per query, and aggregation inside `extract()` would violate the
raw-window contract; **Query API / funnels endpoints** — rejected: they
return aggregates, not raw events, and have their own auth/host surface;
the **mixpanel SDK** (`mixpanel-python`) — rejected per ADR 0003 (no
vendor SDKs; the transport seam tests need would be hidden); requesting
`limit=100000` — rejected: it silently truncates large days.

## Goals / Non-Goals

**Goals:**

- A `MixpanelConnector` with `name = "mixpanel"` exposing one
  fixed-schema `events` stream with exact half-open `[start, end)`
  selection on event time, deterministic order, and JSONL decoding using
  only the standard library.
- Tests green with HTTP fully mocked; service-account Basic auth and
  regional hosts configurable.

**Non-Goals:**

- JQL or any aggregation — raw events only; sessions appear as the
  nullable `session_id` column, not as a sessions stream.
- Deduplicating re-exported events (`insert_id` is carried for downstream
  reconciliation), or server-side `where`/`event` filtering (window
  slicing bounds the data).
- Profile/identity endpoints, cohorts, Data Lake exports, or
  `mp_processing_time_ms` ingestion-latency columns.
- Automatic retry/backoff on 429/5xx (the orchestrator retries; loads are
  idempotent via `overwrite_partition`).

## Decisions

1. **Package layout follows the house pattern**: a new
   `src/balt/connectors/mixpanel/` folder with `__init__.py`,
   `schemas.py` (one frozen module-level `StreamSpec` for `events`),
   `connector.py`, `README.md`, `CHANGELOG.md`. The contract gate
   discovers the class structurally.
2. **stdlib transport with an injectable seam** (`transport=` constructor
   argument, default `urllib.request`); the request is sent without an
   `Accept-Encoding` header so the body arrives as plain JSONL — no gzip
   handling needed. Alternative: request compressed responses — rejected:
   `urllib` does not auto-decompress, and the added code path buys nothing
   at daily-window sizes.
3. **Window → inclusive day range → exact client-side half-open trim on
   event time.** `extract()` derives `from_date` = UTC calendar date of
   `window.start` and `to_date` = UTC calendar date of `window.end`
   solely from `ExtractWindow` (never wall clock) — inclusive bounds
   over-fetch at most the two boundary days — with `time_in_ms=true` so
   `properties.time` is exact milliseconds. Every event is then re-checked
   against `start <= time < end` (ms epoch → tz-aware UTC) before it
   becomes a row, so date-range inclusivity and the project time zone of
   pre-2023 projects never leak into the contract. Alternative: derive the
   date range from `time_in_ms=false` second timestamps — rejected:
   seconds lose precision at sub-second window boundaries.
4. **Single request, no `limit`.** The `limit` parameter caps at 100,000
   events and would truncate; omitting it returns the full range as a
   JSONL stream (documented behavior; material assumption recorded here —
   the mocked tests assert only the request shape). Alternative: day-by-
   day slicing with a cursor — rejected: the endpoint has no cursor
   beyond `limit`, and truncation is worse than one streamed response.
5. **Two-phase extract: read fully, then validate, sort, emit.**
   `extract()` parses the body line by line — a line that is not a JSON
   object raises naming the parse failure **before any batch exists** —
   then validates declared top-level fields, then sorts and returns
   `pa.RecordBatch.from_pylist` slices of `_BATCH_ROWS = 10_000`.
6. **Projection rules.** Declared columns: `event` (event name), `time`
   (`timestamp[us, tz="UTC"]` from `properties.time`), `distinct_id`,
   `insert_id` (from `$insert_id`) — all documented as always present, so
   a missing one raises naming stream and field with zero batches;
   `session_id` (nullable string, from `properties.$session_id`,
   documented as optional — absent means NULL); `properties` — the raw
   properties bag re-serialized as compact JSON with sorted keys
   (canonical and byte-stable across runs, mirroring the kafka connector's
   JSON payload column); plus derived `event_date` (`date32` from `time`,
   the partition column). Undeclared properties (including all other
   `$`-specials) never widen the schema. Alternative: flatten every
   property into columns — rejected: event schemas are unbounded and would
   break the frozen-schema contract on the first custom property.
7. **Config: `MixpanelSettings` (`pydantic-settings`) + constructor
   override.** `username`/`secret`/`project_id`/`host` constructor
   arguments override `BALT_MIXPANEL_USERNAME`, `BALT_MIXPANEL_SECRET`,
   `BALT_MIXPANEL_PROJECT_ID`, and `BALT_MIXPANEL_HOST` (default
   `https://data.mixpanel.com`; EU/India projects set their regional
   host); missing required values raise naming the variable. The Basic
   header is `base64(username:secret)` and `project_id` is always sent as
   a query parameter (required for service accounts). The README documents
   that `username`/`secret` are the project service account's credentials.
8. **Errors preserve context.** 401/403 raise with status and Mixpanel's
   error body (bad credentials, no project access); 400 raises with the
   reported message (bad date format); 429 raises rather than retrying in
   place; 5xx raise with status; malformed JSONL raises describing the
   line. No partial batch from a failed response.
9. **Deterministic order.** Rows are sorted by
   `(time, insert_id, event, distinct_id)` — a total order under the
   documented uniqueness of `$insert_id` within a project (material
   assumption; ties fall back through the remaining keys), so an unchanged
   window yields byte-identical batches on rerun.
10. **Tests fake HTTP at the transport seam.** `tests/test_mixpanel_connector.py`
    injects a fake transport with sanitized JSONL fixtures and runs the
    five mandated cases through `assert_connector_contract`, plus extras
    for boundary trimming within a fetched day, malformed lines, drift
    (undeclared properties absent from output; missing `distinct_id`
    raises with zero batches), `$session_id` absent → NULL, compact-JSON
    `properties`, config precedence and env-var naming, and ordering. The
    contract gate registers a `_mixpanel_contract_case` factory in
    `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Risks / Trade-offs

- [Pre-2023 projects interpret date range in project time zone] → only
  the coarseness of the fetched day range is affected; the exact
  millisecond `[start, end)` client-side filter keeps the contract
  UTC-scoped either way (README documents the caveat).
- [Raw exports are not deduplicated] → reruns of an unchanged window
  return the same bytes (deterministic under the contract);
  reconciliation of genuinely re-ingested events happens downstream via
  `insert_id` (README).
- [Single response buffered in memory] → bounded by the window's day
  range and the orchestrator's window slicing; same trade-off as the
  other two-phase connectors. The 100,000 `limit` trap is avoided by
  never sending the parameter (Decision 4).
- [Omitting `limit` assumes unbounded streaming for the range] →
  recorded as a material assumption (Decision 4); if Mixpanel ever caps
  un-limited exports, the response shape change surfaces as a malformed-
  line or missing-field error, never silent truncation.
- [Regional host mismatch] → wrong-region calls error or return no data;
  `BALT_MIXPANEL_HOST` makes the region explicit and the README documents
  the three hosts.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, window mapping, auth, projection rules, and ordering are
settled above.
