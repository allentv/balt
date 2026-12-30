# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The
`postgres`/`buildkite`/`slack` exemplars establish the house pattern for
fixed-schema HTTP SaaS sources: module-level `StreamSpec` constants in
`schemas.py`, spec-driven projection, constructor-over-environment config
through a pydantic-settings `BaseSettings` class, stdlib `urllib` behind an
injectable `transport=` seam, deterministic ordering, and contract tests
via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings only; no HTTP library and no vendor SDK may
enter the core.

SendGrid API facts verified against official sources:

- **Messages (Email Activity)**: `GET https://api.sendgrid.com/v3/messages`
  takes exactly `query` (required, `query_type="query_content"`,
  URL-encoded) and `limit` (min 1, max 1000, default 10) — **no `offset`,
  no cursor, no `ORDER BY`** (https://www.twilio.com/docs/sendgrid/api-reference/email-activity/filter-all-messages;
  https://www.twilio.com/docs/sendgrid/for-developers/sending-email/getting-started-email-activity-api).
  Date slicing uses `last_event_time BETWEEN TIMESTAMP "YYYY-MM-DDTHH:MM:SS.sssZ"
  AND TIMESTAMP "…"` (BETWEEN is inclusive at both ends). Response objects
  carry `from_email`, `msg_id`, `subject`, `to_email`, `status`,
  `opens_count`, `clicks_count`, `last_event_time`. Error bodies are
  `{"errors": [{"message", "field", "help"}]}`.
- **Stats**: `GET /v3/stats` with `aggregated_by` (`day|week|month`),
  `start_date` (required, `YYYY-MM-DD`), `end_date` (optional, defaults to
  today); response is an array of `{date, stats: [{metrics: {...}}]}` with
  metrics including `requests`, `processed`, `delivered`, `opens`,
  `unique_opens`, `clicks`, `unique_clicks`, `bounces`, `blocks`,
  `deferred`, `invalid_emails`, `spam_reports`, `unsubscribes`
  (https://www.twilio.com/docs/sendgrid/api-reference/stats/retrieve-global-email-statistics).
- **Suppressions (bounces)**: `GET /v3/suppression/bounces` with
  `start_time`/`end_time` (Unix seconds, **inclusive** both ends, on
  record creation), `limit` (max 500), `offset`; response is an array of
  `{email, reason, status, created}`
  (https://www.twilio.com/docs/sendgrid/api-reference/bounces-api/retrieve-all-bounces).
- **Auth/regions**: `Authorization: Bearer <API_KEY>` on every request;
  US `https://api.sendgrid.com`, EU regional subaccounts
  `https://api.eu.sendgrid.com`; on-behalf-of headers exist for parent
  accounts (not used here) — same references.
- Category statistics are available for the previous 13 months only;
  the global stats endpoint is the one used here (same reference).

Alternatives considered: **`sendgrid-python` SDK** — rejected per ADR 0003:
four stdlib GETs need no SDK, so no extra. **Stats-only or
suppressions-only connector** — rejected: the assignment mandates the
Messages API, whose pagination gap is the interesting design problem.
**`/v3/messages` with only `limit=1000` and no slicing** — rejected: a
window matching more than `limit` messages would silently truncate with
no `has_more` flag, violating the window contract.

## Goals / Non-Goals

**Goals:**

- A `SendGridConnector` with `name = "sendgrid"` exposing fixed
  `messages`, `stats`, and `bounces` streams with exact half-open
  `[start, end)` selection, deterministic ascending order, and zero-batch
  schema-drift guarantees — including complete window coverage on the
  unpaginated Messages endpoint via time-slicing.
- Tests green with HTTP entirely faked at one transport seam.

**Non-Goals:**

- No sends, no template/contact/suppression management, no inbound-parse
  or Event Webhook data, no category stats or subuser fan-out
  (`on-behalf-of` unused).
- No `aggregated_by=week|month` (day is the only grain with 1:1 row-to-date
  mapping), no Marketing Campaigns endpoints.
- No shared base class or helpers with any other connector — the protocol
  is structural (postgres/redshift precedent).

## Decisions

1. **Package layout follows the postgres house pattern**: new
   `src/balt/connectors/sendgrid/` with `__init__.py` (connector +
   `StreamSpec` re-exports), `schemas.py` (fixed module-level schemas),
   `connector.py` (settings, transport, slicing, pagination, projection,
   ordering, errors), `README.md`, `CHANGELOG.md`. Fixed-schema camp: all
   three streams are platform-defined records.
2. **Window mapping — messages, with recursive time-slicing.** The query
   is `last_event_time BETWEEN TIMESTAMP "<qs>" AND TIMESTAMP "<qe>"`
   over a millisecond-truncated sub-range `[qs, qe]` derived from the
   window, with `limit=1000`. Extraction descends recursively:
   - fetch the sub-range; keep rows only where `qs <= t < qe` for the
     left half-open pass described below;
   - if fewer than `limit` rows return, this is a **leaf**: apply the
     caller's half-open filter for this sub-range (`lo <= t < hi` for the
     top call, tightened at each descent), and emit;
   - if exactly `limit` rows return, split at
     `mid = qs + (qe - qs) // 2` (integer milliseconds) and descend into
     `[qs, mid)` (query `BETWEEN qs AND mid`, keep `qs <= t < mid`) and
     `[mid, qe]` (query `BETWEEN mid AND qe`, keep `mid <= t <= qe`, then
     the caller's upper bound). The halves share the boundary instant
     `mid` with the left exclusive, so **no gap and no duplicate**;
   - if a full page arrives and the range no longer splits (`mid == qs`
     or `mid == qe`, i.e. a single millisecond), raise an error naming
     the stream and the sub-range with zero batches (spec requirement) —
     >1000 messages in one millisecond is pathological, not truncatable.
   The top-level call then applies the exact window filter
   `start <= last_event_time < end`. Recursion depth is
   `O(log(range_ms))` and pages queried are `O(full_pages * log(range))`.
3. **Window mapping — stats.** Request `aggregated_by=day`,
   `start_date=<UTC date of window.start>`, `end_date=<UTC date of
   window.end>`. A row's window timestamp is its `date` at 00:00 UTC, and
   the row is kept iff that instant is in `[start, end)` — day-aligned
   windows (the orchestrator norm) map 1:1 to rows; a sub-day window keeps
   only a row whose midnight falls inside it, and an arbitrary partial
   window keeps exactly the midnights it contains. Rows are sorted by
   `date`. Metrics flatten from `stats[0]` (day aggregation yields one
   stats entry — assumption A2).
4. **Window mapping — bounces.** `start_time=<floor(start) s>`,
   `end_time=<ceil(end) s>` (inclusive server bounds, padded to cover the
   window), `limit=500`, `offset += 500` until a short page; each row's
   `created` is re-checked client-side against `[start, end)` so the
   inclusive bounds cannot widen the window.
5. **Two-phase extract: fetch, validate, then emit.** Phase 1 resolves
   settings, runs the per-stream fetch above, and keeps only in-window
   rows; phase 2 validates that every declared column is present across
   the window's rows (absent → `ValueError` naming stream and column with
   **zero batches**; a declared `stats` metric missing from a `metrics`
   object counts as a missing column; present-but-`null` emits NULL);
   phase 3 sorts per Decision 6 and slices `pa.RecordBatch.from_pylist`
   at `_BATCH_ROWS = 10_000`. Nothing is emitted before validation, so a
   failure at any depth of the slice tree emits zero batches.
6. **Projection, types, and ordering.** `messages` → `msg_id`,
   `from_email`, `to_email`, `subject`, `status`, `opens_count`,
   `clicks_count`, `last_event_time` (ISO → tz-aware UTC µs), derived
   `event_date`; ordered by `(last_event_time, msg_id)`. `stats` → `date`
   (date32) plus the declared metric columns (`requests`, `processed`,
   `delivered`, `opens`, `unique_opens`, `clicks`, `unique_clicks`,
   `bounces`, `blocks`, `deferred`, `invalid_emails`, `spam_reports`,
   `unsubscribes`; int64), `partition_by=("date",)`; ordered by `date`.
   `bounces` → `email`, `reason`, `status`, `created` (Unix s → tz-aware
   UTC µs), derived `event_date`; ordered by `(created, email)`.
   Undeclared response fields (`template_id`, `asm_group_id`, `categories`,
   `errors[]`, …) are never read.
7. **Config and errors.** `SendGridSettings(BaseSettings)` exposes
   `api_key` ↔ `BALT_SENDGRID_API_KEY` and `base_url` ↔
   `BALT_SENDGRID_BASE_URL` (default `https://api.sendgrid.com`); a
   constructor argument overrides the environment; a missing key raises
   naming the variable. Every request carries
   `Authorization: Bearer <key>`; the key never appears in URLs.
   Non-2xx responses raise `SendGridAPIError` carrying status, endpoint,
   and the `errors[]` body snippet — a `403` on `/v3/messages` (Email
   Activity feature not enabled, spec requirement) therefore surfaces
   naming the endpoint; `urllib.error.URLError` becomes a chained
   `ConnectionError("sendgrid connection failed: …")` preserving the
   original. `pyproject.toml` is untouched: no extra, no new dependency.
8. **Ordering is a total order from the source** (Decision 6), so page
   arrival order and the *shape of the time-slice tree* never leak:
   different split points across runs yield the same batches for an
   unchanged account (each in-window record belongs to exactly one leaf).
9. **Independent duplicate, by house precedent.** No cross-imports with
   other connector packages; window semantics come from
   `src/balt/contracts.py` unchanged.
10. **Tests fake the transport at one seam.** `transport=` receives
    `(url, headers)` and returns the raw body; the fake records URLs and
    headers (asserting the Bearer header present, key absent from URLs,
    query bounds derived from the window). The five mandated cases run
    through `assert_connector_contract`; extras cover time-slicing
    completeness (a fixture whose window needs 3 splits, asserting every
    in-window record exactly once), the single-millisecond overflow error,
    inclusive `BETWEEN`/`start_time` boundary keep/drop, offset paging to
    a short page, stats date-window mapping and metric flattening,
    deterministic ordering under shuffled pages, declared-missing-field
    (including missing metric) zero-batch drift, extra-field drop, config
    precedence and variable naming, and batching at `_BATCH_ROWS = 2`. A
    contract-case module joins `tests/contract_cases/sendgrid.py` in
    `tests/test_connector_contract_gate.py`.

## Assumptions

- **A1**: `last_event_time` timestamps are millisecond-granularity and
  formatted as `YYYY-MM-DDTHH:MM:SS.sssZ` in queries (the documented
  encoding); the slice arithmetic works on integer milliseconds.
- **A2**: with `aggregated_by=day` each response element has exactly one
  `stats` entry and `date` is `YYYY-MM-DD` (UTC); every declared metric
  key is present in `metrics` — if not, the declared-missing-field
  zero-batch error fires rather than null-filling.
- **A3**: `/v3/messages` response objects carry `msg_id` and
  `last_event_time` as documented; a shape change surfaces as the
  declared-missing-field zero-batch error.
- **A4**: the account has the Email Activity feature enabled (it is an
  add-on); without it `/v3/messages` returns 403 and the connector raises
  the actionable error instead of degrading to another stream.
- **A5**: no official Python SDK is required; stdlib HTTP satisfies ADR
  0003 without an optional extra.

## Risks / Trade-offs

- **Time-slicing cost**: a dense window costs ~2× the pages of a naive
  (truncating) fetch times the split depth — bounded by window size and
  `limit`; correctness on an unpaginated endpoint is worth it.
- **Millisecond-collision overflow** (>1000 messages sharing one
  `last_event_time`) raises rather than truncating — deliberately loud;
  callers can narrow the window or raise `limit`.
- **Stats day-grain semantics**: sub-day windows only see rows whose UTC
  midnight falls inside them; partial-day stats cannot exist at the API,
  so this is the honest mapping (README documents day-aligned windows).
- **`BETWEEN` is inclusive at both ends** — handled client-side per leaf
  (Decision 2); if SendGrid ever changed the operator's semantics, the
  half-open filter still enforces the contract.
- **13-month category retention / Email Activity retention plans** — a
  window older than account retention legitimately extracts zero rows
  (valid empty stream; documented in the README).
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory and archives the change. Follow-ups: spam-report
and unsubscribe suppression streams, category stats, and subuser
(`on-behalf-of`) fan-out are separate changes.
