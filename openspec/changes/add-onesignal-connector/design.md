# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: module-level fixed `StreamSpec`
constants in `schemas.py`, spec-driven projection, constructor-over-
environment config via `pydantic-settings`, deterministic ordering, and
contract tests via `balt.testing.assert_connector_contract`. HTTP comes
from the standard library (gzip/`csv` included) with an injectable
transport seam (the archived `facebook_ads` change is the precedent). Core
dependencies stay pyarrow + pydantic-settings; OneSignal needs no extra.

API facts verified against OneSignal's docs (2026-12-26):

- **Export subscriptions CSV**: `POST https://api.onesignal.com/players/csv_export?app_id=...`,
  `Authorization: Key <app REST API key>`, JSON body (all filters optional;
  without a segment the export contains every subscription, subscribed and
  unsubscribed alike). The response carries `csv_file_url`; the gzip file
  404s with an XML `NoSuchKey` error while still generating (~2,000
  records/sec), is available for 3 days after generation, and **only one
  export may run per account** — a concurrent request returns `400 User
  already running another CSV export...`; exports disabled by plan limits
  return `403`. Default CSV columns include `id`, `identifier`,
  `session_count`, `language`, `device_type`, `device_os`, `device_model`,
  `tags`, `last_active`, `created_at`, `invalid_identifier`
  (documentation.onesignal.com/reference/csv-export).
- **View messages**: `GET https://api.onesignal.com/notifications?app_id=...`,
  `Authorization: Key <key>` (OpenAPI: "Your App API key with prefix `Key `").
  `limit` max/default 50; with `time_offset` the sort flips to **ascending
  by `send_after`**, the cursor may be an ISO 8601 timestamp (initial seed)
  or the opaque Base64 `next_time_offset` (subsequent pages), "**time_offset
  excludes messages that match the exact timestamp to avoid duplicates**",
  `time_offset` cannot be combined with `offset`, and an empty
  `notifications` array signals the end. API-sent messages are retained
  **30 days**; dashboard-sent messages for the app's lifetime;
  Journey-sent messages are never returned
  (documentation.onesignal.com/reference/view-messages).
- The legacy `GET /players` view is documented as **deprecated**
  ("Retrieve up to 80,000 player records... This is a Legacy API"), accepts
  only `app_id`/`limit`(≤300)/`offset`, sorts by `id`, and offers **no
  created_at or updated_at filter**
  (documentation.onesignal.com/reference/view-devices).

## Goals / Non-Goals

**Goals:**

- A `OnesignalConnector` with `name = "onesignal"` exposing two
  fixed-schema streams with exact half-open window semantics derived only
  from `ExtractWindow`, deterministic order, and zero-batch failure
  guarantees.
- The async CSV-export lifecycle for `devices` (submit → poll → download →
  parse) and time-cursor pagination for `notifications`, each precisely
  window-mapped.
- Tests green with HTTP, the export job, and the file download fully
  mocked (no network, no sleeping).

**Non-Goals:**

- Creating/updating devices or messages, tags, segments, or players';
  the Users/CRM API and Event Streams (a different, push-based product —
  the README points ETL users at this connector instead).
- Filtering the export server-side (`subscription_filters` requires a
  segment and only filters `last_active`, which mutates — wrong window
  key).
- Standard `offset` pagination for notifications (descending `queued_at`
  cannot express a window), rate-limit retry/backoff (the orchestrator
  retries; loads are idempotent via `overwrite_partition`), and a shared
  base class with any other connector — the protocol is structural
  (Decision 6).

## Decisions

1. **Package layout follows the postgres house pattern**: a new
   `src/balt/connectors/onesignal/` folder with `__init__.py`
   re-exporting `OnesignalConnector` and the declared `StreamSpec`s,
   `schemas.py` holding the two module-level fixed schemas, `connector.py`
   holding transport, the export lifecycle, cursor pagination, projection,
   ordering, and error handling, plus `README.md` and `CHANGELOG.md`.
2. **`devices` comes from the async CSV export, not the legacy `/players`
   view.** The export endpoint is the current bulk path, its default CSV
   columns include the window key `created_at`, and it has no documented
   row cap; the legacy view is deprecated, capped at 80,000 records, and
   cannot filter by time at all (Context). Lifecycle inside `extract()`:
   `POST /players/csv_export?app_id=...` with an empty JSON body →
   receive `csv_file_url` → poll that URL while it answers 404
   (`NoSuchKey`, still generating; poll interval paced by wall-clock
   sleeps, which never touch window bounds) → download the gzip CSV →
   parse with `csv.DictReader` keyed by the header row. `400` (another
   export running) and `403` (exports disabled) raise errors naming the
   condition verbatim. Declared columns (a subset of the documented
   defaults): `id` (non-null), `identifier` (nullable — push token/email/
   phone depending on type), `device_type` (int32), `device_model`,
   `device_os`, `language`, `session_count` (int64), `playtime` (int64),
   `last_active`, `created_at` (tz-aware UTC), `tags` (string — the CSV's
   JSON-encoded tag map, carried as declared), `invalid_identifier`
   (bool: `t`/`f`), plus derived `event_date` (date32 from `created_at`)
   as `partition_by=("event_date",)` with default
   `write_mode="overwrite_partition"`. **Material assumption:** the CSV's
   `created_at`/`last_active` cells are Unix epoch seconds (the value the
   player API documents); task 3.x pins the parse against a fixture.
3. **`devices` windowing: client-side exact half-open on `created_at`.**
   The export has no created_at filter (only `last_active` filters exist,
   and `last_active` mutates on every session — windowing on it would let
   rows retroactively leave old windows, breaking idempotent reruns).
   `created_at` is immutable, so `start <= created_at < end` is stable
   across reruns. Bounds derive only from `ExtractWindow`.
4. **`notifications` windowing: `time_offset` cursor seeded from the
   window.** `extract()` seeds `time_offset` with `window.start` minus one
   millisecond rendered as ISO 8601 (`....SSS Z`), because the API
   documents that `time_offset` **excludes** messages matching the seed
   timestamp exactly — seeding at `start` itself would drop a message
   whose `send_after` equals `window.start`, violating half-open
   inclusion; seeding 1 ms earlier re-includes it, and any message in the
   1-ms gap is re-checked client-side. Pages are followed via the opaque
   `next_time_offset` (passed through verbatim, never decoded), which the
   API serves in ascending `send_after` order; extraction stops at the
   first empty page or at the first message with
   `send_after >= window.end` (later pages only grow), and every kept row
   is re-checked against `start <= send_after < end`. A message without
   `send_after` raises naming its id before any batch. Declared columns:
   `id` (non-null UUID), `name` (nullable), `title` (from `headings.en`,
   nullable), `body` (from `contents.en`, nullable), `send_after`
   (non-null, ISO 8601 → tz-aware UTC), `queued_at` (nullable), `successful`,
   `failed`, `errored`, `clicked` (nullable int64 counters), plus derived
   `event_date` (date32 from `send_after`) as the partition column.
   Undeclared message fields (images, segmentation, delivery stats, deep
   links) are dropped at parse time.
5. **Buffer-then-emit, then a deterministic sort.** `extract()` collects
   all in-window rows — across export download or all cursor pages — before
   emitting; any failure aborts with zero batches. Rows are sorted by the
   stream's window timestamp first, then by `id`, with a normalized sort
   key ordering NULL before any value, and flushed in
   `_BATCH_ROWS = 10_000` `pa.RecordBatch.from_pylist(rows, schema=spec.schema)`
   slices. Export line order and page order are never trusted.
6. **Config: `OnesignalSettings` (`pydantic-settings`) + constructor
   overrides.** `app_id` / `rest_api_key` constructor arguments override
   `BALT_ONESIGNAL_APP_ID` / `BALT_ONESIGNAL_REST_API_KEY`; a missing
   value raises naming the variable; field descriptions name each variable.
   Both endpoints authenticate with `Authorization: Key <REST API key>`;
   the key never appears in logs or error messages.
7. **Errors preserve context.** 401 raises naming the rejected key; 403 on
   the export names disabled exports; 400 from the export passes through
   OneSignal's own rule-violation message (including the
   concurrent-export case); HTTP failures elsewhere raise with status,
   endpoint, and body snippet; a body that is not the expected gzip CSV or
   JSON raises describing the payload kind. Because of Decision 5, none of
   these can coexist with emitted batches.
8. **Independent duplicate, by house precedent.** No shared base class, no
   cross-imports with any other connector package; the protocol is
   structural (`name`, `streams()`, `extract()`), and window semantics
   come from `src/balt/contracts.py` unchanged.
9. **Tests fake HTTP at one seam.** `tests/test_onesignal_connector.py`
    injects a fake transport through the constructor `transport=` seam
    returning canned status/body triples: export JSON → 404-`NoSuchKey`
    polls → gzipped CSV bytes for `devices`, cursor pages for
    `notifications`. The five mandated cases run through
    `assert_connector_contract`; extras cover the export lifecycle (pending
    → ready → downloaded; concurrent-export 400; disabled-export 403), the
    seed-minus-one-millisecond rule (a message exactly at `window.start`
    is emitted), early stop at `window.end`, missing `send_after` raising,
    header-label projection and drift on both streams, config precedence
    and env-var naming, and batching at `_BATCH_ROWS = 2`. Poll loops are
    driven by an injected sleeper so tests never sleep. The contract gate
    registers a `_onesignal_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py` injecting a fake transport.

## Risks / Trade-offs

- [One export per account, globally] → concurrent `devices` extracts (or a
  dashboard export running) fail with 400; the error names the condition
  and the orchestrator's idempotent retry is the policy. Recorded in the
  README as an operational constraint.
- [Export generation time scales with inventory (~2,000 rec/sec)] → a
  1M-subscription app waits ~8 minutes per `devices` extract; windows are
  scheduled, not interactive, and the poll deadline is generous — but a
  `devices` extract is inherently heavier than a REST page walk. Accepted
  in exchange for the current, uncapped, created_at-bearing endpoint.
- [Notification retention: API-sent messages only 30 days, Journey messages
  never returned] → windows older than the retention horizon legitimately
  return nothing (zero batches, not an error); this is a source limit, not
  a connector bug, and is documented in the README.
- [Wording of `time_offset` exclusion] → the minus-one-millisecond seed is
  derived from the documented exclusion rule; the boundary scenario pins
  the behavior in tests so a doc change surfaces immediately.
- [`created_at` epoch-seconds assumption in the CSV] → fixture-pinned in
  tasks before the parsing task is considered done (Decision 2).
- [Full-window materialization in memory] → required for the zero-batch
  guarantee and the deterministic sort (valkey/kafka precedent), bounded by
  the orchestrator's window slicing.
- [No live integration test] → same seam as every other connector: the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None: new files only; no existing behavior changes to deploy or roll back.
The integrator registers the contract-gate factory and archives the change
so `openspec/specs/connectors/onesignal/spec.md` lands.

## Open Questions

None — endpoints, streams, window mapping, export lifecycle, and cursor
semantics are settled above.
