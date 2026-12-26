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
JSON stay standard library.

Endpoint facts verified against PostHog's docs (2026-12-26):

- The Query API is `POST /api/projects/:project_id/query/` (also
  `/api/environments/:project_id/query/`, the path PostHog's own tooling
  targets) with a JSON body whose `query` object has a `kind`
  (`HogQLQuery` for SQL over events) and the SQL text; authenticate with
  `Authorization: Bearer <personal API key>` carrying the `query:read`
  permission (posthog.com/docs/api/query; posthog.com/docs/api/queries;
  posthog.com/docs/sql).
- API requests must go to the right domain: `https://us.i.posthog.com`
  (US Cloud), `https://eu.i.posthog.com` (EU Cloud), or the instance URL
  when self-hosted (posthog.com/docs/api).
- Queries are **blocking by default**; a successful response carries
  `results` (arrays of column values) alongside `columns`; the default row
  cap is 100 rows unless the query sets `LIMIT`, up to 50,000 rows per
  query (posthog.com/docs/api/queries).
- **`OFFSET` is rejected for personal API keys (HTTP 400)**; PostHog
  documents keyset pagination on `timestamp` instead — order by
  `timestamp`, advance a `timestamp >` cursor, keep the range short
  (posthog.com/docs/api/queries — performance tips).
- The `events` table exposes `uuid`, `event`, `distinct_id`, `timestamp`,
  `properties`, and `person`; `$session_id` lives in `properties`
  (posthog/hogql/database/schema/events.py on GitHub;
  posthog.com/docs/data-pipelines/sources/posthog).
- PostHog explicitly documents `/query` as ad-hoc/exploratory and points
  recurring production syncs at Endpoints/batch exports, warning that
  programmatic recurring queries may be rate-limited
  (posthog.com/docs/api/queries).

Alternatives considered: the **`GET /api/projects/:id/events/` endpoint** —
rejected: it filters with `after`/`before` query params but offers weaker
typing, no aggregate stream, and the Query API is the documented general
interface; **`EventsQuery` kind** — rejected: `HogQLQuery` gives exact
predicate and projection control needed for the window contract; the
PostHog Python SDK / `posthog` package — rejected per ADR 0003 (vendor
SDKs stay out of connectors; the transport seam tests need would be
hidden); **batch exports** — rejected: they are a push pipeline, not a
pull extract, and cannot honor per-window reruns.

## Goals / Non-Goals

**Goals:**

- A `PostHogConnector` with `name = "posthog"` exposing two fixed-schema
  streams — `events` (raw rows, keyset-paginated) and `active_users`
  (daily distinct-user counts) — with exact half-open `[start, end)`
  selection derived only from `ExtractWindow`, and deterministic order.
- Tests green with HTTP fully mocked; no SDK.

**Non-Goals:**

- Insight kinds (trends, funnels, retention, paths, lifecycle), SQL over
  other tables (persons, sessions v3, cohorts), HogQL write operations,
  or user-supplied query objects — only the two declared streams.
- Asynchronous query polling (`refresh` / query-id polling): queries run
  blocking; a non-completed status raises.
- Push-based batch exports, event ingestion, or rate-limit backoff inside
  the connector (the orchestrator retries windows idempotently).
- Sessionization — sessions appear as the nullable `session_id` column.

## Decisions

1. **Package layout follows the house pattern**: a new
   `src/balt/connectors/posthog/` folder with `__init__.py`, `schemas.py`
   (two frozen module-level `StreamSpec` constants), `connector.py`,
   `README.md`, `CHANGELOG.md`. The contract gate discovers the class
   structurally.
2. **stdlib transport with an injectable seam** (`transport=` constructor
   argument, default `urllib.request`), POSTing `{"query": {"kind":
   "HogQLQuery", "name": …, "query": …}}` with
   `Authorization: Bearer`. Alternative: `requests`/SDKs — rejected per
   the dependency rule and ADR 0003.
3. **Window → HogQL predicate from the window only, then exact client-side
   re-filter.** For `events` the query carries literal UTC bounds
   `timestamp >= '<window.start>' AND timestamp < '<window.end>'`
   rendered from `ExtractWindow` (never `now()` or relative intervals),
   with the same bounds repeated on every page. Rows returned are then
   re-checked client-side against `[start, end)` before becoming rows, so
   the contract holds even if an instance interprets naive literals in a
   non-UTC timezone (material assumption recorded: PostHog Cloud evaluates
   naive timestamp literals in UTC — the client-side filter makes the
   contract independent of it). For `active_users` the predicate spans the
   inclusive UTC days covering the window (coarse over-fetch), the query
   is `SELECT toDate(timestamp) AS event_date, uniq(distinct_id) AS
   active_users … GROUP BY event_date ORDER BY event_date`, and returned
   day rows are re-filtered on the day's UTC midnight in `[start, end)` —
   the same daily-granularity trade-off as the google-ads connector.
4. **Keyset pagination, never `OFFSET`.** `events` pages with
   `ORDER BY timestamp ASC, uuid ASC LIMIT _PAGE_ROWS` (`_PAGE_ROWS =
   10_000`, under the 50,000 API cap) and the cursor predicate
   `timestamp >= <last timestamp>` — inclusive so no event sharing the
   boundary timestamp is skipped — with client-side deduplication of rows
   whose timestamp equals the boundary and whose `uuid` was already
   emitted, giving exactly-once emission. A full page that yields zero new
   rows (a pathological single-timestamp flood larger than a page) raises
   an actionable error rather than looping. Alternatives: `OFFSET` —
   rejected: documented HTTP 400 for personal API keys; strict `>` cursor —
   rejected: silently drops same-timestamp events at the boundary.
5. **Spec-driven projection.** The selected column list mirrors the
   declared schema with explicit aliases (`uuid`, `timestamp`, `event`,
   `distinct_id`, `session_id` from `properties.$session_id AS
   session_id`, `properties`); parsing reads only the declared positions
   keyed by the response's `columns` list. `properties` is emitted as
   compact JSON with sorted keys (parsed then re-serialized if the API
   returns a JSON string, byte-stable across runs — mirroring the kafka
   connector's payload column). A declared column absent from `columns` or
   from a row raises naming stream and field **before any batch**;
   undeclared response columns are ignored and never widen the schema.
6. **Config: `PostHogSettings` (`pydantic-settings`) + constructor
   override.** `api_key`/`project_id`/`host` constructor arguments
   override `BALT_POSTHOG_API_KEY`/`BALT_POSTHOG_PROJECT_ID`/
   `BALT_POSTHOG_HOST` (default `https://us.i.posthog.com`; EU Cloud and
   self-hosted set their own base); missing required values raise naming
   the variable. The key must carry `query:read`; the README documents the
   scope requirement.
7. **Errors preserve context.** 401/403 raise with status and the API's
   detail (bad key, missing scope, wrong project); 400 raises with the
   reported detail (rejected query — including the documented OFFSET
   rejection this design avoids); 429 raises rather than retrying in
   place; a response without `results` (e.g. a non-completed
   `query_status`) raises naming the status; a body without the expected
   structure raises describing the parse failure. No partial batch from a
   failed response.
8. **Load shape and order.** Rows are buffered across pages, validated,
   sorted by (`timestamp`, `uuid`) for `events` — the UUID makes the order
   total — and by `event_date` for `active_users`, then flushed in
   `_BATCH_ROWS = 10_000` slices of
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)`. Both streams
   declare `event_date` (`date32`) as `partition_by` with the default
   `write_mode="overwrite_partition"`.
9. **Tests fake HTTP at the transport seam.** `tests/test_posthog_connector.py`
    injects a fake transport with sanitized response fixtures and runs the
    five mandated cases through `assert_connector_contract`, plus extras
    for half-open boundaries, multi-page keyset windows with
    same-boundary-timestamp dedupe, config precedence and env-var naming,
    drift (extra columns absent; declared column missing raises with zero
    batches), `session_id` absent → NULL, and ordering. The contract gate
    registers a `_posthog_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`.

## Risks / Trade-offs

- [PostHog documents `/query` as ad-hoc and may rate-limit recurring
  programmatic use] → accepted with the standard posture: one bounded
  request stream per window, 429s surface as actionable errors the
  orchestrator schedules around; the README points to batch exports for
  continuous whole-project syncing and records this connector's pull-window
  use case.
- [Naive timestamp literals may be interpreted in the instance's
  timezone] → the exact client-side `[start, end)` filter (Decision 3)
  makes the contract independent of interpretation; predicate drift only
  affects how much is fetched.
- [`toDate(timestamp)` day grouping assumes UTC on the instance] →
  PostHog Cloud runs UTC (recorded assumption); the exact midnight filter
  keeps emitted rows correct under the contract regardless.
- [Late-arriving events (ingestion delay) after a window closed] →
  rerunning the window later is deterministic for the then-unchanged
  source; reconciliation on change happens downstream via
  `overwrite_partition`.
- [Single-timestamp floods exceeding one page] → guarded (Decision 4):
  raises an actionable error instead of looping; microseconds-precision
  timestamps make the case pathological, not routine.
- [50,000-row-per-query cap] → keyset pages stay at `_PAGE_ROWS = 10_000`
  and loop until exhausted; the cap is never approached.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, window mapping, keyset pagination, auth, projection, and
ordering are settled above.
