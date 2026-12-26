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

Endpoint facts verified against Typeform's docs: the endpoint is
`GET https://api.typeform.com/forms/{form_id}/responses`; `since`/`until`
limit results to responses submitted within an **inclusive** ISO-8601 UTC
range to the second (`2017-07-09T00:00:00` format, `T` delimiter, no zone
suffix); `page_size` defaults to 25 with a max of 1000; `sort` defaults to
`submitted_at,desc`; pagination walks `before`/`after` cursors whose values
are the response `token` of the last received item (the official walkthrough
pages with `before=<token>` under the default descending sort); `after` is
exclusive of the given token; the default `response_type` is `completed`,
which makes `since`/`until` filter on `submitted_at`; the response body is
`{total_items, page_count, items: [...]}` with each item carrying
`token`, `response_id`, `submitted_at`, `landed_at`, `answers`, `hidden`,
`metadata`, `calculated`, `variables`; auth is
`Authorization: Bearer <token>`; the docs warn that very recent responses
(within roughly the last 30 minutes) may not be returned.

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream per configured form, exact half-open
  `[start, end)` response selection on `submitted_at`, deterministic
  ascending order, full token-cursor pagination.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Webhooks (`webhooks` API) for real-time submissions; the advanced-search
  endpoint; file/answer download endpoints; partial/started responses
  (`response_type` stays at the API default of `completed`); form
  definition (`forms` API) extraction; automatic retry on 429.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   `{"total_items": ..., "items": [...]}` payloads). Alternatives:
   `requests`/`httpx` — rejected (the core dependency rule allows no HTTP
   libraries); monkeypatching urllib — rejected (brittle).
2. **Stream ↔ form binding.** The constructor takes
   `forms={"<stream-name>": "<form-id>"}`; `streams()` declares one
   `StreamSpec` per entry, and `extract()` resolves the form from that
   binding (unknown stream → error listing configured names, mirroring the
   Slack channel binding). Alternative: one stream per form id — rejected:
   stream names double as dataset names, so human-readable names matter.
3. **Window mapping uses the inclusive `since`/`until` pair.** The request
   sets `since=floor(start)` and `until=ceil(end)` (whole seconds, widening
   only), `sort=submitted_at,asc`, `page_size=1000`, and
   `response_type=completed` explicitly so the range is documented in the
   request rather than inherited from the default. Because both bounds are
   inclusive, every response's parsed `submitted_at` is re-checked against
   exact `[start, end)` while building rows: `== start` is kept, `== end`
   is dropped. This keeps the BALT window contract independent of API bound
   semantics. Alternative: encode exclusivity by subtracting a second from
   `until` — rejected: second-precision bounds cannot express an exclusive
   microsecond boundary without dropping same-second responses.
4. **Cursor pagination with dedupe.** Pages are requested with
   `after=<token of the last received item>` until a page returns fewer than
   `page_size` items (or zero). The official walkthrough walks cursors the
   other direction under the default descending sort; the connector mirrors
   that pattern transposed to ascending order. The docs do not spell out how
   `after` interacts with `sort`, so the transposed use is paired with the
   exact client-side window filter and deduplication by `response_id`,
   which absorb any off-by-one or repeated-token behavior at page
   boundaries without losing in-window responses. Alternative: page with `since`/`until`
   sub-windows advanced by one second — rejected: loses same-second
   responses at every seam.
5. **Ordering requires buffering.** All pages of the window are collected,
   deduplicated by `response_id`, sorted by (`submitted_at`,
   `response_id`) ascending, then emitted in batches of 10,000 (postgres
   `_BATCH_ROWS`). Alternative: emit as pages arrive — rejected: cursor
   repeats and tie ordering would make batch boundaries nondeterministic;
   windowed extracts are bounded, so the buffer is acceptable.
6. **Spec-driven projection.** Parse only declared columns (`response_id`,
   `submitted_at`, `landed_at`, `answers_json`, plus derived `event_date`);
   a 200 payload missing a declared field raises naming the stream and field
   before any batch; undeclared fields (`token`, `metadata`, `hidden`,
   `calculated`, `variables`, `landing_id`) are dropped, never read.
   `answers` is serialized to a canonical JSON string (sorted keys) so the
   declared `pa.String` column is deterministic across reruns. Alternative:
   typed columns per answer — rejected: answer shapes are form-specific and
   belong downstream of this fixed schema.
7. **Auth and config.** Constructor `token` overrides
   `BALT_TYPEFORM_TOKEN`; environment loading goes through a
   `pydantic-settings` `BaseSettings` subclass (`TypeformSettings`) whose
   field description names the variable; missing value raises naming the
   variable. Alternative: workspace-level discovery of form ids — rejected:
   the binding is explicit configuration, like Slack channels.
8. **Schema and load shape.** Fixed module-level `StreamSpec` per stream in
   `schemas.py`; `submitted_at`/`landed_at` emitted as
   `timestamp[us, tz="UTC"]` parsed from the API's `...Z` values; derived
   `event_date` (UTC date from `submitted_at`) as
   `partition_by=("event_date",)` with the default `overwrite_partition`
   write mode so reruns and backfills are idempotent.
9. **Package layout.** `src/balt/connectors/typeform/` keeps `__init__.py`
   import-only (re-exports `TypeformConnector`, the binding dataclass, and
   the `StreamSpec`s). `schemas.py` holds the fixed stream schema,
   `connector.py` holds transport, cursor pagination, boundary filtering,
   dedupe/ordering, and error handling, `README.md` documents the endpoint,
   auth, environment variables, stream-to-form binding, and a usage example,
   and `CHANGELOG.md` tracks connector revisions.

## Risks / Trade-offs

- [Responses newer than ~30 minutes may be missing per Typeform's own
  warning] → windows are expected to be historical/UTC-day aligned by the
  orchestrator; noted in the README so operators do not extract live tails.
- [Cursor semantics changed by Typeform] → exact client-side `[start, end)`
  filter plus `response_id` dedupe (Decisions 3–4) keep the window contract
  and uniqueness independent of cursor quirks.
- [Form deleted or token lacks scope mid-extraction] → 404/401 surface as
  actionable errors naming status, message, and (for 404) the form id; no
  partial batches from the failed page.
- [Very large windows exceed practical memory] → bounded by window size
  (orchestrator slices daily); batches flush at 10,000 rows after ordering.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, inclusive bound handling, and cursor pagination are settled
above.
