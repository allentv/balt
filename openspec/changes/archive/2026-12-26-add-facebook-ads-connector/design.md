# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec`-plus-binding
dataclasses, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings (dependency rule amended 2026-12-26), so HTTP
still comes from the standard library.

Endpoint facts verified against Meta's docs (2026-12-26): the current Graph
API version is v27.0 (developers.facebook.com/docs/graph-api/changelog);
insights are read from `GET https://graph.facebook.com/v27.0/act_<AD_ACCOUNT_ID>/insights`
with parameters `level` (`campaign`, `ad`, ...), `time_ranges` as
`[{"since": "YYYY-MM-DD", "until": "YYYY-MM-DD"}]` (inclusive dates),
`time_increment` (integer days; `1` yields one row per day), `fields`
(comma-separated projection), and `limit` (page size); rows come back under
`data` with `paging.next`/`paging.cursors` for pagination
(developers.facebook.com/docs/marketing-api/reference/adgroup/insights,
.../reference/ad-campaign/insights). Authentication is
`Authorization: Bearer <access token>`. API-level failures return an HTTP
error with `{"error": {"message", "type", "code", "error_subcode",
"fbtrace_id"}}`, where code 190 is an invalid/expired token. Insight dates
(`date_start`) are days in the ad account's time zone, and metric values
(`impressions`, `clicks`, `spend`) are JSON strings.

## Goals / Non-Goals

**Goals:**

- Two fixed-schema streams (`campaigns`, `ads`) windowed on `date_start`,
  exact half-open `[start, end)` row selection, deterministic ascending order.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Breakdowns (`breakdowns=age,gender,...`), attribution-window tuning,
  action attributions (`actions` arrays), or async insights jobs.
- Other Graph objects (campaigns/ad accounts/ad creatives metadata reads).
- OAuth token exchange or refresh inside the connector (the token is supplied
  via constructor/environment; token acquisition stays outside).
- Automatic retry/backoff on rate limits (the orchestrator retries; loads are
  idempotent via `overwrite_partition`).

## Decisions

1. **stdlib `urllib.request` + `json`, no new HTTP dependency.** Alternatives:
   `requests`/`httpx` — rejected (core dependency rule allows no HTTP
   libraries); the `facebook_business` SDK — rejected (vendor SDK outside the
   dependency budget, hides the transport seam).
2. **Injectable transport seam.** The connector calls an HTTP function passed
   to the constructor (`transport=...`), defaulting to the stdlib
   implementation. Tests inject a fake returning canned status/body pairs.
   Alternative: monkeypatching urllib — rejected (brittle).
3. **Exact half-open boundaries on daily rows.** `extract()` computes
   `since = window.start` UTC date and `until = window.end` UTC date (both
   inclusive on the API side, over-fetching at most the boundary day) and sets
   `time_increment=1`; every row's parsed `date_start` is then re-checked
   against `[start, end)` while building rows: a row is emitted iff its
   date's UTC midnight is inside the window. Consequences of daily
   granularity, stated honestly: a window starting after midnight excludes
   that day's row (no sub-day row exists to emit), a window ending after
   midnight includes the day whose midnight is inside it (the row carries the
   whole day's aggregate), and a fully sub-day window within one day yields
   zero rows. Windows are expected to align to UTC days (same trade-off as the
   postgres connector's partial-day partition overwrite).
4. **Stream ↔ insight level binding.** Two fixed streams: `campaigns`
   (`level=campaign`) and `ads` (`level=ad`), each with its own declared
   `StreamSpec`; `extract()` resolves the level from the requested stream
   (unknown stream → error listing configured names). Alternative: a
   constructor-configured level — rejected: stream names double as dataset
   names, so row granularity must be fixed per stream, not per run.
5. **Pagination and ordering.** Follow `paging.next` until absent with
   `limit` at the endpoint's page cap; rows of all pages are collected,
   sorted by (`date_start`, entity id) — Graph page order is not guaranteed —
   and flushed in 10,000-row batches (`_BATCH_ROWS` house constant). Because
   rows buffer before emission, a failure on any page aborts with zero
   batches.
6. **Spec-driven projection.** The `fields` parameter carries exactly the
   declared schema's columns per stream; parsing reads only declared keys. A
   200 payload whose row lacks a declared field raises naming the stream and
   field before any batch is emitted; undeclared fields (e.g. `actions`,
   `cpc`) are dropped, never read. String metrics are converted to the
   declared Arrow types (`impressions`/`clicks` → int64, `spend` → float64).
7. **Auth and config resolution.** Constructor `access_token` /
   `ad_account_id` override `BALT_FACEBOOK_ACCESS_TOKEN` /
   `BALT_FACEBOOK_AD_ACCOUNT_ID`; missing values raise naming the variable.
   Environment loading goes through a `pydantic-settings` `BaseSettings`
   subclass (`FacebookAdsSettings`) whose field descriptions name each
   variable, so settings load directly from the environment. The account id
   is normalized (leading `act_` stripped, re-added in the path). The token
   is never minted or refreshed here.
8. **Errors preserve context.** Graph `error` objects raise with type, code,
   and message (e.g. `OAuthException` 190); HTTP-level failures raise with
   status, endpoint, and body snippet; a body without the expected
   `data` array raises describing the parse failure. No partial batch is
   emitted from a failed page.
9. **Schema and load shape.** Fixed module-level `StreamSpec`s in
   `schemas.py`: entity id/name strings, `campaign_id` on the `ads` stream,
   `date_start` as `timestamp[us, tz="UTC"]` (UTC midnight of the reported
   day — the row timestamp the window filter applies to), metrics as declared
   numeric types, derived `event_date` (`date32`) as
   `partition_by=("event_date",)` with the default
   `write_mode="overwrite_partition"`.
10. **Package layout.** `src/balt/connectors/facebook_ads/` keeps
    `__init__.py` import-only: it re-exports `FacebookAdsConnector`, the
    stream-binding dataclass, and the declared `StreamSpec`s. `schemas.py`
    holds the fixed stream schemas, `connector.py` holds transport, window
    mapping, pagination, projection, ordering, and error handling,
    `README.md` documents the endpoint, auth, environment variables, streams,
    and a usage example, and `CHANGELOG.md` tracks connector revisions.
    Alternative: folding the implementation back into `__init__.py` —
    rejected: the required layout separates imports, implementation, and
    docs.

## Risks / Trade-offs

- [Daily granularity vs sub-day windows] → exact client-side filter on
  `date_start` with the honest semantics spelled out in Decisions 3;
  partial boundary days are never split or NULL-filled.
- [Insight dates are account-time-zone days, not UTC days] → the connector's
  window contract is UTC-scoped on the row's declared timestamp; operators
  whose account days should drive loads align windows to those days
  (documented in the README).
- [Metrics finalize after delivery (late attribution)] → re-extracting a
  closed window refreshes the partition under `overwrite_partition`;
  determinism covers identical sources, not vendor-side restatements.
- [Token expiry (code 190) mid-extract] → fails fast with code and message;
  orchestrator retries the window, which is idempotent.
- [Insights `data` row shape drifting (fields renamed)] → declared-missing-
  field raises with zero batches, per `stream-schema-projection`.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, stream levels, window mapping, and pagination are settled
above.
