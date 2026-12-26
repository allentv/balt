# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: module-level fixed `StreamSpec`
constants in `schemas.py`, spec-driven projection, constructor-over-
environment config via `pydantic-settings`, deterministic ordering, and
contract tests via `balt.testing.assert_connector_contract`. HTTP comes
from the standard library with an injectable transport seam (the archived
`facebook_ads` change is the precedent). Core dependencies stay pyarrow +
pydantic-settings; AppsFlyer needs no extra.

API facts verified against AppsFlyer's docs and developer hub (2026-12-26):

- **Raw-data installs**: `GET https://hq1.appsflyer.com/api/raw-data/export/app/{app-id}/installs_report/v5`
  — the developer hub's own OpenAPI states the server URL
  `https://hq1.appsflyer.com/api/raw-data/export/app/`, the path
  `/{app-id}/installs_report/v5`, and "Authorization HTTP header containing
  API V2 token (bearer token) is required"
  (dev.appsflyer.com/hc/reference/get_app-id-installs-report-v5). `from`
  and `to` are required with the pattern
  `yyyy-mm-dd[ hh:mm[:ss]]`; the KB's time-frame table states `from` with
  a date is inclusive from 00:00, `to` with a date covers through 24:00,
  and a `to` with a time is "**up to, but not including, the shown time**"
  while `from` with a time "starts from and includes" it
  (support.appsflyer.com/hc/en-us/articles/360007530258). `timezone`
  defaults to UTC. `maximum_rows` defaults to 200K per call, 1,000,000
  when requested; "if a report has exactly 200K rows, assume rows are
  missing" (same KB + the aggregate KB article 207034346).
- **Aggregate report**: `GET https://hq.appsflyer.com/export/{app-id}/partners_by_date_report/v5`
  — developer hub server `https://hq.appsflyer.com/export/`, path
  `/{app-id}/partners_by_date_report/v5`, Bearer V2 token, params `from`,
  `to`, `timezone`, `media_source`, `attribution_touch_type`, `currency`,
  `reattr`, `category`
  (dev.appsflyer.com/hc/reference/get_app-id-partners-by-date-report-v5).
  Aggregate `from`/`to` are the **LTV (install/attribution) date range**
  (`yyyy-mm-dd`, inclusive), `timezone` defaults to UTC
  (support.appsflyer.com/hc/en-us/articles/207034346). The aggregate
  reports field reference shows `partners by date` rows carry `Date`
  (attribution date), `Media Source (pid)`, `Campaign`, `Clicks`,
  `Installs`, `Sessions`, `Loyal Users`, `Total revenue`, `Total Cost`,
  etc. (support.appsflyer.com/hc/en-us/articles/360005437257).
- **No vendor checksum exists on Pull API responses.** The raw-data,
  aggregate, and field-dictionary pages document plain `text/csv` bodies
  with no `checksum`/signature/MD5 field; AppsFlyer's only HMAC scheme is
  click signing (ad network → AppsFlyer direction). Failure bodies are
  plain text (`Limit reached...` for rate limits) or HTML error pages —
  parsing one as CSV would silently ingest garbage. This is why the
  integrity gate below is structural rather than a checksum comparison.
- **CSV shape**: responses have a header row whose labels are the field
  names (the default raw-data field list is published in the raw-data KB;
  additional fields are withheld unless requested via `additional_fields`
  "so new fields don't impact your existing import"). Raw-data times are
  `yyyy-mm-dd hh:mm:ss`; aggregate `Date` cells are `yyyy-mm-dd`.

## Goals / Non-Goals

**Goals:**

- An `AppsflyerConnector` with `name = "appsflyer"` exposing two
  fixed-schema streams with exact half-open window semantics derived only
  from `ExtractWindow`, deterministic order, and zero-batch failure
  guarantees on every malformed or truncated pull.
- Precise per-endpoint window mapping: inclusive attribution-date range
  plus client-side exactness for `aggregates`; an exactly half-open
  timestamped request plus client-side re-check for `installs`.
- Tests green with HTTP fully mocked against sanitized CSV fixtures.

**Non-Goals:**

- Other raw reports (in-app events, uninstalls, reinstalls, organic,
  ad revenue, Protect360) and other aggregate variants (partners totals,
  geo, daily-only) — one report per stream, fixed.
- `media_source`/`geo`/`event_name` filtering, `additional_fields`
  expansion, `reattr` retargeting mode, cost columns, and Master API
  (cohort/LTV KPIs, a different product with JSON/CSV formats).
- Auto-splitting windows when the row cap is hit (rejected: silent
  sub-requests would hide a policy the orchestrator should own — see
  Decision 4) and rate-limit retry/backoff (the orchestrator retries;
  loads are idempotent via `overwrite_partition`).

## Decisions

1. **Package layout follows the postgres house pattern**: a new
   `src/balt/connectors/appsflyer/` folder with `__init__.py`
   re-exporting `AppsflyerConnector` and the declared `StreamSpec`s,
   `schemas.py` holding the two module-level fixed schemas, `connector.py`
   holding transport, window mapping, integrity verification, CSV parsing,
   projection, ordering, and error handling, plus `README.md` and
   `CHANGELOG.md`.
2. **Stream ↔ report binding.**
   - `aggregates` → `GET /export/{app-id}/partners_by_date_report/v5`
     with `from`/`to` dates and `timezone=UTC`. `partners_by_date` was
     chosen over the other aggregate variants because its documented field
     table includes an explicit per-row `Date` (attribution date) plus
     `Media Source (pid)`/`Campaign` dimensions — the row key the window
     filter needs (the plain `Daily` variant's table shows no `Date`
     column). Declared columns: `date` (non-null, `yyyy-mm-dd` → date32),
     `media_source` (non-null), `campaign` (nullable), `clicks` (int64),
     `installs` (int64), `sessions` (int64), `loyal_users` (int64),
     `revenue` (float64, from the `Total revenue` label), plus derived
     `event_date` (date32 = `date`) as `partition_by=("event_date",)`
     with default `write_mode="overwrite_partition"`.
   - `installs` → `GET https://hq1.appsflyer.com/api/raw-data/export/app/{app-id}/installs_report/v5`
     with timestamped `from`/`to` and `timezone=UTC`. Declared columns:
     `install_time` (non-null, `yyyy-mm-dd hh:mm:ss` UTC →
     `timestamp[us, tz="UTC"]`), `attributed_touch_type`,
     `attributed_touch_time` (nullable), `media_source`, `campaign`,
     `adset`, `ad` (nullable), `country_code`, `region`, `platform`,
     `device_type`, `os_version`, `app_version`, `appsflyer_id`,
     `advertising_id`, `idfa` (nullable), `customer_user_id` (nullable),
     `is_retargeting`, `is_primary_attribution` (bool), plus derived
     `event_date` (date32 from `install_time`) as the partition column.
     The remaining ~70 default fields (contributor columns, identifiers,
     cost, geo detail) are dropped at parse time unless later declared.
     **Material assumption:** the installed report's CSV header labels and
     `yyyy-mm-dd hh:mm:ss` cell format match the published field
     dictionary; tasks pin both against fixture CSVs.
3. **Window mapping, precisely.**
   - `aggregates`: server-side `from = window.start` date,
     `to = window.end` date (both inclusive — the boundary day is
     over-fetched), then each row's `date` is kept iff its UTC midnight is
     in `[start, end)`, so the end boundary day is fetched but excluded.
   - `installs`: `from = window.start` rendered `yyyy-mm-dd hh:mm:ss`
     (inclusive) and `to = window.end` rendered the same (exclusive, per
     the verified `to`-with-time semantics) — the request itself is the
     exact half-open interval — and every row's `install_time` is re-checked
     against `[start, end)` client-side for exactness regardless of API
     interpretation.
   - Both render from `ExtractWindow` only; `timezone=UTC` is always sent
     explicitly rather than relying on the documented default. No wall
     clock anywhere.
4. **Integrity gate before any batch (the "checksum-verified" behavior).
   Since AppsFlyer publishes no checksum (Context), verification is
   structural, applied to every response in order:** (a) HTTP status must
   be 200 — non-200 raises with status/endpoint/snippet; (b) the body must
   not be a known non-CSV payload (starts with `Limit reached`, `<!DOCTYPE`,
   `<html`, or is plain text) — otherwise raise naming the payload kind;
   (c) the CSV header must carry every declared column — a missing one
   raises naming stream/column; (d) every data row must have exactly the
   header's column count — a ragged row raises naming the row index; (e)
   for `installs`, `maximum_rows=1000000` is always requested and a row
   count equal to the requested cap raises as truncation ("assume rows are
   missing" per the KB) telling the operator to narrow the window. Any
   failure emits zero batches. Alternative rejected: silently splitting
   the window into sub-day slices on cap hit — hidden multi-request
   fan-out inside `extract()` obscures rate-quota use and error reporting;
   the orchestrator owns window sizing.
5. **Buffer-then-emit, then a deterministic sort.** All requested slices
   are fetched, verified, parsed, and window-filtered into a row list
   before emission; a failure on any slice aborts with zero batches. Rows
   are sorted by the stream's window timestamp first (`date` /
   `install_time`) and then by every remaining declared column in
   declaration order with a normalized key ordering NULL before any value
   (raw tuple comparison raises on mixed `None`/`str`), flushed in
   `_BATCH_ROWS = 10_000` `pa.RecordBatch.from_pylist(rows, schema=spec.schema)`
   slices. CSV line order is never trusted. Coercions: numeric metric
   cells parsed to the declared numeric types (empty cell in a
   non-nullable column raises naming stream/column), bool cells `TRUE`/
   `FALSE` → bool.
6. **Config: `AppsflyerSettings` (`pydantic-settings`) + constructor
   overrides.** `app_id` / `api_token` constructor arguments override
   `BALT_APPSFYER_APP_ID` / `BALT_APPSFYER_API_TOKEN`; a missing value
   raises naming the variable; field descriptions name each variable.
   Requests send `Authorization: Bearer <V2.0 token>`; the token never
   appears in logs or error messages.
7. **Errors preserve context.** 401/403 raise naming the rejected token;
   404 names the configured app id and endpoint; 429 or a `Limit reached`
   body raises naming the AppsFlyer report-generation quota (the KB's
   "Report generation quotas (rate limitations)" page) and preserving the
   original body snippet; malformed CSV raises describing the parse
   failure; HTTP-level failures raise with status, endpoint, and a body
   snippet (token stripped from any echoed URL). All occur before emission
   (Decision 5).
8. **Transport: stdlib `urllib.request` with an injectable seam.**
   `transport=` constructor argument defaulting to the stdlib
   implementation; tests inject a fake returning canned status/body byte
   pairs (CSV bytes kept as bytes so gzip/encoding behavior is real).
   Alternatives: `requests`/`httpx` (rejected — dependency rule) and
   AppsFlyer's export/Data Locker file delivery (rejected — different
   product: bucket-based async delivery, not the Pull API).
9. **Independent duplicate, by house precedent.** No shared base class, no
   cross-imports with any other connector package; the protocol is
   structural (`name`, `streams()`, `extract()`), and window semantics
   come from `src/balt/contracts.py` unchanged.
10. **Tests fake HTTP at one seam.** `tests/test_appsflyer_connector.py`
    injects a fake transport returning canned status/body pairs built from
    sanitized CSV fixtures. The five mandated cases run through
    `assert_connector_contract`; extras cover: request construction per
    stream (paths, `from`/`to` rendering for both window shapes,
    `timezone=UTC`, Bearer header), exact boundary rows/timestamps,
    `Limit reached`/HTML bodies rejected, ragged-row rejection, header
    missing a declared column, cap-hit truncation error, extra-header
    columns dropped, config precedence and env-var naming, and batching at
    `_BATCH_ROWS = 2`. The contract gate registers a
    `_appsflyer_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py` injecting a fake transport for
    the canonical window.

## Risks / Trade-offs

- [Aggregate rows restate over time — the range is LTV-based, so a later
  re-pull of the same attribution days reports more conversions/revenue]
  → re-extracting a closed window refreshes the partition under
  `overwrite_partition`; the README documents re-pulling matured windows
  (AppsFlyer's own freshness guidance); determinism covers unchanged
  reports, not late-arriving attribution.
- [Row caps (200K default / 1M requested) can silently truncate] →
  Decision 4(e) turns a cap-hit into a hard error; narrow windows are the
  documented remedy.
- [Report-generation quotas are strict (AppsFlyer documents daily call
  budgets)] → every extract is one request per stream (two total), the
  quota error surfaces verbatim, and the orchestrator's idempotent retry
  is the policy; the README warns against wide windows multiplied by
  frequent schedules.
- [`yyyy-mm-dd hh:mm:ss` cell format and aggregate header labels are
  community-observed rather than formally specified] → fixture-pinned in
  tasks before parsing is considered done; the header-label projection
  makes label drift a loud zero-batch error instead of silent mis-keying.
- [Timezone semantics: raw dates filter on activity time, aggregate dates
  on attribution time] → `timezone=UTC` pins both to UTC days and the
  client-side filter enforces the house UTC window contract regardless;
  operators whose app timezone differs align windows accordingly
  (README note).
- [Full-window materialization in memory] → required for the zero-batch
  guarantee and the deterministic sort (valkey/kafka precedent), bounded by
  the orchestrator's window slicing.
- [No live integration test] → same seam as every other connector: the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None: new files only; no existing behavior changes to deploy or roll back.
The integrator registers the contract-gate factory and archives the change
so `openspec/specs/connectors/appsflyer/spec.md` lands.

## Open Questions

None — endpoints, streams, window mapping, integrity gate, and ordering
are settled above.
