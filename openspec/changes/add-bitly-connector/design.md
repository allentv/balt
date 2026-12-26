# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `facebook_ads`
exemplar establishes the HTTP SaaS pattern this change follows: fixed
module-level `StreamSpec`s in `schemas.py`, an injectable stdlib-HTTP
transport seam, constructor-over-environment config through a
`pydantic-settings` `BaseSettings` class, exact client-side half-open
filtering over over-fetched server bounds, and contract tests via
`balt.testing.assert_connector_contract`. Core dependencies are pyarrow and
pydantic-settings, so HTTP comes from the standard library.

Endpoint facts verified against Bitly's official API reference
(https://dev.bitly.com/api-reference/) and its published OpenAPI spec
(https://dev.bitly.com/v4/v4.json) on 2026-12-26:

- Base URL `https://api-ssl.bitly.com/v4`, authentication
  `Authorization: Bearer <access token>`.
- `GET /groups/{group_guid}/clicks` takes required `unit` (enum
  `minute|hour|day|week|month`, default `day`) and `units` (integer, default
  `-1` = all units) plus optional `unit_reference` — "An ISO-8601 timestamp,
  indicating the most recent time for which to pull metrics. Will default to
  current time. Timestamp values should be url encoded (i.e. replace '+' with
  '%2B' and ':' with '%3A'; 2022-02-02T15:53:02+0000 becomes
  2022-02-02T15%3A53%3A02%2B0000)". The 200 schema (`GroupClicks`) is
  `{unit: string, units: integer, unit_reference: string, data: [{ts: string,
  count: integer}]}`.
- `GET /groups/{group_guid}/bitlinks` takes `size` (default 50),
  `search_after` ("Token used to search next batch, only use response from
  API as input value"), and `created_after`/`created_before` ("Timestamp as
  an integer unix epoch (seconds only)"). The 200 schema is
  `{links: [{link, id, long_url, title, archived, created_at, created_by,
  client_id, custom_bitlinks, tags, ...}], pagination: {next, search_after,
  size}}`.
- Plan-gated reports can answer HTTP 402 (`UPGRADE_REQUIRED`).

Material assumptions recorded explicitly:

- `GroupClicks.data[].ts` is an ISO-8601 day string for `unit=day` (the
  schema types it only as `string`); the connector reads the leading
  `YYYY-MM-DD` and treats it as the bucket day, raising on a value without
  one. If Bitly ever returns a full timestamp, the same prefix parse still
  selects the correct day.
- The inclusivity of `created_after`/`created_before` is undocumented; the
  connector sends bounds guarded outward by one second so no reading of
  those bounds can drop an in-window row (Decision 4).
- Click day buckets are days in the Bitly account's time zone (same class of
  fact as the facebook-ads account-time-zone days); the declared row
  timestamp is UTC midnight of the bucket label.

Alternatives considered for the API surface as a whole: the legacy v3
`GET /v3/groups/{group_guid}/clicks` (rejected — deprecated, different
response shape); per-bitlink `GET /v4/bitlinks/{bitlink}/clicks` (rejected —
one request per link where the group endpoint reads every link in one
request); the `engagements/over_time` endpoint (rejected — engagements
≠ clicks; `clicks` is the metric this change promises); `requests`/`httpx`
(rejected — core dependency rule allows no HTTP libraries); a Bitly SDK
(rejected — vendor SDK outside the dependency budget, and no extra is
warranted for two GET endpoints).

## Goals / Non-Goals

**Goals:**

- A `BitlyConnector` with `name = "bitly"` and two fixed-schema streams
  (`clicks`, `links`) with exact half-open window semantics, deterministic
  order, and zero-batch guarantees on every failure path.
- Day-granularity window mapping for the clicks stream documented and
  tested exactly like facebook-ads.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- QR-code, device, country, or referrer breakdown endpoints; link creation,
  editing, or any write; bulk CSV exports.
- OAuth token acquisition or refresh inside the connector (the token is
  supplied via constructor/environment).
- Automatic retry/backoff on rate limits or 402 plan gates (the orchestrator
  retries; loads are idempotent via `overwrite_partition`).
- A shared base class or shared module with any other connector — the
  protocol is structural (house precedent: postgres/redshift, valkey/kafka).

## Decisions

1. **Package layout and schema style.** `src/balt/connectors/bitly/` with
   import-only `__init__.py` re-exporting `BitlyConnector` and the two
   declared `StreamSpec` constants, `schemas.py` holding the fixed
   module-level schemas, `connector.py` holding transport, window mapping,
   pagination, projection, ordering, and error handling, plus `README.md`
   and `CHANGELOG.md`. Fixed schemas (postgres/facebook camp), not
   caller-declared bindings (neo4j/valkey/kafka camp): both endpoints return
   stable, vendor-documented shapes — day bucket + count, and link metadata
   — so a per-caller schema would buy nothing.
2. **Transport: stdlib `urllib.request` + `json` with an injectable
   `transport=` constructor seam** (default `Transport = Callable[[str,
   Mapping[str, str]], tuple[int, bytes]]`, the facebook_ads shape). Tests
   inject a fake returning canned status/body pairs; monkeypatching urllib is
   rejected as brittle.
3. **Clicks window mapping (day granularity, facebook-ads style).**
   `extract()` computes `since = window.start` UTC date and
   `until = window.end` UTC date (both used inclusively, over-fetching at
   most the boundary days), sets `unit=day`,
   `units = (until - since).days + 2` (one extra day of guard so the
   endpoint's relative bucketing — "N units up to `unit_reference`" — can
   never omit the start day; surplus rows are dropped client-side), and sets
   `unit_reference` to `window.end` rendered as ISO-8601 `+0000` and
   URL-encoded per the API docs. `unit_reference` is therefore always
   window-derived and never defaults to "now". Every row is then re-checked
   client-side: the leading `YYYY-MM-DD` of `ts` becomes UTC midnight and the
   row is emitted iff that midnight ∈ `[start, end)`. Consequences of daily
   granularity, stated honestly (facebook-ads Decision 3): a window starting
   after midnight excludes that day's row (no sub-day row exists), a window
   ending after midnight includes the day whose midnight is inside it (the
   row carries the whole day's aggregate), and a fully sub-day window within
   one day yields zero rows. Windows are expected to align to UTC days.
4. **Links window mapping.** Server-side prefilter with
   `created_after = floor(window.start) - 1` and
   `created_before = ceil(window.end) + 1` (epoch seconds, derived only from
   the window; the ±1 s guard neutralizes the undocumented inclusivity of
   those bounds — even a strict `>` reading keeps every in-window row), then
   the exact client-side `[start, end)` filter on the parsed `created_at`.
   Alternatives: no server-side bound (rejected — a group can hold millions
   of links, an unbounded scan), filtering on `search_after` tokens only
   (rejected — tokens paginate, they do not bound time).
5. **Pagination and buffering.** `links` pages with `size=100` (endpoint
   default 50) following `pagination.search_after` until the response
   carries no token; `clicks` is a single response. All pages are collected,
   filtered, and sorted before any batch exists, so a failure on any page
   aborts with zero batches.
6. **Deterministic order.** Clicks sorted ascending by day; links sorted
   ascending by (`created_at`, `id`) — a total order derived from the source
   itself — then flushed in 10,000-row batches (`_BATCH_ROWS` house
   constant). An unchanged window yields byte-identical batches on rerun.
7. **Spec-driven projection.** Parsing reads only declared keys; undeclared
   fields (e.g. `client_id`, `deeplinks`, `references`) are dropped, never
   widen the schema. For `clicks`: `ts` → `day`
   (`timestamp[us, tz="UTC"]`), `count` → int64. For `links`: `id`, `link`,
   `long_url`, `created_at`, `archived` are mandatory — a row of a
   successful response missing one raises naming stream and field before any
   batch; `title` and `created_by` are nullable (absent → NULL); `tags` is
   carried as a compact JSON array string, absent → `[]`.
8. **Schema and load shape.** `clicks`: `day`, `clicks`, derived
   `event_date` (`date32`), `partition_by=("event_date",)`, default
   `write_mode="overwrite_partition"`. `links`: `id`, `link`, `long_url`,
   `title` (nullable), `created_at` (UTC), `archived` (bool),
   `created_by` (nullable), `tags`, derived `event_date` from `created_at`,
   same partitioning. Every timestamp field carries `tz="UTC"`.
9. **Config resolution.** `BitlySettings(BaseSettings)` with
   `env_prefix="BALT_BITLY_"` (`access_token`, `group_guid`, field
   descriptions naming each variable); constructor arguments override the
   environment; a missing value raises naming the `BALT_...` variable; the
   token is never logged. Unknown stream names raise listing the declared
   streams.
10. **Errors preserve context.** HTTP-level failures raise with status,
    endpoint, and a body snippet; Bitly error payloads raise with their
    `message`/`description`; a body without the expected structure raises
    describing the parse failure; HTTP 402 surfaces its status (plan gate).
    No partial batch is emitted from a failed page — rows buffer before
    emission.
11. **Tests fake the transport at one seam.** `tests/test_bitly_connector.py`
    injects a fake transport and covers the five mandated cases through
    `assert_connector_contract`, plus: day-mapping boundary rows kept/dropped,
    `unit_reference` URL-encoding and window-derived value (never now),
    `search_after` multi-page exhaustion, `created_after`/`created_before`
    guard bounds, config precedence and env-var naming, drift (extra
    response fields leave the stream unchanged; missing `id` raises with
    zero batches), and batching at `_BATCH_ROWS = 2`. The contract gate
    registers a `_bitly_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the same seam.

## Risks / Trade-offs

- **Account-time-zone day buckets vs UTC window contract** → the declared
  `day` timestamp is UTC midnight of the bucket label and the filter applies
  there; operators whose account days should drive loads align windows to
  those days (documented in the README — facebook-ads carries the same
  trade-off).
- **`units = days + 2` over-fetches up to two boundary days** → harmless
  client-side filtering cost in exchange for immunity to the endpoint's
  relative `unit_reference` bucketing semantics, which the docs describe
  only as "the N units up to `unit_reference`".
- **±1 s `created_after`/`created_before` guard** → at most two extra links
  prefiltered and dropped client-side; the alternative (trusting undocumented
  inclusivity) risks silently losing a row at the window edge.
- **Late-arriving clicks (revised counts)** → re-extracting a closed window
  refreshes the partition under `overwrite_partition`; determinism covers
  identical sources, not vendor-side restatements.
- **Full-window materialization in memory** → required for the zero-batch
  abort guarantee and the deterministic sort; bounded by the orchestrator's
  window slicing.
- **Plan gates (402) and rate limits** → surfaced as actionable errors with
  status; the orchestrator retries the (idempotent) window.
- **No live integration test** → same seam as every other connector: the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
`_bitly_contract_case` factory, and the change archives with no SPEC.md or
pyproject.toml version edit.
