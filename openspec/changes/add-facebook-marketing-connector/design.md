# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). This change follows
the archived HTTP-SaaS pattern (facebook-ads, x-ads): module-level frozen
`StreamSpec` constants in `schemas.py`, a `pydantic-settings` settings class
for `BALT_*` environment variables, stdlib `urllib` transport behind an
injectable seam, exact client-side half-open filtering over inclusive API
bounds, deterministic ordering, and `assert_connector_contract` coverage.
Core dependencies are pyarrow and pydantic-settings, so HTTP stays
standard-library.

The archived `add-facebook-ads-connector` change (implemented as
`src/balt/connectors/facebook_ads`, capability `connectors/facebook-ads`)
owns the **daily insights** streams — `campaigns`/`ads` rows of metrics from
`GET /v27.0/act_<id>/insights`. This change is deliberately disjoint: it
adds **object-metadata** streams (custom audiences, ad sets, creative
usage) from different edges, with a different window anchor (object
creation time rather than a metric day). No stream, schema, or requirement
is shared with the archived capability, and this connector never calls the
insights endpoint.

API facts verified against Meta's docs (2026-12-26):

- Graph API version **v27.0** is current
  (https://developers.facebook.com/docs/graph-api/changelog).
- `GET /v27.0/act_<AD_ACCOUNT_ID>/customaudiences?fields=…` returns
  audiences; `time_created` is an unsigned epoch-seconds field (also
  `time_updated`, `subtype`, `description`, `audience_size`); edges are
  cursor-paginated and return IDs only unless `fields` is explicit
  (https://developers.facebook.com/docs/marketing-api/reference/ad-account/customaudiences/;
  https://developers.facebook.com/documentation/ads-commerce/marketing-api/reference/custom-audience).
- `GET /v27.0/act_<AD_ACCOUNT_ID>/adsets?fields=…` exposes `created_time`
  (datetime), `updated_time`, `configured_status`/`effective_status`,
  `campaign_id`, `start_time`/`end_time`; the edge also has an
  `updated_since` parameter
  (https://developers.facebook.com/documentation/ads-commerce/marketing-api/reference/ad-account/adsets;
  https://developers.facebook.com/docs/graph-api/reference/ad-campaign/).
- `GET /v27.0/act_<AD_ACCOUNT_ID>/adcreatives?fields=…` — the official Ad
  Creative reference's field list contains **no** `created_time`/timestamp
  (id, name, status, title, body, object_type, …), and the edge "only
  returns 50,000 ad creatives, pagination past this is unavailable"
  (https://developers.facebook.com/docs/graph-api/reference/adcreative/).
  Creation timing therefore comes from the owning ad: `GET
  /v27.0/act_<id>/ads?fields=id,created_time,creative{…}` — the Ad object
  documents `created_time` (https://developers.facebook.com/docs/graph-api/reference/adgroup/).
- Graph errors return `{"error": {"message", "type", "code", "error_subcode",
  "fbtrace_id"}}`; code 190 = invalid/expired token, 200 = permissions
  error, 80004/613 = rate limits
  (https://developers.facebook.com/docs/graph-api/reference/adcreative/ error-codes table;
  https://developers.facebook.com/docs/graph-api/guides/error-handling).
- Auth is `Authorization: Bearer <access_token>` on every request; tokens
  are acquired outside the connector (same as the archived connector).

**Assumptions recorded explicitly:** (a) the customaudiences edge accepts an
explicit `fields` list including `time_created` and returns it as epoch
seconds; (b) creative field expansion inside the ads edge
(`creative{id,name,status,title,body,object_type}`) resolves per ad as
documented field expansion
(https://developers.facebook.com/docs/graph-api/guides/field-expansion);
(c) neither edge filters server-side on creation time, so all three scans
are full-edge with the exact window applied client-side — correct
regardless of any server-side filtering a future API version adds.

## Goals / Non-Goals

**Goals:**

- A `FacebookMarketingConnector` with `name = "facebook-marketing"` and
  three fixed-schema object-metadata streams (`custom_audiences`,
  `ad_sets`, `creatives`) windowed on creation time, exact half-open
  `[start, end)` row selection, deterministic ascending order.
- A clean, recorded boundary against the shipped `facebook_ads` connector:
  different package, capability, env vars, streams, and endpoint family.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Insights/performance metrics of any kind (`…/insights` is
  `connectors/facebook-ads` territory — see the archived change), audience
  membership/user lists ingestion, creative previews, lookalike audiences,
  and any write (create/update/delete) operation.
- OAuth token exchange or refresh inside the connector; automatic
  retry/backoff on rate limits (the orchestrator retries; loads are
  idempotent via `overwrite_partition`).
- Live/updated object state: this connector windows on **creation** time,
  so later edits to an object do not move it to a new window (see
  Decision 5).

## Decisions

1. **stdlib `urllib.request` + `json`, no new HTTP dependency.**
   Alternatives considered: `requests`/`httpx` — rejected (core dependency
   rule allows no HTTP libraries); the `facebook_business` SDK — rejected
   (vendor SDK outside the dependency budget; also rejected by the archived
   connector, and duplicating that reasoning keeps the two changes
   consistent).
2. **Injectable transport seam.** The connector calls an HTTP function
   passed to the constructor (`transport=...`), defaulting to the stdlib
   implementation; tests inject fakes returning canned status/body pairs.
   Alternative: monkeypatching urllib — rejected (brittle).
3. **Stream ↔ edge binding and window anchor.** Three fixed streams, each
   with its own declared `StreamSpec`, edge, `fields` list, and creation
   field:
   - `custom_audiences` → `/act_<id>/customaudiences`, key `time_created`
     (epoch seconds → tz-aware UTC datetime);
   - `ad_sets` → `/act_<id>/adsets`, key `created_time` (ISO 8601 →
     tz-aware UTC datetime);
   - `creatives` → `/act_<id>/ads` with `creative{…}` field expansion, key
     the ad's `created_time` (one row per ad's creative usage; `ad_id`
     is part of the row identity).
   `extract()` resolves the edge from the requested stream (unknown stream →
   error listing declared names). Alternative for `creatives`: read the
   `adcreatives` edge directly — rejected: the AdCreative object has no
   creation-time field (verified above), so it cannot be windowed at all;
   windowing through the owning ad is the only deterministic anchor.
4. **Window → client-side half-open filter over a full scan.** Bounds
   derive only from `ExtractWindow` (never wall clock): each edge is read
   page by page (`limit` at the page cap, `paging.next` until absent) and an
   object is emitted iff its creation timestamp is inside `[start, end)`
   (`start <= t < end`, so an object created exactly at `window.end`
   belongs to the next window). No server-side time filter is trusted for
   correctness — the scan is account-scale metadata (bounded thousands of
   objects), not unbounded time-series data. Alternative: `updated_since`
   on the adsets edge — rejected: windows on *update* time are not stable
   (an object re-emitted under a later window each time it is edited,
   breaking rerun determinism), while creation time never changes.
5. **Creation-time windows mean edits stay put.** An object modified after
   creation keeps its original window, so backfills and reruns are
   deterministic; the trade-off (state changes are not captured by this
   connector) is documented in the README — capturing current state belongs
   to periodic full-refresh loads, not window-bounded extraction.
6. **Pagination and ordering.** Pages of all three scans are buffered;
   objects are sorted by (`event_date`, entity id) — a total order derived
   from the source itself — and flushed in 10,000-row batches
   (`_BATCH_ROWS` house constant). Because rows buffer before emission, a
   failure on any page aborts with zero batches. Undeclared edge fields are
   never read; the ads-edge scan tolerates ads whose `creative` expansion is
   absent only by raising (see Decision 7) — a declared expansion object
   missing from a returned ad is schema drift, not "no data".
7. **Spec-driven projection.** The `fields` parameter carries exactly the
   declared schema's columns per stream (for `creatives`: the ad's identity
   and `created_time` plus the declared `creative{…}` subfields); parsing
   reads only declared keys. A 200 payload whose row lacks a declared field
   raises naming stream and field before any batch is emitted; undeclared
   fields (e.g. `updated_time`, `bid_amount`, `actions`) are dropped, never
   read. Creation timestamps from either encoding (epoch seconds, ISO 8601)
   convert to the declared `timestamp[us, tz="UTC"]`.
8. **Auth and config resolution.** Constructor `access_token` /
   `ad_account_id` override `BALT_FACEBOOK_MARKETING_ACCESS_TOKEN` /
   `BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID` (namespaced distinctly from the
   archived connector's `BALT_FACEBOOK_*` variables so the two connectors
   configure independently and a token rotation for one is explicit);
   missing values raise naming the variable. The account id is normalized
   (leading `act_` stripped, re-added in paths). Settings load through a
   `pydantic-settings` `BaseSettings` subclass whose field descriptions name
   each variable. Every request carries `Authorization: Bearer <token>`
   against the pinned `v27.0` paths. The token is never minted or refreshed
   here.
9. **Errors preserve context.** Graph `error` objects raise with type, code,
   and message (e.g. `OAuthException` 190); HTTP-level failures raise with
   status, endpoint, and body snippet; a body without the expected `data`
   array raises describing the parse failure. No partial batch is emitted
   from a failed page.
10. **Schema and load shape.** Fixed module-level `StreamSpec`s in
    `schemas.py`: entity id/name strings (`audience_id`, `ad_set_id`,
    `creative_id` + `ad_id`), `created_at`
    (`timestamp[us, tz="UTC"]` — the window column), declared text/status
    columns as nullable strings where the source may omit them (`caption`-
    style nulls, e.g. `description`, `title`, `body`), derived `event_date`
    (`date32`, UTC date of `created_at`) as `partition_by=("event_date",)`
    with the default `write_mode="overwrite_partition"`. No
    `merge`/`primary_key` needed: rerunning a window replaces its partition.
11. **Package layout.** `src/balt/connectors/facebook_marketing/` with
    `__init__.py` (public re-exports only), `schemas.py`, `connector.py`,
    `README.md`, `CHANGELOG.md` — the required house layout; `README.md`
    states the boundary with `facebook_ads` explicitly. The contract gate
    discovers `FacebookMarketingConnector` structurally.
12. **Tests fake the transport at one seam.**
    `tests/test_facebook_marketing_connector.py` covers the five mandated
    cases through `assert_connector_contract` plus: boundary instants
    kept/dropped per the half-open rule, three-edge binding (each stream's
    URL and `fields`), `time_created` epoch vs `created_time` ISO parsing,
    multi-page scans emitting every matching object once, creative rows
    keyed on the owning ad's creation time, config precedence and env-var
    naming (distinct from `BALT_FACEBOOK_*`), error translation (code 190,
    HTTP failure, malformed payload), deterministic ordering under shuffled
    pages, and batching at `_BATCH_ROWS = 2`. The contract gate registers a
    `_facebook_marketing_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the transport
    seam so the canonical 2026-01-01T00:00Z–01:00Z window returns one
    spec-exact row per stream.
13. **Independent duplicate, by house precedent.** No shared base class, no
    cross-imports between `balt.connectors.facebook_marketing` and
    `balt.connectors.facebook_ads` (or any other connector); the protocol is
    structural, so duplication over coupling is the house choice; window
    semantics come from `src/balt/contracts.py` unchanged.

## Risks / Trade-offs

- **Full-account scans on every extract**: the three edges have no reliable
  server-side creation-time filter, so each extract reads the whole edge and
  filters locally. Accepted: object counts are bounded (thousands; the
  creatives path caps at the ads edge's documented volumes) unlike
  time-series insights; paging with `limit` keeps memory linear, and rows
  buffer only after filtering.
- **Creative rows are keyed by owning ad**: a creative reused by ads
  created in different windows appears in each of those windows (once per
  ad). Accepted and documented — the row carries `ad_id`, so the grain is
  "creative usage by ad", not "creative"; the alternative (deduplicating by
  creative id) would make window membership depend on which ad is scanned
  first.
- **Creation-time windows miss post-creation edits** (status changes,
  renamed audiences): determinism and idempotency win over freshness;
  documented in Decision 5 and the README.
- **`AdCreative` timestamps do not exist**: windowing creatives through ads
  is the direct consequence; if Apple-style API changes later add a
  creative timestamp, the stream anchor could move without changing the
  capability's behavior contract.
- **Graph field availability drifts by API version**: declared-missing
  fields raise with zero batches per `stream-schema-projection`, and the
  version is pinned rather than auto-negotiated.
- **No live integration test**: same seam as every other connector — the
  contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. New files only; `facebook_ads` and its archived capability are
untouched. The integrator registers the contract-gate factory and archives
the change.
