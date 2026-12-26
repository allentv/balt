# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The shipped
`jira` connector establishes the Atlassian/SaaS pattern: fixed
`StreamSpec`s in `schemas.py`, config from constructor with
`BALT_*` environment fallback through a `pydantic-settings` settings
class, an injectable stdlib HTTP transport, spec-driven projection, and
contract tests via `balt.testing.assert_connector_contract`. Confluence is
the second Atlassian source: same auth scheme, but a different search API
(CQL instead of JQL, cursor instead of token pagination, site-timezone
CQL dates) plus a directory endpoint for spaces.

API facts verified against official Atlassian sources:

- **Search endpoint**: `GET /wiki/rest/api/search` ("Search content —
  Searches for content using the Confluence Query Language"), example
  initial call `/wiki/rest/api/search?cql=type=page&limit=25`, with further
  pages reached through the `_links.next` cursor URL in the response body
  (https://developer.atlassian.com/cloud/confluence/rest/v1/api-group-search/).
  The official REST tutorial uses the same endpoint with
  `id != 0 order by lastmodified desc`
  (https://developer.atlassian.com/cloud/confluence/using-the-rest-api/).
- **`start` is deprecated** on `/rest/api/search` and `/rest/api/content/search`
  in favor of the `cursor` parameter; Atlassian instructs clients to follow
  the `next`/`prev` links rather than constructing URLs
  (https://developer.atlassian.com/cloud/confluence/change-notice-moderize-search-rest-apis/).
- **Pagination caps**: the published OpenAPI schema
  (https://dac-static.atlassian.com/cloud/confluence/swagger.v3.json)
  documents `limit` default **25** and *no maximum* for the search
  endpoints ("Note, this may be restricted by fixed system limits"), while
  sibling endpoints do carry explicit caps (e.g.
  `/wiki/rest/api/space/{spaceKey}/state/content` documents default 25,
  maximum **100**); Atlassian support describes roughly 250 results per
  request as what instances commonly return
  (https://jira.atlassian.com/browse/AI-440). Requesting
  `expand=body.export_view`/`body.styled_view` silently caps results at 25
  (api-group-search page) — we never expand bodies.
- **CQL `lastmodified`/`created`**: DATE fields accepting `>=`, `<` with
  quoted `"yyyy-MM-dd HH:mm"` (minute precision) or `"yyyy-MM-dd"` literals,
  where "the search results will be relative to your configured time zone
  (which is by default the Confluence server's time zone)"
  (https://developer.atlassian.com/cloud/confluence/cql-fields/). The same
  page lists `type` values (`page`, `blogpost`, …). Multi-key sorting is
  documented: `space = DEV order by created desc, title`
  (https://developer.atlassian.com/cloud/confluence/cql-keywords/).
- **Auth**: Basic auth over an Atlassian account email and API token —
  `Authorization: Basic base64(email:api_token)`
  (https://developer.atlassian.com/cloud/confluence/basic-auth-for-rest-apis/),
  the same scheme the jira connector already uses.
- **Search result rows**: each result carries `content` (`id`, `type`,
  `status`, `title`, `space` with `key`/`name`, `version` with `when` — the
  current version's timestamp), plus row-level `title`, `url`, and
  `lastModified` (date-time), per the OpenAPI `SearchResult`/`Content`/
  `Version` schemas (swagger.v3.json above).
- **Spaces**: `GET /wiki/api/v2/spaces` — "Returns all spaces. The results
  will be sorted by id ascending. The number of results is limited by the
  `limit` parameter and additional results (if available) will be available
  through the `next` URL" (body `_links.next`, cursor-based); `limit`
  default **25**, maximum **250**; each `SpaceBulk` item includes `id`,
  `key`, `name`, `type`, `status`, and `createdAt`
  ("YYYY-MM-DDTHH:mm:ss.sssZ")
  (https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-space/).
  The v1 spaces listing sits in the RFC-19 v1 deprecation set
  (https://community.developer.atlassian.com/t/rfc-19-deprecation-of-confluence-cloud-rest-api-v1-endpoints/71752),
  so the v2 endpoint is the durable choice; CQL search has no v2
  replacement and stays on v1.

## Goals / Non-Goals

**Goals:**

- Three fixed-schema streams (`spaces`, `pages`, `blogposts`), each
  windowed on its own time field with exact half-open `[start, end)`
  semantics in UTC.
- Deterministic batches so re-extracting an unchanged window is a no-op
  under `overwrite_partition`.
- Tests passing the contract gate with HTTP fully mocked; no live site.

**Non-Goals:**

- Page bodies (`body.storage` etc.), versions/changelogs, comments,
  attachments, labels, permissions, users — metadata only.
- User-supplied CQL or projection beyond the declared schemas.
- Automatic retry/backoff on 429/5xx (the orchestrator retries; loads are
  idempotent via `overwrite_partition`).
- Confluence Server/Data Center (API-token auth and v2 endpoints are
  Cloud-specific).
- An optional SDK extra: this connector needs no client library.

## Decisions

1. **Streams and endpoints.** `pages` and `blogposts` extract from
   `GET /wiki/rest/api/search` with CQL
   `type = page` / `type = blogpost` combined with the window clause;
   `spaces` extracts from `GET /wiki/api/v2/spaces`. Alternative: the
   older `/wiki/rest/api/content/search` — rejected: `/wiki/rest/api/search`
   is the endpoint Atlassian's own tutorial and reference lead with, and
   the two are behaviorally equivalent for our purposes; and the v1 spaces
   listing — rejected: RFC-19 deprecation.
2. **stdlib `urllib.request` + `json`, no new HTTP dependency.** Same
   posture as jira (core stays pyarrow + pydantic-settings). The
   connector takes an injectable `transport=` function
   `(url, headers) -> (status, body)` defaulting to the stdlib
   implementation; tests inject a fake returning canned status/body pairs
   instead of monkeypatching `urllib`.
3. **Config resolution.** Constructor `base_url`/`email`/`api_token`
   override `BALT_CONFLUENCE_BASE_URL`/`BALT_CONFLUENCE_EMAIL`/
   `BALT_CONFLUENCE_API_TOKEN`; the environment loads through a
   `ConfluenceSettings(BaseSettings, env_prefix="BALT_CONFLUENCE_")` whose
   field descriptions name each variable, and missing values raise naming
   the variable (constructor wins because pydantic gives init values
   precedence). Basic header = `base64(email:api_token)`. `base_url` is
   the site root (`https://acme.atlassian.net`); the connector appends the
   `/wiki/...` paths.
4. **Window → CQL as a superset, client-side check as the truth.**
   `extract()` builds `type = <kind> AND lastmodified >= "<start-24h>" AND
   lastmodified < "<end+24h>" ORDER BY lastmodified asc` purely from
   `ExtractWindow` (never wall clock), with bounds floored/ceiled to whole
   minutes in `"yyyy-MM-dd HH:mm"` format. The ±24 h margin absorbs both
   documented quirks: CQL literals are minute-precision, and their
   interpretation is relative to the site's configured timezone (any
   offset within ±14 h). Because a shifted CQL range could otherwise
   *exclude* in-window content, the pre-filter must over-fetch, never
   under-fetch; every parsed `lastModified` is then re-checked against the
   exact half-open UTC interval while rows are built, which is what makes
   the emitted window exact. Alternative: trust CQL alone — rejected for
   both truncation and timezone reasons.
5. **Spaces windowing without a server-side filter.** `GET
   /wiki/api/v2/spaces` exposes no date predicate, so the spaces stream
   pages through the whole directory (`limit=250`, the documented maximum)
   and applies the authoritative half-open check client-side on
   `createdAt`. This is the deliberate exception to Decision 4's
   pre-filter: the directory is small (hundreds of spaces, not millions of
   pages), and no server-side alternative exists. Bounds still come only
   from the window.
6. **Time fields.** Content streams window on the row-level `lastModified`
   — it is a plain (non-expandable) `SearchResult` field and the very value
   the CQL `lastmodified` clause filters on, so server and client agree by
   construction. `content.version.when` exists (the current version's
   timestamp) but requires expansion plumbing for no semantic gain, so it
   is researched and deliberately unused. Spaces window on `createdAt`
   (ISO 8601 with milliseconds, parsed to UTC).
7. **Projection is response-side; two-phase validate-then-emit.** The
   search API has no JQL-style `fields` projection parameter, so the
   connector reads only declared paths out of each row (row `title`, `url`,
   `lastModified`; `content.id`, `content.type`, `content.status`;
   `space.key`, `space.name` — base fields that need no expansion), drops
   everything undeclared, and raises naming stream and column when a
   declared field is absent from every row of a page. Phase 1 fetches,
   projects, window-filters, and validates the whole window (any drift
   error therefore raises with **zero** batches, since nothing has been
   yielded yet); phase 2 applies the total order and emits
   `pa.RecordBatch.from_pylist` slices of `_BATCH_ROWS = 10_000`.
   Alternative: per-page streaming emission as in jira — rejected: the
   deterministic sort (Decision 8) already requires materializing the
   window, so strict zero-batch validation is free.
8. **Ordering and idempotency.** Server side, `ORDER BY lastmodified asc`
   keeps cursor pagination stable (multi-key CQL `order by` is documented,
   but the sortability of `id` is not, so the tie-break is not delegated to
   the server). Client side, phase 2 stable-sorts the collected rows into
   the total order `(last_modified, content_id)` for content streams and
   `(created_at, space_id)` for spaces — ids are immutable and unique, so
   an unchanged source yields byte-identical batches on rerun. Spaces are
   additionally consistent with the endpoint's documented id-ascending
   order.
9. **Pagination follows `_links.next`, never constructed offsets.** Both
   endpoints return a body `_links.next` holding a relative cursor URL
   (`/rest/api/search?...` for v1; a cursor URL for v2 spaces); the
   connector resolves it against `{base_url}/wiki` (absolute URLs and
   links already starting with `/wiki` are used as-is) and loops until the
   link is absent — matching Atlassian's explicit instruction to follow the
   returned links. Search requests pass `limit=100` (documented default 25,
   no documented maximum on this endpoint; completeness depends on
   `_links.next`, not on the requested size, so even a silent clamp is
   harmless), spaces pass `limit=250` (documented maximum).
10. **Errors preserve context.** 401/403 → `PermissionError` with status,
    endpoint, and a pointer to `BALT_CONFLUENCE_EMAIL`/`BALT_CONFLUENCE_API_TOKEN`;
    other non-2xx → error with status, endpoint, and a body snippet;
    `URLError` → `ConnectionError` chained to the original; bad JSON or a
    200 body without a `results` list → `ValueError`. No batch is emitted
    from a failed page (nothing is yielded during phase 1).
11. **Fixed schemas in `schemas.py` (postgres/jira pattern).** Confluence's
    streams are fixed house schemas — a stable metadata projection and a
    space directory — not caller-mapped arbitrary sources, so module-level
    frozen `StreamSpec` constants are the closest fit (the neo4j/valkey
    caller-binding pattern would expose mapping knobs with nothing to
    configure). All timestamps are `timestamp[us, tz="UTC"]`; derived
    `event_date` (`date32`, UTC date of the window field) keys
    `partition_by=("event_date",)` with the default
    `write_mode="overwrite_partition"`, so callers pass
    `ExtractWindow(partition_column="event_date")` and retries/backfills
    overwrite exactly the touched partitions.
12. **Independence from the jira connector; standard layout.** By house
    precedent (postgres/redshift, valkey/redis), this connector is an
    independent duplicate: `balt.connectors.confluence` imports nothing
    from `balt.connectors.jira`, there is no shared helper module, no base
    class, and no plugin registry — the protocol stays structural. The
    package keeps `__init__.py` import-only (re-exporting
    `ConfluenceConnector`, `ConfluenceSettings`, the stream-binding
    dataclass, and the `StreamSpec`s), with `schemas.py`, `connector.py`,
    `README.md` (endpoint, window mapping, auth, `BALT_CONFLUENCE_*` table,
    API-reference links, usage example), and `CHANGELOG.md`.
13. **Tests fake the transport.** `tests/test_confluence_connector.py`
    replays sanitized canned responses through a fake transport that routes
    on the request URL (spaces listing vs. search CQL), covering the five
    mandated cases plus CQL superset construction, cursor pagination,
    config precedence, settings-class loading, and batching at
    `_BATCH_ROWS=2`. The contract gate registers a `_confluence_contract_case`
    factory setting `BALT_CONFLUENCE_*` env and the fake transport.

## Risks / Trade-offs

- [CQL pre-filter over-fetches ±1 day of out-of-window content] → accepted:
  correctness demands a superset under site-timezone interpretation; rows
  are dropped by the authoritative client-side check before batching.
- [Search index lag: `lastmodified` may briefly trail the live page] →
  rerun the window after indexing settles; the idempotency contract is
  scoped to unchanged sources, and `overwrite_partition` reconciles.
- [Full-window materialization for the total order] → required for
  deterministic tie-breaking and zero-batch validation; bounded by the
  orchestrator's window slicing, same trade-off as valkey's sort pass.
- [`limit=100` is not a documented hard cap on search] → a silent server
  clamp only changes page counts, never completeness, because pagination
  follows `_links.next`.
- [Row-level `space`/`content` fields absent on some result] → declared
  fields missing raise naming stream and column with zero batches (loud,
  single-place fix) rather than emitting NULL-filled rows.
- [429 rate limits on busy sites abort an extract] → fail fast with the
  status surfaced; the orchestrator retries the window idempotently.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres/jira connectors; align windows to UTC days
  when partition overwrite is used.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoints, stream set, window mapping, and ordering are settled
above.
