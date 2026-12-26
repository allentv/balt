# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
connector establishes the house pattern: explicit `StreamSpec`-plus-binding
dataclasses, spec-driven projection per `stream-schema-projection`,
constructor-over-environment config, deterministic ordering, and contract
tests via `balt.testing.assert_connector_contract`. Core dependencies are
pyarrow and pydantic-settings, so HTTP comes from the standard library.

Endpoint facts verified against GitHub's docs:
`GET https://api.github.com/repos/{owner}/{repo}/issues` accepts `state`
(`open|closed|all`, default `open` — so `state=all` must be sent),
`sort` (`created|updated|comments`), `direction` (`asc|desc`), `since`
(ISO 8601 `YYYY-MM-DDTHH:MM:SSZ`, "only show results that were last updated
after the given time"), `per_page` (max 100), and `page`. Issues endpoints
return pull requests too, identified by the `pull_request` key. Pagination
uses the `Link` header (`rel="next"`), not body cursors. Requests should pin
`X-GitHub-Api-Version` (supported versions `2022-11-28`, supported through
March 2028, and `2026-03-10`; requests without the header default to
`2022-11-28`), send `Accept: application/vnd.github+json`, and authenticate
with `Authorization: Bearer <PAT>`. Error bodies carry `message` and
`documentation_url`; failures are HTTP-level (401, 403 rate limit, 404, 422).
Docs: `https://docs.github.com/en/rest/issues/issues#list-repository-issues`,
`https://docs.github.com/en/rest/using-the-rest-api/using-pagination-in-the-rest-api`,
`https://docs.github.com/en/rest/about-the-rest-api/api-versions`; OpenAPI:
`https://raw.githubusercontent.com/github/rest-api-description/main/descriptions/api.github.com/api.github.com.json`.

## Goals / Non-Goals

**Goals:**

- One fixed-schema `issues` stream for a configured repository, exact
  half-open `[start, end)` `updated_at` selection, deterministic ascending
  order, Link-header pagination with an early stop at the window end.
- Contract tests green with HTTP fully mocked.

**Non-Goals:**

- Additional streams (`pull_requests`, `deployments`, `issue_comments`,
  `commits`) — this change starts with one stream, mirroring how other
  connector changes start.
- Organization-wide or multi-repository queries in one stream, GitHub
  GraphQL, GitHub App (JWT) authentication, and GitHub Enterprise Server
  differences.
- Automatic retry / backoff on rate limits (403 with `X-RateLimit-*` or
  secondary limits); failures surface as actionable errors instead.
- Label/milestone/user lookups (rows carry raw logins and label names).

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   JSON arrays plus canned `Link` headers). Alternatives: `requests`/
   `httpx` — rejected (the core dependency rule allows no HTTP libraries);
   monkeypatching urllib — rejected (brittle).
2. **Single `issues` stream bound to a configured repository.** The
   constructor takes `repository="owner/repo"`; `streams()` declares one
   `StreamSpec` named `issues`, and `extract()` validates the stream name
   (unknown stream → error listing configured names, mirroring postgres and
   jira). Alternative: one stream per repository in a `repos={stream: repo}`
   map — rejected for this change: stream names double as dataset names and
   a single repository per connector matches how the other single-stream
   changes start; multi-repo binding can widen later without changing the
   window contract.
3. **Exact half-open boundaries.** The request sets `since=start` (ISO 8601)
   with `sort=updated&direction=asc`; because GitHub's `since` wording is
   "after the given time" (inclusive semantics are not contractually pinned),
   every issue's parsed `updated_at` is re-checked against `[start, end)`
   while building rows: `updated_at == start` is kept, `updated_at == end`
   is dropped. This keeps the BALT window contract independent of API
   boundary semantics.
4. **Link-header pagination with an early stop.** Since results are ordered
   ascending by `updated_at`, pagination follows `rel="next"` until the link
   is absent or the current page's first out-of-window issue appears
   (`updated_at >= end`); issues at exactly `end` are dropped anyway and
   later issues only increase, so stopping is safe and avoids scanning the
   repo's whole issue history. Alternative: `page` numbers guessed from
   `rel="last"` — rejected: best-practices docs say to follow `next`, and
   totals shift while paginating.
5. **Pull request exclusion.** Items with a `pull_request` key are dropped
   while parsing (GitHub's documented "every pull request is an issue"
   caveat). Alternative: a separate `pull_requests` stream — rejected as
   follow-up scope; the exclusion is part of the stream's definition, so it
   never masquerades as schema drift.
6. **Ordering requires buffering.** All in-window pages are collected and
   sorted by `(updated_at, id)` ascending before emitting batches of 10,000
   rows (`postgres` `_BATCH_ROWS`). `id` is the tie-break because
   `updated_at` has one-second granularity and page boundaries can split a
   tie; sorting removes any page-order dependence. Alternative: emit in API
   order — rejected: ties make API order fragile across pages and reruns.
7. **Spec-driven projection.** Parse only declared columns (`id`, `number`,
   `title`, `state`, `state_reason`, `body`, `author_login` ← `user.login`,
   `labels` ← label names, `assignees` ← logins, `comments`, `created_at`,
   `updated_at`, `closed_at`, `html_url`, plus derived `repository` and
   `event_date`); a 200 response missing a declared field raises naming the
   stream and field before any batch; undeclared fields (`milestone`,
   `body_html`, `performed_via_github_app`, …) are dropped, never read.
8. **Auth and config.** Constructor `token`/`repository` override
   `BALT_GITHUB_TOKEN`/`BALT_GITHUB_REPOSITORY`; environment loading goes
   through a `pydantic-settings` `BaseSettings` subclass (`GitHubSettings`)
   whose field descriptions name each variable, so settings load directly
   from the environment; a missing value raises naming the variable. Token
   acquisition (PAT creation, OAuth) stays outside the connector. Non-2xx
   responses raise with status, endpoint, and the body's `message`;
   malformed JSON raises with parse context.
9. **Schema and load shape.** Fixed module-level `pa.Schema` in `schemas.py`
   (house pattern: schema-as-code, never inferred); GitHub's ISO 8601
   `created_at`/`updated_at` become `timestamp[us, tz="UTC"]`; derived
   `event_date` (UTC date of `updated_at`) as `partition_by=("event_date",)`
   with the default `overwrite_partition` write mode, so retries and
   backfills stay idempotent.
10. **Package layout.** `src/balt/connectors/github/` keeps `__init__.py`
    import-only: it re-exports `GitHubConnector` and the declared
    `StreamSpec`. `schemas.py` holds the fixed stream schema, `connector.py`
    holds transport, request construction, Link-header pagination, boundary
    filtering, ordering, and error handling, `README.md` documents the
    endpoint, auth, environment variables, stream shape, and a usage
    example, and `CHANGELOG.md` tracks connector revisions.

## Risks / Trade-offs

- [Full-window buffering increases memory on very large windows] → bounded
  by window size (orchestrator slices daily); the early stop (Decision 4)
  caps pagination at the window, and batches flush at 10,000 rows after
  ordering.
- [Issues updated during pagination shift page boundaries, causing a duplicate
  or a missed issue across pages] → in-run deduplication by `id` and the
  ascending sort keep emitted batches deterministic; the next windowed rerun
  picks up anything missed.
- [GitHub rate limits (60 req/h unauthenticated, 5,000 req/h with PAT)] →
  page size 100 plus the early stop minimize requests; exhaustion surfaces
  as an actionable 403 error rather than silent truncation (auto-retry is a
  non-goal).
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.
- [`direction=asc` + `since` combination changing across API versions] →
  the pinned `X-GitHub-Api-Version` header freezes behavior; the client-side
  `[start, end)` filter (Decision 3) protects the contract regardless.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, stream binding, boundary handling, and pagination are
settled above.
