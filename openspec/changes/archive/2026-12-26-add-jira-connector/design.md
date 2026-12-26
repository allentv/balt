# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The existing
`postgres` connector establishes the house pattern: an explicit
`StreamSpec`-plus-binding dataclass per stream, spec-driven projection per the
`stream-schema-projection` capability, config from constructor with
environment fallback, deterministic ordering, and contract tests via
`balt.testing.assert_connector_contract`. Core dependencies are pyarrow and
pydantic-settings (dependency rule amended 2026-12-26), so HTTP still comes
from the standard library.

Endpoint facts verified against Atlassian's docs: the enhanced JQL search is
`GET /rest/api/3/search/jql` (successor to the deprecated `/rest/api/3/search`),
paged with `nextPageToken` and bounded `maxResults`, authenticated with Basic
`email:api_token`.

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream (`issues`) windowed on the `updated` field.
- Exact half-open `[start, end)` semantics, deterministic batch order.
- Tests passing the contract gate with HTTP fully mocked.

**Non-Goals:**

- Other Jira endpoints (changelogs, worklogs, comments, sprints).
- User-supplied JQL or field selection beyond the declared schema.
- Automatic retry/backoff on 429/5xx (the orchestrator retries; loads are
  idempotent via `overwrite_partition`).
- Jira Server/Data Center (API-token auth is Cloud-specific).

## Decisions

1. **stdlib `urllib.request` + `json`, no new HTTP dependency.** Alternatives:
   `requests`/`httpx` — rejected: would break the core dependency rule
   (pyarrow + pydantic-settings only) or require an optional extra for a
   plain JSON GET.
2. **Injectable transport seam.** The connector calls an HTTP function passed
   to the constructor (`transport=...`), defaulting to the stdlib
   implementation. Tests inject a fake returning canned status/body pairs.
   Alternative: monkeypatching `urllib` in tests — rejected as brittle and
   coupled to stdlib internals.
3. **Window → JQL, then exact client-side re-filter.** `extract()` builds
   `updated >= "<start-iso>" AND updated < "<end-iso>" ORDER BY updated ASC`
   purely from `ExtractWindow` (never wall clock). Because JQL datetime
   literals are second-precision, parsed `updated` values are also re-checked
   against `[start, end)` while building rows, guaranteeing exact half-open
   semantics for sub-second windows. Alternative: trust JQL alone — rejected:
   truncation at the boundary could include an issue updated inside
   `(start, start+1s)`.
4. **Spec-driven projection.** The `fields` query parameter carries exactly
   the declared schema's issue fields; parsing reads only declared keys. A 200
   response missing a declared field raises `ValueError(stream, field)` before
   any batch is emitted; undeclared fields are dropped (extra Jira fields are
   never read into output).
5. **Ordering and pagination.** `updated ASC` with `issue key` as tie-breaker
   (mirrors the postgres ordering strategy); follow `nextPageToken` until
   absent, `maxResults` at the endpoint's documented page cap. Rows
   accumulate into batches of 10,000 (mirrors `_BATCH_ROWS` in the postgres
   connector) and flush at exhaustion.
6. **Auth and config resolution.** Constructor `base_url`/`email`/`api_token`
   override `BALT_JIRA_BASE_URL`/`BALT_JIRA_EMAIL`/`BALT_JIRA_API_TOKEN`;
   missing values raise naming the variable. Environment loading goes through
   a `pydantic-settings` `BaseSettings` subclass (`JiraSettings`, added
   2026-12-26) whose field descriptions name each variable, so settings load
   directly from the environment. Basic header =
   `base64(email:api_token)`.
7. **Errors preserve context.** `HTTPError` → error with status, endpoint, and
   response body snippet; `URLError` → `ConnectionError`; bad JSON →
   `ValueError`. No partial batch is emitted from a failed page.
8. **Schema and load shape.** Fixed module-level `pa.Schema`, all timestamps
   `timestamp[us, tz="UTC"]`, derived `event_date` (`date32`, UTC date of
   `updated`) as `partition_by=("event_date",)` with the default
   `write_mode="overwrite_partition"`; callers pass
   `ExtractWindow(partition_column="event_date")`. Alternative: no derived
   column — rejected: AGENTS.md requires partition-overwrite keyed on the
   window's partition column for idempotent retries/backfills.

9. **Package layout.** `src/balt/connectors/jira/` keeps `__init__.py`
   import-only: it re-exports `JiraConnector`, the stream-binding dataclass,
   and the declared `StreamSpec`s. `schemas.py` holds the fixed schemas,
   `connector.py` holds transport, window mapping, pagination, and error
   handling, `README.md` documents the endpoint, auth, environment variables,
   streams, and a usage example, and `CHANGELOG.md` tracks connector
   revisions. Alternative: folding the implementation back into
   `__init__.py` — rejected: the required layout separates imports,
   implementation, and docs.

## Risks / Trade-offs

- [JQL boundary truncation includes/excludes edge issues] → client-side exact
  re-filter on `updated` (Decisions 3).
- [429 rate limits on busy instances abort an extract] → fail fast with
  `Retry-After` surfaced in the error; orchestrator retries the window, which
  is idempotent under `overwrite_partition`.
- [Jira drops or renames a field → schema drift] → declared-missing-field
  raises with zero batches, per `stream-schema-projection`.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days when partition overwrite is used.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, stream shape, and window mapping are settled above.
