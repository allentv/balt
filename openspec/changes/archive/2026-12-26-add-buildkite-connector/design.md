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

Endpoint facts verified against Buildkite's docs: `GET
/api/v2/organizations/{org_slug}/builds` accepts `created_from` and
`created_to` as ISO-8601 bounds, pages with `page`/`per_page` and `Link`
response headers, and rejects deep pagination with
`Listing builds this deep is not supported` once `page × per_page > 1000`
(also rate-limited beyond that depth). Auth is
`Authorization: Bearer <api-token>`.

## Goals / Non-Goals

**Goals:**

- One fixed-schema stream (`builds`) windowed on `created_at`.
- Exact half-open `[start, end)` semantics, including windows too large for
  deep pagination.
- Deterministic batch order; contract tests green with HTTP mocked.

**Non-Goals:**

- Per-build job/step detail (separate endpoints), pipeline or agent objects.
- Manual build triggers, `finished_from` filtering (a future stream/window
  mode).
- Automatic retry on 429/5xx; the orchestrator retries idempotently.

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   responses, including canned `Link` headers). Alternatives: `requests`/
   `httpx` — rejected (the core dependency rule allows no HTTP libraries);
   monkeypatching urllib — rejected (brittle).
2. **Window → query params, exact enforcement client-side.**
   `extract()` passes `created_from=<start-iso>&created_to=<end-iso>` derived
   solely from `ExtractWindow`, and re-checks every parsed `created_at`
   against `[start, end)` while building rows. This makes the connector's
   half-open contract independent of whether `created_to` is inclusive at the
   API, and is what makes the split-window strategy below duplicate-free.
3. **Deep-page recovery by time splitting.** Pages advance normally while the
   server serves them. When the deep-page rejection (or the documented depth
   limit) is hit, the current query window is split at its midpoint and each
   half is re-queried from `page=1`; recursion is depth-bounded (a half that
   fits the depth budget always terminates). Because sub-windows are half-open
   and client-side filtering is exact, every build lands in exactly one half.
   Alternative: lower `per_page` or stop at 1000 rows — rejected: silently
   drops rows, violating "pagination covers the entire window".
4. **Ordering and pagination.** Follow `Link` rel="next" headers (falling
   back to `len(page) == per_page`) until exhausted; emit `created_at ASC`
   with build `id` as tie-breaker. Pages accumulate into 10,000-row batches
   (mirrors postgres `_BATCH_ROWS`); split-window results merge in the same
   order before batching.
5. **Spec-driven projection.** Parse only declared columns; nested `pipeline`
   and `creator` are flattened into declared scalar columns (`pipeline.slug`,
   `creator.name`, `creator.email`); a 200 response missing a declared field
   raises naming the stream and field before any batch; undeclared fields are
   dropped.
6. **Auth and config.** Constructor `api_token`/`org_slug` override
   `BALT_BUILDKITE_API_TOKEN`/`BALT_BUILDKITE_ORG_SLUG`; missing values raise
   naming the variable. Environment loading goes through a
   `pydantic-settings` `BaseSettings` subclass (`BuildkiteSettings`, added
   2026-12-26) whose field descriptions name each variable, so settings load
   directly from the environment. `HTTPError` → error with status, endpoint,
   and body snippet; `URLError` → `ConnectionError`; bad JSON → `ValueError`.
7. **Schema and load shape.** Fixed module-level `pa.Schema`, timestamps
   `timestamp[us, tz="UTC"]`, derived `event_date` (UTC date of
   `created_at`) as `partition_by=("event_date",)` with the default
   `overwrite_partition` write mode.

8. **Package layout.** `src/balt/connectors/buildkite/` keeps
   `__init__.py` import-only: it re-exports `BuildkiteConnector`, the
   stream-binding dataclass, and the declared `StreamSpec`. `schemas.py`
   holds the fixed schema, `connector.py` holds transport, pagination and
   window splitting, projection, and error handling, `README.md` documents
   the endpoint, auth, environment variables, stream, and a usage example,
   and `CHANGELOG.md` tracks connector revisions. Alternative: folding the
   implementation back into `__init__.py` — rejected: the required layout
   separates imports, implementation, and docs.

## Risks / Trade-offs

- [Window boundaries inclusive at the API → duplicates across split halves] →
  exact client-side `[start, end)` filter assigns each build to one half
  (Decisions 2–3); a test covers a window forced through the split path.
- [Splits issue more requests on very large windows] → depth-bounded
  recursion; each split halves the remaining range, so request count is
  `O(log(window))` splits plus normal pagination.
- [Builds finishing after extraction started change `state`] → out of scope:
  the window keys on `created_at`; a later rerun of the same window rewrites
  the same `event_date` partition with current state (idempotent by design).
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, split strategy, and ordering are settled above.
