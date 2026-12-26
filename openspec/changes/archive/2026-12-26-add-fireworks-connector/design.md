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

Endpoint facts verified against Fireworks' OpenAPI docs:
`GET /v1/accounts/{account_id}/billingUsage` takes required `startTime`
(inclusive) and `endTime` (exclusive, at most 31 days after start) plus an
optional `usageType` enum (`SERVERLESS`, `DEDICATED_DEPLOYMENT`, `TRAINING`)
and `groupBy` dimensions; auth is `Authorization: Bearer <api-key>`. Responses
carry three arrays (`serverlessCosts`, `dedicatedCosts`, `trainingCosts`) of
daily aggregation buckets; token/second counters are proto int64 encoded as
JSON strings.

## Goals / Non-Goals

**Goals:**

- Three fixed-schema streams from the single billing-usage endpoint.
- Exact half-open `[start, end)` semantics including windows > 31 days.
- Deterministic batch order; contract tests green with HTTP mocked.

**Non-Goals:**

- Other Fireworks endpoints (fine-tuning jobs, deployments, datasets — dataset
  management is retired platform-wide).
- `usageCosts:query` or `/billing/summary` (different aggregation shapes).
- Automatic retry on 429/5xx; annotation group-by dimensions (typically
  empty per Fireworks docs).

## Decisions

1. **stdlib `urllib.request` + `json` with an injectable `transport=`
   constructor seam** (default: stdlib implementation; tests inject canned
   responses). Alternatives: `requests`/`httpx` — rejected (the core
   dependency rule allows no HTTP libraries); monkeypatching urllib —
   rejected (brittle).
2. **One stream per `usageType`, one request per extract.** `extract(stream)`
   issues a single call with the stream's `usageType` and an explicit
   `groupBy` (serverless: `model_name`, `api_key_id`; dedicated:
   `deployment_name`, `accelerator_type`; training: `job_id`,
   `training_session_id`, `job_type`, `base_model`). Explicit `groupBy` fixes
   row granularity independent of account defaults. Alternative: one combined
   stream from the default response — rejected: mixes three record shapes
   into nullable-heavy columns.
3. **31-day tiling.** Windows longer than the API cap are split at
   `start + 31d` boundaries into consecutive sub-windows jointly covering
   `[start, end)`; requests run sequentially and rows concatenate in order.
   Sub-window boundaries are exact, so no bucket can appear twice.
4. **Exact client-side window filter.** Daily aggregation means bucket
   `startTime` values are day-aligned; each parsed bucket is emitted only if
   `start <= bucket.startTime < end`, so API boundary behavior (or day-level
   buckets overlapping a sub-day window) cannot leak rows across the window.
5. **Projection and typing.** Parse only declared columns; group map keys map
   to named columns (`group["model_name"]` → `model_name`, missing key →
   NULL); proto int64 string counters are converted with `int()` and rejected
   if non-numeric (raise, never coerce silently). Undeclared response fields
   are dropped; declared fields absent from the payload raise before any
   batch.
6. **Ordering.** Rows sort by `(bucket_start, declared group-by columns)` so
   tiling and reruns are reproducible.
7. **Auth and config.** Constructor `api_key`/`account_id` override
   `BALT_FIREWORKS_API_KEY`/`BALT_FIREWORKS_ACCOUNT_ID`; missing values raise
   naming the variable. Environment loading goes through a
   `pydantic-settings` `BaseSettings` subclass (`FireworksSettings`, added
   2026-12-26) whose field descriptions name each variable, so settings load
   directly from the environment. Errors preserve HTTP status, endpoint, and
   body snippet; malformed JSON raises `ValueError`.
8. **Schema and load shape.** Fixed module-level `pa.Schema` per stream,
   timestamps `timestamp[us, tz="UTC"]`, derived `event_date` (UTC date of
   `bucket_start`) as `partition_by=("event_date",)` with the default
   `overwrite_partition` write mode.

9. **Package layout.** `src/balt/connectors/fireworks/` keeps
   `__init__.py` import-only: it re-exports `FireworksConnector`, the
   stream-binding dataclass, and the declared `StreamSpec`s. `schemas.py`
   holds the three fixed stream schemas, `connector.py` holds transport,
   31-day tiling, window mapping, and error handling, `README.md` documents
   the endpoint, auth, environment variables, streams, and a usage example,
   and `CHANGELOG.md` tracks connector revisions. Alternative: folding the
   implementation back into `__init__.py` — rejected: the required layout
   separates imports, implementation, and docs.

## Risks / Trade-offs

- [31-day cap silently mis-tiled → duplicate or missing rows] → sub-windows
  are computed from exact datetime arithmetic and tiled consecutively; a test
  asserts a 45-day window issues ≥2 requests whose union is the window.
- [Daily buckets vs sub-day windows] → client-side exact filter on bucket
  start (Decisions 4); a sub-day window therefore returns only the day bucket
  whose start falls inside it.
- [Default `groupBy` changing server-side would shift row granularity] →
  `groupBy` is always explicit per stream.
- [Partial-day windows overwrite a whole `event_date` partition] → same
  trade-off as the postgres connector; windows are expected to align to UTC
  days.

## Migration Plan

None: new files only; no existing behavior changes to deploy or roll back.

## Open Questions

None — endpoint, stream split, and window tiling are settled above.
