# Proposal

## Why

RevenueCat holds the subscriber and purchase truth for mobile apps, but its
REST API is only reachable one cursor page at a time; lakehouse teams want
subscribers and transactions as windowed balt streams instead of building
and operating their own fan-out scripts.

## What Changes

- New connector package `src/balt/connectors/revenuecat/` with the standard
  connector layout (`__init__.py` public re-exports, `schemas.py` fixed
  stream schemas, `connector.py` implementation, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `RevenueCatConnector` implementing
  the structural Connector protocol.
- Two fixed-schema streams over RevenueCat REST API v2
  (`https://api.revenuecat.com/v2`, Bearer secret key):
  - `subscribers` from `GET /projects/{project_id}/customers`, walked
    cursor-wise with `limit=100` and `starting_after`, windowed exactly
    half-open on the customer's `first_seen_at` (epoch ms → tz-aware UTC).
  - `transactions` from the two-step path the API actually allows: walk the
    same customers list, then `GET /projects/{project_id}/customers/{customer_id}/purchases`
    per customer (cursor-walked), windowed exactly half-open on the
    purchase's `purchased_at` — because RevenueCat exposes no project-wide
    transactions or purchases list.
- Client-side windowing recorded precisely: no list endpoint accepts a date
  filter, so bounds come only from `ExtractWindow`; each row's timestamp is
  re-checked against `[start, end)` before emission, rows are sorted by
  (`first_seen_at`/`purchased_at`, then id, NULLs first) for deterministic
  reruns, and a failure on any later page aborts with zero batches.
- `next_page` cursors are followed verbatim (percent-encoded exactly once)
  — the documented double-encoding trap that causes infinite pagination
  loops on `$RCAnonymousID:...` customer ids.
- Configuration via constructor arguments falling back to
  `BALT_REVENUECAT_API_KEY` and `BALT_REVENUECAT_PROJECT_ID` through a
  `pydantic-settings` `BaseSettings` class (`RevenueCatSettings`); HTTP via
  the standard library with an injectable transport seam.
- Actionable error translation: 401/403 naming the key/permission, 429
  surfacing the Customer Information domain limit (480 requests/min) with
  the original response preserved, 404 naming the project id; rate-limit and
  page failures raise before any batch exists.
- Unit tests in `tests/test_revenuecat_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun,
  error handling, schema drift), plus a `_revenuecat_contract_case` factory
  registered in `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/revenuecat` — window-bounded extraction of RevenueCat
  subscribers and purchase transactions as fixed-schema streams, covering
  cursor pagination without server-side date filters, exact client-side
  half-open windowing on `first_seen_at`/`purchased_at`, projection and
  schema drift, configuration, deterministic ordering, zero-row windows, and
  API error behavior (including the one-export-per-domain rate limit).

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector is
  a conforming implementation of the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract (half-open `ExtractWindow`, fixed `StreamSpec` schemas,
  `overwrite_partition` on the derived event day) exactly as written.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the connector package — no new dependency of any kind.
- **Files:** new `src/balt/connectors/revenuecat/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_revenuecat_connector.py`, a `_revenuecat_contract_case`
  factory in `tests/test_connector_contract_gate.py`. No `pyproject.toml`
  change beyond nothing: HTTP is standard-library and settings come from the
  already-required `pydantic-settings`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  no optional extra is needed — RevenueCat is consumed with stdlib HTTP.
