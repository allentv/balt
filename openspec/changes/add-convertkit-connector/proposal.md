# Proposal

## Why

ConvertKit (now Kit) is a common email-marketing platform for creators, but
balt has no Kit source: teams that want subscribers and campaign metadata in
their lakehouse must export CSVs by hand before balt can load them. This
change adds a window-bounded Kit connector.

## What Changes

- Add a `convertkit` source connector that extracts window-bounded streams
  from the stable **Kit API v4** (`https://api.kit.com/v4`): for every
  stream the connector derives its request bounds solely from
  `ExtractWindow`, pages through the cursor-paginated API, and re-checks
  every record against the half-open interval `[start, end)` on the stream's
  window timestamp, so reruns of an unchanged account are identical.
- Two fixed-schema streams declared as module-level `StreamSpec` constants
  in `schemas.py` (the postgres house pattern):
  - `subscribers` — `GET /v4/subscribers` with `status=all`,
    `sort_field=created_at&sort_order=asc`, date-padded
    `created_after`/`created_before` derived from the window, cursor
    pagination via `pagination.end_cursor`; windowed on `created_at`.
  - `campaigns` — `GET /v4/broadcasts` (Kit v4's name for email campaigns)
    with cursor pagination; windowed on `created_at`, filtered entirely
    client-side because the endpoint's `sent_after`/`sent_before` filters
    act on *send* time, not creation time.
- Deterministic emission ordered by `(created_at, id)` ascending per stream,
  derived from the source itself, so an unchanged window yields identical
  batches; records outside the window are dropped before any batch exists.
- Configuration via `BALT_CONVERTKIT_API_KEY` through a pydantic-settings
  `ConvertKitSettings` class, with a constructor `api_key` override;
  the key is sent in the `X-Kit-Api-Key` header (v4 API-key auth — not
  `Authorization: Bearer`, which v4 reads as an OAuth token). HTTP stays
  standard-library `urllib` behind an injectable `transport=` seam — no SDK,
  so **no optional extra is needed** (ADR 0003 allows an extra only when a
  vendor SDK is genuinely required).
- `tests/test_convertkit_connector.py` covering the five mandated cases plus
  cursor pagination, boundary filtering, and deterministic ordering against
  a faked transport, plus a `_convertkit_contract_case` factory registered
  in `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/convertkit` — window-bounded extraction from the Kit v4 API:
  window semantics (half-open on `created_at`, exact boundaries despite the
  API's date-granularity filters), cursor pagination, fixed-schema
  projection and schema-drift rules, configuration, zero-row windows,
  deterministic ordering, and API failure translation.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract, so no SPEC.md edit is a task
  here.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the connector package itself. Core dependencies stay `pyarrow` +
  `pydantic-settings`; no optional extra is introduced because HTTP comes
  from the standard library (ADR 0003's extra mechanism is unused).
- **Files:** new `src/balt/connectors/convertkit/` (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_convertkit_connector.py`, and a `_convertkit_contract_case`
  factory in `tests/test_connector_contract_gate.py`. No changes to
  `contracts.py`, `testing.py`, or the writers; the contract gate discovers
  the connector structurally.
