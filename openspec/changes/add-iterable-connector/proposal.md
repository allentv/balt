# Proposal

## Why

Iterable holds campaign metadata and merchandising-style catalog data that
teams want versioned in their lakehouse, but balt has no Iterable source:
today the only path is manual CSV export from the Iterable UI. This change
adds a window-bounded Iterable connector over the Catalog and campaign
listing APIs.

## What Changes

- Add an `iterable` source connector that extracts window-bounded streams
  from Iterable's REST API (`https://api.iterable.com`, EU projects via
  `https://api.eu.iterable.com`): request bounds derive solely from
  `ExtractWindow`, pages are followed until exhausted (or past the window
  end), and every record is re-checked against the half-open interval
  `[start, end)` on the stream's window timestamp, so reruns of an unchanged
  project are identical.
- Two fixed-schema streams declared as module-level `StreamSpec` constants
  in `schemas.py` (the postgres house pattern):
  - `campaigns` — `GET /api/campaigns` with `pageSize` up to 1000 and
    `sort=+createdAt` ascending, following `nextPageUrl`; windowed on
    `createdAt` (epoch ms), paging stops early once a page lies entirely at
    or after `window.end`.
  - `catalog_items` — `GET /api/catalogs/{catalogName}/items` with
    `page`/`pageSize` pagination; one stream per caller-bound catalog name
    (the slack channel-binding shape), windowed on `lastModified` (epoch
    ms), filtered client-side because the endpoint exposes no time filter.
- Deterministic emission ordered by `(createdAt, id)` for `campaigns` and
  `itemId` for `catalog_items`, derived from the source itself, so an
  unchanged window yields identical batches.
- Configuration via `BALT_ITERABLE_API_KEY` (sent in the `Api-Key` header)
  through a pydantic-settings `IterableSettings` class with constructor
  overrides, plus optional `BALT_ITERABLE_BASE_URL` for the EU data
  center; HTTP stays standard-library `urllib` behind an injectable
  `transport=` seam — no SDK, so **no optional extra is needed** (ADR 0003
  allows an extra only when a vendor SDK is genuinely required).
- `tests/test_iterable_connector.py` covering the five mandated cases plus
  pagination/early-stop, catalog binding, boundary filtering, and
  deterministic ordering against a faked transport, plus an
  `_iterable_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/iterable` — window-bounded extraction from the Iterable
  Catalog and campaign listing APIs: window semantics (half-open on
  `createdAt`/`lastModified`, early page stop), pagination, caller-bound
  catalog streams, fixed-schema projection and schema-drift rules,
  configuration (API key header, regional base URL), zero-row windows,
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
- **Files:** new `src/balt/connectors/iterable/` (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_iterable_connector.py`, and an `_iterable_contract_case`
  factory in `tests/test_connector_contract_gate.py`. No changes to
  `contracts.py`, `testing.py`, or the writers; the contract gate discovers
  the connector structurally.
