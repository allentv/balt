# Proposal

## Why

Zendesk support data (tickets and the users behind them) is a common
lakehouse source for support and operations analytics, and balt has no
Zendesk source. Zendesk's Incremental Exports API already speaks in
time-windowed, cursor-paginated pages — exactly the shape balt windows
need — but no connector turns it into fixed-schema Arrow streams. This
change adds a connector that extracts window-bounded ticket and user
streams so pipelines can load Zendesk data into Iceberg, Delta, or flat
files.

## What Changes

- New connector package `src/balt/connectors/zendesk/` with the standard
  connector layout: `__init__.py` for public imports, implementation
  modules (`schemas.py`, `connector.py`), `README.md` documenting the
  connector, and `CHANGELOG.md` tracking revisions; `__init__.py` exports
  `ZendeskConnector`, implementing the structural Connector protocol.
- Two fixed streams declared as module-level `StreamSpec` constants in
  `schemas.py` (the postgres schema-as-code pattern — both resources have
  stable, documented shapes):
  - `tickets` — `id`, `created_at`, `updated_at`, `status`, `priority`,
    `subject`, `assignee_id`, `requester_id`, derived `event_date`.
  - `users` — `id`, `created_at`, `updated_at`, `name`, `email`, `role`,
    `active`, derived `event_date`.
  Both keyed on `event_date` (UTC date of `updated_at`) with
  `partition_by=("event_date",)` and the default `overwrite_partition`
  write mode; tz="UTC" on every timestamp.
- Extraction through the cursor-based Incremental Exports API:
  `GET /api/v2/incremental/tickets/cursor.json?start_time=<epoch of
  window.start>` and `/api/v2/incremental/users/cursor.json`, following
  `after_cursor` until the response reports `end_of_stream`, with the
  half-open `[start, end)` filter re-enforced client-side on each
  record's parsed `updated_at` and extraction stopping at the first record
  at or beyond `window.end`.
- Deduplication by `id` (incremental pages can repeat a record across a
  shared timestamp) and emission ordered by `(updated_at, id)` ascending
  so an unchanged window yields identical batches.
- Configuration via constructor `base_url`/`email`/`api_token` falling
  back to `BALT_ZENDESK_BASE_URL`, `BALT_ZENDESK_EMAIL`, and
  `BALT_ZENDESK_API_TOKEN` (HTTP Basic `"<email>/token:<api_token>"`),
  loaded through a `pydantic-settings` `BaseSettings` class
  (`ZendeskSettings`); HTTP via the standard library behind the
  `transport=` seam.
- Unit tests in `tests/test_zendesk_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus cursor pagination, early stop at
  the window end, and boundary filtering.
- A `_zendesk_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/zendesk`: window-bounded extraction of Zendesk ticket and
  user records through the incremental cursor export API, covering window
  semantics (including exact half-open boundaries), cursor pagination and
  stream termination, projection/schema drift, configuration,
  deterministic ordering, and API error behavior.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window rules as
  written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow, and this change adds
  no dependency: HTTP comes from the standard library, so no optional
  extra is needed (ADR 0003's extra mechanism is unused here).
- **Files:** new `src/balt/connectors/zendesk/` (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_zendesk_connector.py`, and a `_zendesk_contract_case`
  factory in `tests/test_connector_contract_gate.py`.
- **Dependencies:** unchanged — `pyarrow` + `pydantic-settings` only.
