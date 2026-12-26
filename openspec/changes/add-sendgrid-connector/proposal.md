# Proposal

## Why

SendGrid is one of the most common email-sending platforms, and its Email
Activity, Stats, and Suppression data are exactly what teams want loaded
into their lakehouse next to the rest of their pipeline data. balt has no
SendGrid source today, so that record must be exported with ad-hoc scripts.
This change adds a window-bounded SendGrid connector.

## What Changes

- Add a `sendgrid` source connector that extracts window-bounded streams
  from the v3 API (`https://api.sendgrid.com`; EU accounts via
  `https://api.eu.sendgrid.com`): request bounds derive solely from
  `ExtractWindow`, pagination is followed until exhausted, and every record
  is re-checked against the half-open interval `[start, end)` on the
  stream's window timestamp, so reruns of an unchanged account are
  identical.
- Three fixed-schema streams declared as module-level `StreamSpec`
  constants in `schemas.py` (the postgres house pattern):
  - `messages` — `GET /v3/messages` with a
    `query=last_event_time BETWEEN TIMESTAMP … AND TIMESTAMP …` filter and
    `limit=1000`. The endpoint has **no offset/cursor pagination**, so when
    a query returns exactly `limit` rows the connector recursively bisects
    the query's time sub-range and only emits from leaves that fit, giving
    complete window coverage; windowed on `last_event_time`.
  - `stats` — `GET /v3/stats?aggregated_by=day&start_date=…&end_date=…`
    with the date range derived from the window; one row per UTC day, so
    the window timestamp is the date at 00:00 UTC and rows are re-checked
    against `[start, end)` client-side; the declared metric columns are
    flattened from `stats[0].metrics`.
  - `bounces` (suppressions) — `GET /v3/suppression/bounces` with
    inclusive `start_time`/`end_time` (epoch seconds derived from the
    window) and `limit=500`/`offset` pagination; windowed on `created`,
    re-checked client-side because the API's bounds are inclusive at both
    ends.
- Deterministic emission ordered by `(last_event_time, msg_id)`,
  `(date)`/metric rows in date order, and `(created, email)` respectively,
  derived from the source itself, so an unchanged window yields identical
  batches.
- Configuration via `BALT_SENDGRID_API_KEY` (sent as
  `Authorization: Bearer …`) through a pydantic-settings `SendGridSettings`
  class with constructor overrides, plus optional `BALT_SENDGRID_BASE_URL`
  for EU regional accounts; HTTP stays standard-library `urllib` behind an
  injectable `transport=` seam — no SDK, so **no optional extra is needed**
  (ADR 0003 allows an extra only when a vendor SDK is genuinely required).
- `tests/test_sendgrid_connector.py` covering the five mandated cases plus
  time-slicing completeness, boundary inclusivity, offset pagination, metric
  projection, and deterministic ordering against a faked transport, plus a
  `_sendgrid_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/sendgrid` — window-bounded extraction from the SendGrid
  Messages, Stats, and Suppression APIs: window semantics (half-open on
  `last_event_time`/day-start/`created`, window-derived query bounds),
  pagination (offset paging and time-slicing in place of the Messages
  endpoint's missing offset), fixed-schema projection and schema-drift
  rules, configuration (Bearer API key, regional base URL), zero-row
  windows, deterministic ordering, and API failure translation.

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
- **Files:** new `src/balt/connectors/sendgrid/` (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_sendgrid_connector.py`, and a `_sendgrid_contract_case`
  factory in `tests/test_connector_contract_gate.py`. No changes to
  `contracts.py`, `testing.py`, or the writers; the contract gate discovers
  the connector structurally.
