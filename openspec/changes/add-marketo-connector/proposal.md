# Proposal

## Why

Marketo Engage activity and lead data (email touches, program membership
activity, lead lifecycle fields) is a common lakehouse source for marketing
and revenue analytics, and balt has no Marketo source. Marketo exposes this
data only through its asynchronous Bulk Extract APIs — create a job, enqueue
it, poll, download a CSV — which no existing balt connector pattern covers.
This change adds a connector that turns that job lifecycle into
window-bounded, fixed-schema record streams so pipelines can load Marketo
data into Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/marketo/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md` documenting the connector, and
  `CHANGELOG.md` tracking revisions; `__init__.py` exports
  `MarketoConnector`, implementing the structural Connector protocol.
- Two fixed streams declared as module-level `StreamSpec` constants in
  `schemas.py` (the postgres schema-as-code pattern — both sources have
  stable, documented schemas):
  - `activities` — one row per lead activity from
    `POST /bulk/v1/activities/export/create.json` with the documented default
    activity fields (`marketoGUID`, `leadId`, `activityDate`,
    `activityTypeId`, `campaignId`, `primaryAttributeValueId`,
    `primaryAttributeValue`, `attributes`), window-bound by the required
    `filter.createdAt` DateRange; `event_date` derived from `activityDate`.
  - `leads` — one row per lead from
    `POST /bulk/v1/leads/export/create.json` with a fixed field list
    (`id`, `email`, `firstName`, `lastName`, `createdAt`, `updatedAt`),
    window-bound by one allowed date filter (`updatedAt` by default,
    `createdAt` as the allowlisted alternative); `event_date` derived from
    the configured date field.
- The full asynchronous job pattern per window segment: create the export
  job, enqueue it (a `Created` job never runs otherwise), poll
  `status.json` at the API's documented cadence until `Completed`, then
  download `file.json`; a `Failed` or timed-out job raises rather than
  emitting partial data.
- Windows wider than the APIs' 31-day DateRange limit are split into
  sequential sub-window jobs covering disjoint ranges, with records
  deduplicated by primary key and the half-open `[start, end)` filter
  re-enforced client-side on each parsed timestamp — the server-side range
  is only a coarse predicate.
- Deterministic emission: rows sorted by `(date field, primary key)`
  ascending before batching at 10,000 rows, so an unchanged window yields
  identical batches; CSV parsed with pyarrow's native CSV reader against the
  declared columns (declared column missing from the file header raises with
  zero batches; undeclared columns dropped).
- Configuration via constructor `base_url`/`access_token` falling back to
  `BALT_MARKETO_BASE_URL` and `BALT_MARKETO_ACCESS_TOKEN`, loaded through a
  `pydantic-settings` `BaseSettings` class (`MarketoSettings`); token
  acquisition (the `/identity/oauth/token` client-credentials exchange)
  happens outside the connector, documented in the README; HTTP via the
  standard library behind the `transport=` seam.
- Unit tests in `tests/test_marketo_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus the job lifecycle (create → enqueue →
  poll → file), 31-day window splitting, and boundary filtering.
- A `_marketo_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/marketo`: window-bounded extraction of Marketo activity and
  lead records through the Bulk Extract job lifecycle, covering window
  semantics (including exact half-open boundaries and windows wider than
  the 31-day filter limit), asynchronous job orchestration and failure
  translation, projection/schema drift, configuration, deterministic
  ordering, and API error behavior.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and window rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow, and this change adds no
  dependency at all: HTTP comes from the standard library and CSV parsing
  from the core `pyarrow` dependency, so no optional extra is needed (ADR
  0003's extra mechanism is unused here).
- **Files:** new `src/balt/connectors/marketo/` (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_marketo_connector.py`, and a `_marketo_contract_case` factory
  in `tests/test_connector_contract_gate.py`.
- **Dependencies:** unchanged — `pyarrow` + `pydantic-settings` only.
