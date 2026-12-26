# Proposal

## Why

Pardot (Salesforce Marketing Cloud Account Engagement) prospect and
opportunity data is a common lakehouse source for marketing and revenue
analytics, and balt has no Pardot source. The Account Engagement API v5 is
an sObject-style query API (object collections, explicit field lists,
server-side date filters, token pagination) that balt's connector contract
maps onto directly — this change adds a connector that turns those queries
into window-bounded record streams pipelines can load into Iceberg, Delta,
or flat files.

## What Changes

- New connector package `src/balt/connectors/pardot/` with the standard
  connector layout: `__init__.py` for public imports, implementation
  modules (`schemas.py`, `connector.py`), `README.md` documenting the
  connector, and `CHANGELOG.md` tracking revisions; `__init__.py` exports
  `PardotConnector`, implementing the structural Connector protocol.
- Caller-declared stream bindings mirroring the salesforce constructor
  shape: `objects={"<stream-name>": "<v5 object collection>"}` (e.g.
  `{"prospects": "prospects", "opportunities": "opportunities"}`), one
  `StreamSpec` per bound stream built from a single fixed generic record
  schema in `schemas.py` (`id`, `created_at`, `updated_at`, derived
  `event_date`, tz="UTC" timestamps, `partition_by=("event_date",)`,
  default `overwrite_partition`) — the sObject-style schema every v5 object
  collection shares, declared as code and never introspected.
- Queries against `GET https://pi.pardot.com/api/v5/objects/<collection>`
  with the required `fields` allow-list built from the declared columns,
  a server-side window filter on one allowlisted date field (`updatedAt`
  by default, `createdAt` as the alternative) using the documented
  `AfterOrEqualTo`/`Before` operators with second-precision ISO-8601
  offset literals, `orderBy=<date field> ASC`, and `limit=1000`; exact
  `[start, end)` filtering is re-enforced client-side on each parsed
  timestamp during batch construction.
- Pagination via the v5 page-token sequence: follow `nextPageToken` with
  only `fields` alongside it (the API rejects any other parameter with a
  token) until no token is returned; a full-size page that comes back
  without a token — the documented 100,000-record sequence cap — raises an
  actionable error instead of silently truncating the window.
- Configuration via constructor `access_token`/`business_unit_id` falling
  back to `BALT_PARDOT_ACCESS_TOKEN` and `BALT_PARDOT_BUSINESS_UNIT_ID`,
  loaded through a `pydantic-settings` `BaseSettings` class
  (`PardotSettings`); the Salesforce OAuth flow that mints the bearer
  token happens outside the connector (documented in the README); HTTP via
  the standard library behind the `transport=` seam.
- Unit tests in `tests/test_pardot_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus page-token pagination, the
  sequence-cap failure, and exact boundary filtering.
- A `_pardot_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/pardot`: window-bounded extraction of Account Engagement
  object records as fixed-schema streams, covering window semantics
  (including exact half-open boundaries), page-token pagination and the
  sequence cap, identifier validation, projection/schema drift,
  configuration, deterministic ordering, and API error behavior.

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
- **Files:** new `src/balt/connectors/pardot/` (`__init__.py`,
  `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_pardot_connector.py`, and a `_pardot_contract_case` factory
  in `tests/test_connector_contract_gate.py`.
- **Dependencies:** unchanged — `pyarrow` + `pydantic-settings` only.
