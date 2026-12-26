# Proposal

## Why

Webflow sites and CMS content are a core content-ops dataset, but balt has no
Webflow source: teams that load their site inventory, collection definitions,
and CMS items into a lakehouse must currently script the Data API themselves.
This change adds a Webflow connector covering the three reads that make up
that inventory.

## What Changes

- New connector package `src/balt/connectors/webflow/` with the standard
  connector layout: `__init__.py` for public imports, implementation modules
  (`schemas.py`, `connector.py`), `README.md`, and `CHANGELOG.md`;
  `__init__.py` exports `WebflowConnector`, implementing the structural
  Connector protocol.
- Three streams, all read-only:
  - `sites` — `GET https://api.webflow.com/v2/sites` (all sites the token can
    access).
  - `collections` — `GET /v2/sites/{site_id}/collections` (the configured
    site's collections).
  - `items` — `GET /v2/collections/{collection_id}/items` for every collection
    of the configured site, paginated with `offset`/`limit` (max 100 per
    page) and the response's `pagination` object, each row tagged with its
    `collection_id`.
- API version handling per the Webflow docs: versioning in current Data API
  v2 is explicit in the endpoint URI (`/v2/` production namespace vs
  `/beta/`); the v1 `accept-version`/`api_version` request headers were
  retired in 2022, so the connector pins the version by targeting `/v2/`
  paths and sending `Accept: application/json` (the verified header facts are
  recorded in design.md).
- Windows map to each stream's `last_updated` timestamp with an exact
  client-side half-open `[start, end)` filter (the item endpoint's date
  filters have no documented range semantics, so filtering is decided
  client-side).
- Fixed, explicit `pa.Schema` per stream (tz="UTC" timestamps, derived
  `event_date`, `partition_by=("event_date",)`, default
  `write_mode="overwrite_partition"`); item `fieldData` beyond the promoted
  `name`/`slug` is carried as one compact-JSON `field_data` column so one
  schema fits every collection.
- Configuration via constructor arguments falling back to
  `BALT_WEBFLOW_ACCESS_TOKEN` and `BALT_WEBFLOW_SITE_ID`, loaded through a
  `pydantic-settings` `BaseSettings` class (`WebflowSettings`); HTTP via the
  standard library with `Authorization: Bearer`.
- Unit tests in `tests/test_webflow_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases (populated, empty, idempotent rerun, error
  handling, schema drift), plus a `_webflow_contract_case` factory registered
  in `_FACTORIES` of `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/webflow` — window-bounded extraction of Webflow sites,
  collections, and CMS items as fixed-schema streams, covering window
  semantics (exact half-open boundaries on `last_updated`), offset/limit
  pagination, multi-collection item extraction, projection/schema drift,
  configuration, deterministic ordering, version pinning, and API error
  behavior.

### Modified Capabilities

(none — no existing requirement changes; SPEC.md is unchanged, the connector
is a conforming implementation of the existing `Connector` protocol and
`stream-schema-projection` rules.)

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector consumes the
  existing contract as written.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change adds only
  the connector package and its tests, and no optional extra is needed
  (stdlib HTTP; `pydantic-settings` is already a core dependency).
- **Code:** new files only — `src/balt/connectors/webflow/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_webflow_connector.py`, and a `_webflow_contract_case` factory
  in `tests/test_connector_contract_gate.py`. `contracts.py`, `testing.py`,
  writers, SPEC.md, and `pyproject.toml` are untouched.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  HTTP remains the standard library — no new dependency and no extra.
