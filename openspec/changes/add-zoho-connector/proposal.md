# Proposal

## Why

Zoho CRM data (leads, contacts, accounts, deals) is a common lakehouse
source for revenue and marketing analytics, and balt has no Zoho source.
Zoho CRM's REST API is an sObject-style records API whose accounts are
spread across regional datacenters, and pipelines need window-bounded,
idempotent extraction that respects whichever datacenter their account
lives in. This change adds a connector that extracts window-bounded record
streams from the Zoho CRM search API so pipelines can load Zoho data into
Iceberg, Delta, or flat files.

## What Changes

- New connector package `src/balt/connectors/zoho/` with the standard
  connector layout: `__init__.py` for public imports, implementation
  modules (`schemas.py`, `connector.py`), `README.md` documenting the
  connector, and `CHANGELOG.md` tracking revisions; `__init__.py` exports
  `ZohoConnector`, implementing the structural Connector protocol.
- Caller-declared stream bindings mirroring the salesforce constructor
  shape: `modules={"<stream-name>": "<module API name>"}` (e.g.
  `{"leads": "Leads", "contacts": "Contacts"}`), one `StreamSpec` per
  bound stream built from one fixed generic record schema in `schemas.py`
  (`id`, `created_time`, `modified_time`, derived `event_date`, tz="UTC"
  timestamps, `partition_by=("event_date",)`, default
  `overwrite_partition`) — the system fields every Zoho module exposes,
  declared as code and never introspected.
- Queries against the V8 criteria search endpoint
  `GET {api_domain}/crm/v8/{module_api_name}/search` with a server-side
  datetime window predicate on one allowlisted field (`Modified_Time` by
  default, `Created_Time` as the alternative) using the documented
  `greater_equal`/`less_than` operators on percent-encoded ISO-8601
  literals, `approved=both` and `converted=both` so no record is silently
  hidden, and `per_page=200`/`page` pagination; exact `[start, end)`
  filtering is re-enforced client-side on each parsed timestamp during
  batch construction.
- Honest handling of the search endpoint's documented 2,000-record
  (`LIMIT_REACHED`) per-search cap: when a window's search would exceed
  it, the window is bisected on the filter timestamp and each sub-window
  is searched independently, so no records are silently truncated;
  records are deduplicated by `id` across pages/sub-windows and ordered by
  `(filter field, id)` client-side.
- Regional datacenter support: the API host comes from constructor
  `api_domain` or `BALT_ZOHO_API_DOMAIN` (default
  `https://www.zohoapis.com`; EU/IN/AU/JP/SA accounts use their regional
  `www.zohoapis.<tld>` domain), and the token from constructor
  `access_token` or `BALT_ZOHO_ACCESS_TOKEN`, loaded through a
  `pydantic-settings` `BaseSettings` class (`ZohoSettings`); requests
  authenticate with the `Zoho-oauthtoken` header. OAuth token acquisition
  happens outside the connector (documented in the README); HTTP via the
  standard library behind the `transport=` seam.
- Unit tests in `tests/test_zoho_connector.py` using
  `assert_connector_contract` with HTTP mocked against sanitized fixtures,
  covering the five required cases plus criteria encoding, page
  pagination, the 2,000-record cap bisection, and boundary filtering.
- A `_zoho_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/zoho`: window-bounded extraction of Zoho CRM module records
  as fixed-schema streams, covering window semantics (including exact
  half-open boundaries), criteria-search pagination and the
  2,000-record cap splitting, identifier validation, projection/schema
  drift, regional-datacenter configuration, deterministic ordering, and
  API error behavior.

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
- **Files:** new `src/balt/connectors/zoho/` (`__init__.py`, `schemas.py`,
  `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_zoho_connector.py`, and a `_zoho_contract_case` factory in
  `tests/test_connector_contract_gate.py`.
- **Dependencies:** unchanged — `pyarrow` + `pydantic-settings` only.
