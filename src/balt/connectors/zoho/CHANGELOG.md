# Changelog — Zoho connector

Notable changes to `balt.connectors.zoho`, newest first.

## [Unreleased]

### Added

- Initial release: `ZohoConnector` extracting window-bounded,
  fixed-schema per-module record streams from
  `GET {api_domain}/crm/v8/{module_api_name}/search` (V8 criteria search)
  with datetime window binding on `Modified_Time`/`Created_Time`,
  percent-encoded criteria (`%3A`/`%2B` literals), `approved=both` /
  `converted=both` state coverage, `per_page`/`page` pagination, the
  documented 2,000-record cap handled by whole-second window bisection with
  `id` dedupe, exact half-open `[start, end)` boundary filtering, and
  deterministic `(date field, id)` ordering. Streams bind per module via
  `modules={"<stream-name>": "<module API name>"}`, so each configured
  module gets its own record stream on the fixed generic system-field schema
  (`id`, `created_time`, `modified_time`, derived `event_date`). Regional
  datacenter support: configuration comes from
  `BALT_ZOHO_API_DOMAIN`/`BALT_ZOHO_ACCESS_TOKEN` with constructor
  overrides (default domain `https://www.zohoapis.com`); HTTP stays
  standard library behind an injectable `transport=` seam. Standard
  connector layout introduced: `__init__.py` (public re-exports),
  `schemas.py`, `connector.py`, `README.md`, and `CHANGELOG.md`.
- Environment configuration composed with `ZohoSettings`, a
  `pydantic-settings` `BaseSettings` class: `api_domain` maps to
  `BALT_ZOHO_API_DOMAIN` (defaulting to the US datacenter),
  `access_token` maps to `BALT_ZOHO_ACCESS_TOKEN`, each field description
  names its variable, and explicit constructor values still win over the
  environment.
