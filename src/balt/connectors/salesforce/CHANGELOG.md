# Changelog — Salesforce connector

Notable changes to `balt.connectors.salesforce`, newest first.

## [Unreleased]

### Added

- Initial release: `SalesforceConnector` extracting window-bounded,
  fixed-schema per-object record streams from
  `GET {instance_url}/services/data/v68.0/query` (API version pinned to
  v68.0) with SOQL window binding on `LastModifiedDate`/`CreatedDate`,
  query-locator (`nextRecordsUrl`) pagination, exact half-open `[start, end)`
  boundary filtering, and deterministic `<date_field> ASC, Id ASC` ordering.
  Streams bind per sObject via `objects={"<stream-name>": "<sObject API name>"}`,
  so each configured object gets its own record stream. Configuration comes
  from `BALT_SALESFORCE_INSTANCE_URL`/`BALT_SALESFORCE_ACCESS_TOKEN` with
  constructor overrides; HTTP stays standard library behind an injectable
  `transport=` seam. Standard connector layout introduced: `__init__.py`
  (public re-exports), `schemas.py`, `connector.py`, `README.md`, and
  `CHANGELOG.md`.
- Environment configuration composed with `SalesforceSettings`, a
  `pydantic-settings` `BaseSettings` class: `instance_url` maps to
  `BALT_SALESFORCE_INSTANCE_URL`, `access_token` maps to
  `BALT_SALESFORCE_ACCESS_TOKEN`, each field description names its variable,
  and explicit constructor values still win over the environment.
