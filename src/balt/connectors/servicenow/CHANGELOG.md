# Changelog — ServiceNow connector

Notable changes to `balt.connectors.servicenow`, newest first.

## [Unreleased]

### Added

- Initial revision: `ServiceNowConnector` with the fixed `incident`,
  `change_request`, and `sys_user` streams from
  `GET https://<instance>/api/now/table/{table}` (encoded-query pre-filter on
  `sys_created_on` with exact client-side half-open re-checking, empty-page
  offset pagination, deterministic `(sys_created_on, sys_id)` batching), the
  standard connector layout (`__init__.py` re-exports, `schemas.py`,
  `connector.py`, `README.md`, `CHANGELOG.md`), HTTP basic configuration via
  `BALT_SERVICENOW_INSTANCE`/`BALT_SERVICENOW_USERNAME`/
  `BALT_SERVICENOW_PASSWORD`, and a stdlib HTTP transport (GET-only) behind
  an injectable `transport=` seam.
