# Changelog — Workday connector

Notable changes to `balt.connectors.workday`, newest first.

## [Unreleased]

### Added

- Initial revision: `WorkdayConnector` with the `workers` stream from a
  Workday HCM RaaS custom report (`GET <report_url>?format=json`, whole-response
  `Report_Entry` parse, exact client-side half-open `Hire_Date` windowing,
  `(Hire_Date, Employee_ID)` deterministic ordering, 10,000-row batches), the
  standard connector layout (`__init__.py` re-exports, `schemas.py`,
  `connector.py`, `README.md`, `CHANGELOG.md`), configuration via
  `BALT_WORKDAY_REPORT_URL`/`BALT_WORKDAY_USERNAME`/`BALT_WORKDAY_PASSWORD`
  (constructor-first, https-only), HTTP Basic ISU auth, and a stdlib HTTP
  transport behind an injectable `transport=` seam.
