# Changelog — Segment connector

Notable changes to `balt.connectors.segment`, newest first.

## [Unreleased]

### Added

- Initial implementation: `SegmentConnector` (Tracking Plan retrieval model)
  with the fixed `tracking_plans` stream and caller-bound rules streams
  (`plans={"<stream>": "<plan id>"}`), `updatedAt` half-open window filtering,
  required-count opaque-cursor pagination, canonical-JSON `json_schema`
  column, deterministic ordering, `BALT_SEGMENT_ACCESS_TOKEN` configuration
  with constructor-first precedence, stdlib `urllib` transport behind a
  `transport=` seam, and actionable error translation (401/403 causes, 429
  with no in-process retry, chained `ConnectionError`, wrong-shape bodies
  naming the endpoint) — plus the five-case test suite in
  `tests/test_segment_connector.py` and the contract-gate case in
  `tests/contract_cases/segment.py`.
