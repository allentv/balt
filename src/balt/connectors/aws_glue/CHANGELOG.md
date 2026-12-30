# Changelog — AWS Glue connector

Notable changes to `balt.connectors.aws_glue`, newest first.

## [Unreleased]

### Added

- Initial implementation: `AWSGlueConnector` extracting four fixed,
  window-bounded Data Catalog streams (`databases`, `tables`, `columns`,
  `partitions`) through the read-only `GetDatabases`/`GetTables`/
  `GetPartitions` APIs behind the `balt-etl[aws-glue]` extra (lazy `boto3`),
  with constructor/environment/SDK-chain configuration, `databases` scoping,
  `NextToken` pagination, half-open `ExtractWindow` filtering on each
  stream's catalog timestamp, spec-driven projection with zero-batch
  schema-drift validation, and deterministic batch ordering.
