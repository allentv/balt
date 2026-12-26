# Changelog — Iceberg connector

## Unreleased

- Initial release: window-bounded extraction from Iceberg tables (REST and
  SQL catalogs) with `BALT_ICEBERG_CATALOG` configuration, expression
  window filters, spec-driven projection, pre-scan schema-drift checks,
  UTC normalization, and deterministic primary-key ordering; reuses the
  `iceberg` install extra.
