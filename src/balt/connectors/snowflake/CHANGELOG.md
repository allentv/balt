# Changelog — Snowflake connector

## Unreleased

- Initial release: window-bounded extraction over the Snowflake SQL surface
  with `BALT_SNOWFLAKE_*` settings and constructor overrides, spec-driven
  projection, parameterized half-open windows, deterministic `ORDER BY`
  reruns, 10,000-row batches, and the `snowflake` install extra (per ADR
  0003).
