# Changelog — Kafka connector

Notable changes to `balt.connectors.kafka`, newest first.

## [Unreleased]

### Added

- Initial implementation: `KafkaConnector` / `KafkaStream` with
  caller-declared stream bindings (no `schemas.py`), offset-bounded
  half-open window extraction via `offsets_for_times` + manual
  `assign()` (exhausted partitions skipped, partitions paused at
  `window.end`), the fixed envelope (`topic`, `partition`, `offset`,
  `timestamp`, `key`, `headers`, `value`) with JSON payload projection and
  zero-batch schema-drift validation, deterministic `(partition, offset)`
  ordering, strictly read-only consumption (no commits, unique per-extract
  `group.id`), `BALT_KAFKA_*` configuration with a `bootstrap_servers`
  override, lazy `confluent-kafka` import naming `balt-etl[kafka]`, and
  close-on-every-path consumer lifecycle.
