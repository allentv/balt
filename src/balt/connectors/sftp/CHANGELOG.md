# Changelog — Sftp connector

Notable changes to `balt.connectors.sftp`, newest first.

## [Unreleased]

### Added

- Initial revision: `SftpConnector` / `SftpStream` with caller-declared
  directory bindings (`directory`/`pattern`/`format` over
  `parquet`/`jsonl`/`csv`), mtime-driven half-open window file selection
  with lexicographic ordering, projection onto the declared `StreamSpec`
  with zero-batch schema-drift validation, strictly read-only sessions over
  the lazily imported `paramiko` client (`pip install "balt-etl[sftp]"`),
  verified host keys via `RejectPolicy`, and `BALT_SFTP_*` configuration
  with constructor overrides.
