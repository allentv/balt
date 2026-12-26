# Proposal

## Why

SFTP is a ubiquitous drop location for batch datasets (partner exports,
database dumps, application files), but balt has no file-source connector for
it: teams whose records land as parquet, JSONL, or CSV files on an SFTP
server must export manually before balt can load their data. This change adds
a connector that extracts window-bounded, fixed-schema record streams from
those files so pipelines can load SFTP data into Iceberg, Delta, or flat
files.

## What Changes

- New connector package `src/balt/connectors/sftp/` with the standard
  connector layout: `__init__.py` re-exporting `SftpConnector` and
  `SftpStream`, `connector.py`, `README.md`, `CHANGELOG.md` (no
  `schemas.py` — datasets on an SFTP server are arbitrary, so streams are
  caller-declared bindings following the neo4j/valkey pattern).
- `SftpConnector(*, streams: tuple[SftpStream, ...], ...)` implements the
  structural Connector protocol with file-set semantics: per stream,
  `listdir_attr` the bound directory, keep regular files whose `st_mtime`
  falls in the half-open UTC window `[start, end)`, sort the survivors by
  filename, parse each file per the stream's declared `format`
  (`parquet` | `jsonl` | `csv`), validate every declared column before any
  batch is emitted, project onto `StreamSpec.schema`, and emit 10,000-row
  batches in file order. A declared column missing from any in-window file
  raises naming the stream and column with zero batches; source columns not
  declared are dropped.
- Configuration via `BALT_SFTP_HOST`, `BALT_SFTP_PORT`,
  `BALT_SFTP_USERNAME`, `BALT_SFTP_PASSWORD`, `BALT_SFTP_PRIVATE_KEY`,
  `BALT_SFTP_PRIVATE_KEY_PASSPHRASE`, and `BALT_SFTP_KNOWN_HOSTS` with
  constructor overrides; config errors name the environment variable that
  was missing or invalid, and credentials are never hardcoded. Host keys
  are verified (no auto-add policy).
- The standard Python SSH/SFTP library (`paramiko` 5.1.0) ships behind a
  new `sftp` optional extra added to `[project.optional-dependencies]`,
  `all`, and `dev`; missing-extra errors name `balt-etl[sftp]` (ADR 0003).
  The connector is strictly read-only: it lists and reads files and never
  writes, moves, or deletes remote files.
- Unit tests in `tests/test_sftp_connector.py` using
  `assert_connector_contract` with a faked SFTP client, covering the five
  required cases plus mtime window boundaries, deterministic file ordering,
  format dispatch (parquet/jsonl/csv), configuration precedence, host-key
  and connection failure translation, and batching, plus an
  `SftpConnector` factory registered in the contract gate.

## Capabilities

### New Capabilities

- `connectors/sftp` — window-bounded extraction from datasets on an SFTP
  server: mtime-driven file selection, format dispatch and projection rules,
  configuration and authentication, zero-row streams, deterministic reruns,
  host-verification and failure translation, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a
  conforming implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the optional `sftp` extra to `[project.optional-dependencies]`, `all`,
  and `dev` (dev ships every driver today) and the connector package.
- **Files:** new `src/balt/connectors/sftp/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`),
  `tests/test_sftp_connector.py`, the `_FACTORIES` entry in
  `tests/test_connector_contract_gate.py`, and the `sftp` extra lines in
  `pyproject.toml`.
- **Dependencies:** core stays `pyarrow` + `pydantic-settings`; the
  `paramiko` client is a lazy optional extra.
