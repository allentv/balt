# Proposal

## Why

Amplitude holds the raw event stream for product teams, but the only
programmatic path into a lakehouse is the Export API — balt has no Amplitude
source, so teams hand-roll scripts that slice hourly archives, decode zips,
and re-derive windowing and dedupe rules with every pipeline.

## What Changes

- New connector package `src/balt/connectors/amplitude/` with the standard
  layout (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`); `__init__.py` exports `AmplitudeConnector`, implementing
  the structural Connector protocol.
- One fixed-schema stream, `events`, extracted from Amplitude's Export API
  (`GET https://amplitude.com/api/2/export?start=YYYYMMDDTHH&end=YYYYMMDDTHH`),
  which returns a ZIP archive of gzip-compressed JSONL files.
- Window mapping: the Export API selects by `server_upload_time` in
  inclusive UTC hour slices, so `extract()` derives consecutive hour slices
  covering `[window.start, window.end)` solely from `ExtractWindow` and
  applies an exact half-open client-side filter on each event's
  `server_upload_time`; `event_time` (when the event actually happened) is
  carried as a column. An hour with no export files (HTTP 404) is empty, not
  an error.
- Fixed explicit `pa.Schema`: `event_time`, `server_upload_time` (both
  tz-aware UTC), `event_name`, nullable `user_id`/`device_id`/`uuid`,
  `session_id` (nullable int64, `-1` mapped to NULL), `platform`,
  `event_properties` and `user_properties` as compact JSON strings,
  `insert_id`; derived `event_date` (`date32`, from `server_upload_time`) as
  `partition_by=("event_date",)` with the default
  `write_mode="overwrite_partition"`.
- Configuration via constructor arguments falling back to
  `BALT_AMPLITUDE_API_KEY`, `BALT_AMPLITUDE_SECRET_KEY`, and the optional
  `BALT_AMPLITUDE_HOST` (default `https://amplitude.com`; EU projects use
  `https://analytics.eu.amplitude.com`), loaded through a `pydantic-settings`
  `BaseSettings` class; HTTP Basic auth and the ZIP/JSONL decoding use only
  the standard library.
- Unit tests in `tests/test_amplitude_connector.py` covering the five
  mandated cases with a faked transport serving sanitized fixtures, plus an
  `_amplitude_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/amplitude` — window-bounded extraction of raw Amplitude events
  as a fixed-schema stream, covering hour-slice window semantics (half-open,
  derived only from `ExtractWindow`), ZIP/JSONL payload handling, 404-as-
  empty-hour behavior, projection and schema-drift rules, configuration,
  deterministic ordering, zero-row windows, and API error behavior.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector is
  a conforming implementation of the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector implements the
  existing contract as written.
- **Package version in pyproject.toml: not affected.** Version bumps happen
  through the release workflow (one feature release covers all new
  connectors); this change adds no optional extra — HTTP Basic auth, ZIP,
  and gzip decoding are all standard-library — so `pyproject.toml` is
  untouched.
- **Files:** new `src/balt/connectors/amplitude/`
  (`__init__.py`, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`), new `tests/test_amplitude_connector.py`, and an
  `_amplitude_contract_case` factory in
  `tests/test_connector_contract_gate.py`. `contracts.py`, `testing.py`,
  writers, and `pyproject.toml` are untouched.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  no SDK or HTTP library is added.
