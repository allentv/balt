# Tasks

## 1. Scaffold, configuration, and docs

- [x] 1.1 Create the folder `src/balt/connectors/onesignal/` with the
      required layout — `__init__.py` (public re-exports of
      `OnesignalConnector` and the declared `StreamSpec`s),
      `schemas.py`, `connector.py`, `README.md`, `CHANGELOG.md`:
      `schemas.py` holds the module-level fixed `pa.Schema`/`StreamSpec`
      constants for `devices` and `notifications` (tz="UTC" timestamps,
      derived `event_date` date32, `partition_by=("event_date",)`,
      default `overwrite_partition`) and `connector.py` holds
      `OnesignalConnector` with a module docstring documenting the export
      and messages endpoints, `Authorization: Key` auth, and env vars —
      verify all five files exist,
      `python -c "from balt.connectors.onesignal import OnesignalConnector"`
      succeeds, and `StreamSpec` construction raises on non-UTC
      timestamps
- [x] 1.2 Map environment configuration to a `pydantic-settings`
      `BaseSettings` class (`OnesignalSettings`: `app_id` ↔
      `BALT_ONESIGNAL_APP_ID`, `rest_api_key` ↔
      `BALT_ONESIGNAL_REST_API_KEY`, every field carrying a description
      naming its variable) and implement config resolution,
      constructor-overrides-environment precedence, missing-value errors
      naming the `BALT_...` variable, `streams()`, and unknown-stream
      lookup — verify with tests: settings construct directly from env,
      env used when constructor omits, constructor overrides env, missing
      config names the variable, unknown stream lists configured names
- [x] 1.3 Write `README.md` documenting both endpoints and their window
      mappings (devices: async CSV export → poll → download, client-side
      `[start, end)` on `created_at`; notifications: `time_offset` cursor
      seeded one millisecond before `window.start`, ascending
      `send_after`, early stop at `window.end`), the operational
      constraints (one export per account, ~2,000 rec/sec generation,
      3-day file expiry, 403 disabled exports, API-sent messages retained
      30 days, Journey messages never returned), `Authorization: Key`
      auth and both `BALT_ONESIGNAL_*` variables in an `## Environment
      variables` table (variable, purpose, required, constructor
      override), the `devices` and `notifications` stream schemas, and an
      `## API reference` section linking
      `https://documentation.onesignal.com/reference/csv-export` and
      `https://documentation.onesignal.com/reference/view-messages`, plus
      a usage example showing `extract()` called with an `ExtractWindow`
      — verify: the table names each environment variable implemented in
      task 1.2 and the example imports names that exist — and seed
      `CHANGELOG.md` with the initial revision entry (endpoints, streams,
      and layout introduced by this change)

## 2. Transport and the devices export lifecycle

- [x] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg) and the devices export
      lifecycle per design.md Decision 2: `POST /players/csv_export?app_id=...`
      with an empty JSON body and `Authorization: Key <key>`, poll the
      returned `csv_file_url` while it answers 404 `NoSuchKey` (poll
      pacing injected as a sleeper so tests never sleep), download the
      gzip CSV when ready, and `csv.DictReader` parse keyed by the header
      row — verify with tests: export → pending polls → download happy
      path, concurrent-export 400 naming the condition, disabled-export
      403, download failure raising with status, and all failures emit
      zero batches
- [x] 2.2 Implement devices windowing per design.md Decision 3:
      gzip magic sniffing, projection onto the declared CSV columns,
      epoch-seconds `created_at`/`last_active` → tz-aware UTC,
      `t`/`f` → bool, exact client-side half-open filter on `created_at`
      (bounds only from `ExtractWindow`), declared column missing from
      the header raising naming stream/column with zero batches,
      deterministic sort by (`created_at`, `id`) with NULLs first,
      buffer-then-emit in `_BATCH_ROWS = 10_000` slices — verify with
      tests: half-open boundaries at `start - 1 s`, `start`, and `end`,
      extra CSV columns dropped, missing declared header column raises
      with zero batches, header-only CSV yields zero batches with
      `spec.schema`, batching at `_BATCH_ROWS = 2`

## 3. Notifications cursor extraction

- [x] 3.1 Implement notification pagination per design.md Decision 4:
      seed `time_offset` with `window.start` minus one millisecond as ISO
      8601, follow opaque `next_time_offset` cursors verbatim, stop at
      the first empty page or the first message with
      `send_after >= window.end`, re-check every row against the exact
      half-open `[start, end)` on `send_after` (ISO 8601 → tz-aware UTC),
      raise naming the message id when `send_after` is missing — verify
      with tests: a message exactly at `window.start` is emitted (seed
      exclusion rule), messages at/after `window.end` stop the walk,
      cursor pages are requested in sequence with `limit=50` and no
      `offset` parameter, and missing `send_after` raises with zero
      batches
- [x] 3.2 Implement notification projection per design.md Decisions 4–5:
      declared fields only (`id`, `name`, `title` ← `headings.en`,
      `body` ← `contents.en`, `send_after`, `queued_at`, `successful`,
      `failed`, `errored`, `clicked`, derived `event_date`), undeclared
      message fields (images, segmentation, delivery stats) dropped,
      declared field missing from an object raising naming stream/field
      with zero batches, deterministic sort by (`send_after`, `id`) with
      NULLs first, `_BATCH_ROWS` slicing — verify with tests: projection
      matches `spec.schema`, drift (added field unchanged; declared field
      missing raises with zero batches), failure on a later page emits
      zero batches, batching at `_BATCH_ROWS = 2`
- [x] 3.3 Write `tests/test_onesignal_connector.py` covering the five
      mandated cases — populated window via
      `assert_connector_contract(OnesignalConnector(...), window)` on
      both streams, empty window (zero-row extract with `spec.schema`),
      idempotent rerun (identical batches in identical order), error
      handling (401 naming the rejected key, export 400/403, malformed
      CSV), and schema drift (added source field unchanged; declared
      column/field missing raises with zero batches) — verify
      `pytest tests/test_onesignal_connector.py` passes

## 4. Contract gate

- [x] 4.1 Implement HTTP error translation per design.md Decision 7
      (status, endpoint, body snippet; the REST key never echoed) and
      register an `OnesignalConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, injecting a fake transport
      with fixture data for the canonical window — verify each failure
      mode's message in tests and that the gate collects
      `OnesignalConnector` with a passing canonical-window contract

## 5. Verification gates

- [x] 5.1 `ruff check src tests` passes.
- [x] 5.2 `pyrefly check src tests` passes.
- [x] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/onesignal/spec.md`.
