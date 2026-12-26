# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/marketo/` with `__init__.py`
      re-exporting `MarketoConnector` and the `StreamSpec`s, `schemas.py`
      holding the module-level fixed specs for `activities`
      (marketoGUID/leadId/activityDate/activityTypeId/campaignId/
      primaryAttributeValueId/primaryAttributeValue/attributes + derived
      `event_date`, tz="UTC" timestamps, non-empty primary key
      `marketoGUID`, `partition_by=("event_date",)`, default
      `overwrite_partition`) and `leads` (id/email/firstName/lastName/
      createdAt/updatedAt + derived `event_date`, primary key `id`), plus
      `connector.py`, `README.md`, `CHANGELOG.md` matching the salesforce
      layout (per design.md Decisions 2 and 9) — verify the package imports
      (`python -c "from balt.connectors.marketo import MarketoConnector"`)
      and `StreamSpec` construction rejects non-UTC timestamps and an empty
      primary key.
- [ ] 1.2 Implement config resolution and stream lookup: `MarketoSettings`
      (`pydantic-settings`; `BALT_MARKETO_BASE_URL`,
      `BALT_MARKETO_ACCESS_TOKEN`, field descriptions naming each
      variable), constructor `base_url`/`access_token` overrides, the
      fixed `activities`/`leads` stream set, the `date_field` allowlist
      (`updatedAt` default, `createdAt`) for `leads`, and unknown-stream
      rejection — verify with tests: env used when the constructor omits
      values, constructor overrides env, missing config names the `BALT_`
      variable, a `date_field` outside the allowlist raises naming the
      value, and an unknown stream raises listing `activities` and `leads`.

## 2. Windowed extraction

- [ ] 2.1 Implement the injectable transport seam (stdlib `urllib`
      default, `transport=` constructor arg, `sleep=` seam defaulting to
      `time.sleep`) and the asynchronous job lifecycle per design.md
      Decision 5: Bearer-authenticated `create.json` POST, `enqueue.json`
      POST (never skipped), `status.json` polling every
      `_POLL_INTERVAL_SECONDS = 60` until `Completed`, `Failed` → error
      naming the export id, `_JOB_TIMEOUT_SECONDS = 3600` exceeded → error
      naming the export id, then `file.json` download into memory — verify
      with tests asserting the exact call order
      create→enqueue→status→file, that a `Failed` job raises with zero
      batches, that a never-completing job raises at the timeout with zero
      batches (timeout shrunken in the test), and that no sleep occurs
      against the fake `sleep`.
- [ ] 2.2 Implement window binding and sub-window splitting per design.md
      Decisions 3–4: `filter.createdAt` DateRange for `activities`,
      the allowlisted date filter for `leads`, start floored / end ceiled
      to whole seconds formatted ISO-8601 without milliseconds, windows
      wider than 31 days split into gap-free sequential sub-window jobs
      (one in flight at a time), primary-key dedupe across sub-windows, and
      the exact client-side half-open `[start, end)` filter on parsed
      timestamps — verify with tests: boundary records kept at `start` and
      dropped at `end`, a 65-day window issues sub-window jobs whose
      server-side filters each span ≤31 days and collectively cover the
      range, a record on a sub-window boundary is emitted once, and a
      historical window is independent of current time.
- [ ] 2.3 Implement CSV parse, projection, and deterministic emission per
      design.md Decisions 6–7: `pa.csv.read_csv` with declared column
      types, declared-columns-only selection, Marketo literal `null` →
      NULL (quoted `"null"` stays a string), header validated against the
      declared columns before any batch (declared column missing raises
      naming stream/column with zero batches; undeclared file columns
      dropped; header-only or zero-byte file is a zero-row result), rows
      sorted by `(window date field, primary key)` ascending, batches of
      `_BATCH_ROWS = 10_000` with schema exactly `spec.schema` — verify
      with tests: drift both ways (added file column leaves the stream
      unchanged; declared column missing raises with zero batches),
      malformed file raises before any batch, deterministic ordering,
      exact timestamps/`event_date` round-trip, and batching at
      `_BATCH_ROWS = 2`.
- [ ] 2.4 Write `tests/test_marketo_connector.py` with a fake transport
      covering the five mandated cases (populated window via
      `assert_connector_contract(MarketoConnector(...), window)`, empty
      window, idempotent rerun, error handling for rejected credentials /
      failed job / malformed payload, schema drift) plus the lifecycle,
      split, dedupe, config-precedence, unknown-stream, and batching
      assertions from tasks 2.1–2.3 — verify `pytest
      tests/test_marketo_connector.py` passes.

## 3. Contract gate

- [ ] 3.1 Register a `MarketoConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, injecting the fake
      transport and no-op sleep with a populated export file — verify the
      gate collects `MarketoConnector` and its canonical-window contract
      passes.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/marketo/README.md` (install note —
      no extra required, `BALT_MARKETO_BASE_URL`/`BALT_MARKETO_ACCESS_TOKEN`
      environment variables with constructor overrides, the client-credentials
      token exchange happening outside the connector, the `activities` and
      `leads` stream schemas and `date_field` allowlist, the async job
      lifecycle and 31-day window splitting, usage snippet with
      `ExtractWindow`, and an `## API reference` section linking the Bulk
      Activity Extract, Bulk Lead Extract, Bulk Extract, and Authentication
      docs) and seed `CHANGELOG.md` with the initial revision entry —
      verify the README's usage snippet imports names that exist and names
      the env vars implemented in task 1.2.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.

## Workflow follow-up

- Archive the change after review (`openspec archive`) and confirm the
  delta landed in `openspec/specs/connectors/marketo/spec.md`.
