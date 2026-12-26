# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/zoom/` with `__init__.py`
      re-exporting `ZoomConnector` and the three spec constants
      (`ZOOM_USERS_SPEC`, `ZOOM_MEETINGS_SPEC`, `ZOOM_RECORDINGS_SPEC`),
      plus `schemas.py` declaring the three frozen `StreamSpec` constants
      (fixed house-schema pattern per design.md Decision 1; tz="UTC" on
      every timestamp field, `write_mode="overwrite_partition"` keyed on
      each stream's window column), and `README.md`/`CHANGELOG.md`
      matching the slack connector layout — verify the package imports
      (`python -c "from balt.connectors.zoom import ZoomConnector,
      ZOOM_USERS_SPEC, ZOOM_MEETINGS_SPEC, ZOOM_RECORDINGS_SPEC"`) and
      each spec validates at construction.
- [ ] 1.2 Declare the constructor `ZoomConnector(*, access_token=None)`
      exposing `name = "zoom"` and `streams()` returning the three
      declared specs, with unknown stream-name rejection — verify with
      tests: unknown extract stream names raise listing `users`,
      `meetings`, `recordings`.

## 2. Connector implementation

- [ ] 2.1 Implement config and HTTP transport per design.md Decisions
      2–3: `ZoomSettings` (`pydantic-settings`; `BALT_ZOOM_ACCESS_TOKEN`),
      constructor `access_token` override, missing token raising an error
      naming `BALT_ZOOM_ACCESS_TOKEN`, `Authorization: Bearer` header on
      every request, stdlib `urllib` behind an injectable `transport=`
      seam, non-2xx translated to errors including the HTTP status, the
      endpoint, and Zoom's error `message` from the body, malformed JSON
      raising an actionable parse error — verify with tests: env-only
      resolution, constructor overrides env, missing token names
      `BALT_ZOOM_ACCESS_TOKEN`, 401 includes status and endpoint,
      malformed payload raises instead of emitting batches, bearer header
      present on recorded requests.
- [ ] 2.2 Implement the `users` stream per design.md Decision 4:
      `GET /users` at `page_size=300` following `next_page_token` to
      exhaustion, ISO-8601 timestamps parsed to tz-aware UTC, missing
      required `created_at` raising naming stream and record identity with
      zero batches — verify with tests: multi-page pagination, half-open
      boundary rows, empty window yields zero batches with the declared
      schema, historical window independent of current time.
- [ ] 2.3 Implement the `meetings` stream per design.md Decision 4:
      enumerate active users via `GET /users`, then
      `GET /users/{id}/meetings?type=scheduled` per user at
      `page_size=300` with token pagination, windowed client-side on
      `created_at` — verify with tests: meetings from two users emitted,
      a user with no matching records contributes nothing, pagination per
      user, half-open boundary rows.
- [ ] 2.4 Implement the `recordings` stream per design.md Decisions 4–5:
      enumerate active users, slice the window into non-overlapping
      yyyy-mm-dd `from`/`to` day ranges of at most one month each derived
      solely from `ExtractWindow`, request each range with token
      pagination, flatten one row per `recording_files[]` entry with its
      parent meeting context, enforce the exact half-open filter on
      `recording_start` client-side, deduplicate by `(recording_start,
      uuid, recording_type, file_type)` — verify with tests: window wider
      than one month issues covering day ranges, chunk boundaries derive
      from the window (never wall clock), an over-covered recording is
      emitted once, half-open boundary rows, flattened envelope fields
      populated.
- [ ] 2.5 Implement two-phase validate-then-emit per design.md Decisions
      7–8: collect all rows, pre-validate declared fields (field absent
      from every row of a non-empty extraction raises naming stream and
      field with zero batches; per-record optional keys such as `agenda`
      emit `NULL`), sort per stream (`(created_at, id)` users;
      `(created_at, user_id, id)` meetings; `(recording_start, uuid,
      recording_type, file_type)` recordings), `from_pylist` slices of
      `_BATCH_ROWS = 10_000` — verify with tests: drift cases (extra
      response fields never widen; declared field absent from every record
      raises with zero batches; record-level sparsity → `NULL`),
      deterministic order under shuffled input, batching at
      `_BATCH_ROWS = 2`.
- [ ] 2.6 Write `tests/test_zoom_connector.py` with a faked transport
      covering the five mandated cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing token/401/malformed payload, schema drift) plus
      the pagination, enumeration, date-chunking, boundary, ordering,
      config precedence, and batching assertions from tasks 2.1–2.5 —
      verify `pytest tests/test_zoom_connector.py` passes.

## 3. Contract gate

- [ ] 3.1 Register a `ZoomConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the
      transport seam with populated canned responses for all three
      streams — verify the gate collects `ZoomConnector` and its
      canonical-window contract passes.
- [ ] 3.2 Confirm no `pyproject.toml` change is needed: the connector is
      stdlib-HTTP only (per design.md Decision 2, no optional extra) —
      verify `git diff pyproject.toml` is empty for this change.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/zoom/README.md`
      (`BALT_ZOOM_ACCESS_TOKEN` and how to mint a server-to-server OAuth
      token, the three streams and their window columns, per-user
      enumeration and the `type=scheduled` meetings limitation, the
      recordings date-chunking behavior, usage snippet with
      `ExtractWindow`) and seed `CHANGELOG.md` with the initial revision
      entry — verify the README's usage snippet imports names that exist
      and names the env var implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
