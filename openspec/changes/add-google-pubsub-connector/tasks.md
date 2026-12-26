# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/google_pubsub/` with `__init__.py`
      re-exporting `GooglePubSubConnector`, `GooglePubSubStream`, plus
      `README.md`/`CHANGELOG.md` matching the kafka connector layout (no
      `schemas.py` — streams are caller-declared bindings, per design.md
      Decision 1) — verify the package imports (`python -c "from
      balt.connectors.google_pubsub import GooglePubSubConnector,
      GooglePubSubStream"`).
- [ ] 1.2 Declare `GooglePubSubStream(spec, subscription)` and the
      constructor `GooglePubSubConnector(*, streams: tuple[GooglePubSubStream,
      ...], project_id: str | None = None)` with duplicate/unknown
      stream-name rejection — verify with tests: unknown extract stream names
      raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the client lifecycle per design.md
      Decisions 8 and 10: `GooglePubSubSettings` (`pydantic-settings`,
      `env_prefix="BALT_GOOGLE_PUBSUB_"`, `BALT_GOOGLE_PUBSUB_PROJECT_ID`
      only), constructor `project_id` override, full-path subscriptions
      needing no project, bare names resolved through `subscription_path`
      with a config error naming `BALT_GOOGLE_PUBSUB_PROJECT_ID` when
      unresolved, lazy `google.cloud.pubsub_v1` import raising `ImportError`
      naming `balt-etl[google-pubsub]`, topic resolved via one read-only
      `get_subscription` call per extract, connection/API failures
      translated to chained `ConnectionError`s, client closed in
      `try/finally` on every path — verify with tests: env-only resolution,
      constructor overrides env, full path bypasses project, default/missing
      error names the env var, missing extra names `balt-etl[google-pubsub]`,
      closed on success and on failure.
- [ ] 2.2 Implement the windowed pull loop per design.md Decisions 3–4:
      `pull(subscription, max_messages=_PULL_MAX_MESSAGES)` until a response
      in which every message has `publish_time >= window.end` or
      `_MAX_CONSECUTIVE_EMPTY_PULLS` consecutive empties (no wall-clock in
      the stop rule), half-open `start <= publish_time < end` filtering,
      pre-window skip, missing `publish_time` raising naming stream/message
      id with zero batches — verify with tests: boundary messages kept/dropped
      at start and end, frontier response stops pulling, bounded-empty
      termination, pre-window response continues pulling, historical window
      independent of current time.
- [ ] 2.3 Implement envelope decode, release, and two-phase
      validate-then-emit per design.md Decisions 5–7: strict UTF-8 `data`
      decode with empty bytes → NULL, `attributes` as compact JSON object,
      `ordering_key` nullable, envelope projection including `topic` from
      `get_subscription`, JSON payload projection only when payload columns
      are declared (non-JSON or NULL data then raises), extra JSON keys never
      widen, declared column missing raises naming stream/column with zero
      batches, dedupe by `message_id`, rows sorted by
      `(publish_time, message_id)`, every collected `ack_id` released with
      `modify_ack_deadline(..., 0)` in `finally` before any batch exists and
      `acknowledge` never called, `from_pylist` slices of
      `_BATCH_ROWS = 10_000` — verify with tests: envelope populated per
      spec, payload projection and malformed-data errors, drift cases (added
      JSON key leaves the stream unchanged; missing declared column raises
      with zero batches), deterministic ordering under interleaved pulls,
      redelivered `message_id` emitted once, release called with all pulled
      `ack_id`s on success and on failure with zero `acknowledge` calls,
      batching at `_BATCH_ROWS = 2`.
- [ ] 2.4 Write `tests/test_google_pubsub_connector.py` with a fake
      subscriber covering the five mandated cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/service failure/malformed payload, schema
      drift) plus the frontier/empty termination, envelope/payload
      projection, config precedence, dedupe/ordering, and
      never-acknowledge/release assertions from tasks 2.1–2.3 — verify
      `pytest tests/test_google_pubsub_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register a `GooglePubSubConnector` factory
      (`_google_pubsub_contract_case`) in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the subscriber
      factory seam with a populated fake — verify the gate collects
      `GooglePubSubConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `google-pubsub = ["google-cloud-pubsub>=2.44"]` to
      `[project.optional-dependencies]`, add the extra to `all`, and add
      `"google-cloud-pubsub>=2.44"` to `dev` in `pyproject.toml` — verify
      the file parses and the extra name matches the missing-extra error.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/google_pubsub/README.md` (install
      `pip install "balt-etl[google-pubsub]"`, `BALT_GOOGLE_PUBSUB_PROJECT_ID`,
      Google application-default credentials and `PUBSUB_EMULATOR_HOST`,
      required subscription permissions — get, pull, and modify-ack-deadline
      rights — `GooglePubSubStream(spec, subscription)` binding, the fixed
      envelope columns and JSON payload projection, the read-only
      never-acknowledge/release guarantee with its rerun-determinism note
      for shared subscriptions, usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the README's
      usage snippet imports names that exist and names the env var
      implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
