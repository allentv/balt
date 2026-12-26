# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/aws_sqs/` with `__init__.py`
      re-exporting `AWSSqsConnector`, `AWSSqsStream`, plus
      `README.md`/`CHANGELOG.md` matching the neo4j connector layout (no
      `schemas.py` — streams are caller-declared bindings, per design.md
      Decision 1) — verify the package imports (`python -c "from
      balt.connectors.aws_sqs import AWSSqsConnector, AWSSqsStream"`).
- [ ] 1.2 Declare `AWSSqsStream(spec, queue_url)` and the constructor
      `AWSSqsConnector(*, streams: tuple[AWSSqsStream, ...])` with
      duplicate/unknown stream-name rejection — verify with tests: unknown
      extract stream names raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the client lifecycle per
      design.md Decisions 2 and 8: `AWSSqsSettings` (`pydantic-settings`;
      `BALT_AWS_SQS_REGION`), constructor `region` override, region
      precedence (constructor → env → SDK chain) with unresolvable region
      raising an error naming `BALT_AWS_SQS_REGION`, credentials left to
      the AWS SDK chain, lazy `boto3` import raising `ImportError` naming
      `balt-etl[aws-sqs]`, API failures translated to chained
      `ConnectionError`s preserving the original `ClientError` — verify
      with tests: env-only resolution, constructor overrides env,
      SDK-chain fallback, missing region names `BALT_AWS_SQS_REGION`,
      missing extra names `balt-etl[aws-sqs]`.
- [ ] 2.2 Implement the receive loop per design.md Decisions 3–4:
      `receive_message` with `MaxNumberOfMessages=10`, `WaitTimeSeconds=10`,
      `MessageSystemAttributeNames=["All"]`, and per-request
      `VisibilityTimeout=900`, loop until an empty receive, client-side
      half-open `start <= SentTimestamp < end` filtering with pre-window
      skip (no frontier — standard queues have no ordering guarantee),
      `SentTimestamp` (epoch ms) converted to tz-aware UTC, missing
      `SentTimestamp` raising naming stream and message id with zero
      batches — verify with tests: boundary messages kept/dropped, empty
      queue terminates after one empty receive, out-of-order arrival does
      not drop in-window messages, historical window independent of current
      time, missing timestamp raises with zero batches.
- [ ] 2.3 Implement the no-delete guarantee and release-on-every-path per
      design.md Decision 5: collect every receipt handle, `finally` issue
      `change_message_visibility(handle, 0)` for each, **no**
      `delete_message`, `set_queue_attributes`, `create_queue`, or
      `delete_queue` call anywhere, release failure translating to a
      chained `ConnectionError` without masking an in-flight error — verify
      with tests: zero `delete_message` calls on success and on failure,
      visibility restored for every received handle on both paths, release
      failure raises naming the original error, and only `receive_message`/
      `change_message_visibility` were ever called.
- [ ] 2.4 Implement envelope decode and two-phase validate-then-emit per
      design.md Decisions 6–7: body UTF-8 decode with non-UTF-8 → `NULL`,
      `attributes`/`message_attributes` as compact JSON objects, envelope
      projection including UTC microsecond `sent_timestamp`, JSON payload
      projection only when payload columns are declared (non-JSON or
      `NULL` body then raises), extra JSON keys never widen, declared
      column missing raises naming stream/column with zero batches, dedupe
      by `message_id`, standard queues sorted by `(sent_timestamp,
      message_id)` while FIFO queues keep receive order, `from_pylist`
      slices of `_BATCH_ROWS = 10_000` — verify with tests: envelope
      populated per spec, payload projection and malformed/binary body
      errors, drift cases (added source key leaves the stream unchanged;
      missing declared column raises with zero batches), standard sort vs
      FIFO receive order, redelivered `message_id` emitted once, batching
      at `_BATCH_ROWS = 2`.
- [ ] 2.5 Write `tests/test_aws_sqs_connector.py` with a fake client
      covering the five mandated cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/API failure/malformed payload, schema
      drift) plus the drain-to-empty, no-delete, release-on-every-path,
      ordering, dedupe, config precedence, and batching assertions from
      tasks 2.1–2.4 — verify `pytest tests/test_aws_sqs_connector.py`
      passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register an `AWSSqsConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      factory seam with a populated fake — verify the gate collects
      `AWSSqsConnector` and its canonical-window contract passes.
- [ ] 3.2 Add `aws-sqs = ["boto3>=1.44"]` to
      `[project.optional-dependencies]`, add `aws-sqs` to `all`, and add
      `"boto3>=1.44"` to `dev` in `pyproject.toml` — verify the file
      parses and the extra name matches the missing-extra error (the
      sibling `aws-glue` change adds its own line; keep both).

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/aws_sqs/README.md` (install
      `pip install "balt-etl[aws-sqs]"`, `BALT_AWS_SQS_REGION` plus the
      AWS SDK credential chain, `AWSSqsStream(spec, queue_url)` binding,
      the fixed envelope columns and JSON payload projection, the
      never-delete/release guarantee and `SentTimestamp` windowing, FIFO
      vs standard ordering, usage snippet with `ExtractWindow`) and seed
      `CHANGELOG.md` with the initial revision entry — verify the README's
      usage snippet imports names that exist and names the env var
      implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
