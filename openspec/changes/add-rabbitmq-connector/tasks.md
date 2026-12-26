# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/rabbitmq/` with `__init__.py`
      re-exporting `RabbitMQConnector`, `RabbitMQStream`, plus
      `README.md`/`CHANGELOG.md` matching the neo4j connector layout (no
      `schemas.py` — streams are caller-declared bindings, per design.md
      Decision 1) — verify the package imports (`python -c "from
      balt.connectors.rabbitmq import RabbitMQConnector, RabbitMQStream"`).
- [ ] 1.2 Declare `RabbitMQStream(spec, queue)` and the constructor
      `RabbitMQConnector(*, streams: tuple[RabbitMQStream, ...])` with
      duplicate/unknown stream-name rejection — verify with tests: unknown
      extract stream names raise listing the declared streams.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the connection lifecycle per
      design.md Decisions 2 and 8: `RabbitMQSettings` (`pydantic-settings`;
      `BALT_RABBITMQ_URL` default `amqp://localhost:5672/%2F`), constructor
      `url` override, lazy `pika` import raising `ImportError` naming
      `balt-etl[rabbitmq]`, `pika.Connection`/`URLParameters` setup,
      connection closed in `try/finally` on every path, connection/protocol
      failures translated to chained `ConnectionError`s, config errors
      naming `BALT_RABBITMQ_URL` — verify with tests: env-only resolution,
      constructor overrides env, default used when neither is set, missing
      extra names `balt-etl[rabbitmq]`, close called on success and on
      failure.
- [ ] 2.2 Implement the non-destructive fetch loop per design.md Decisions
      3–4: `basic_get(queue, auto_ack=False)` until the frontier or an
      empty response, half-open `start <= ts < end` filtering with
      pre-window skip, frontier stop at the first message with
      `timestamp >= window.end`, AMQP `timestamp` conversion to tz-aware
      UTC, missing `timestamp` raising naming stream and message id with
      zero batches, and **no** `basic_ack`/`basic_nack`/`queue_declare`/
      `exchange_declare` call anywhere — verify with tests: boundary
      messages kept/dropped at start and end, frontier stop, empty queue
      yields zero rows, historical window independent of current time,
      missing timestamp raises with zero batches, and the fake channel
      records zero ack/nack/declare calls.
- [ ] 2.3 Implement envelope decode and two-phase validate-then-emit per
      design.md Decisions 5–7: body UTF-8 decode with non-UTF-8 → `NULL`,
      headers as compact JSON object (`{}` when absent), envelope
      projection including UTC microsecond `timestamp`, JSON payload
      projection only when payload columns are declared (non-JSON or
      `NULL` body then raises), extra JSON keys never widen, declared
      column missing raises naming stream/column with zero batches, rows
      emitted in queue fetch order, `from_pylist` slices of
      `_BATCH_ROWS = 10_000` — verify with tests: envelope populated per
      spec, payload projection and malformed/binary body errors, drift
      cases (added source key leaves the stream unchanged; missing
      declared column raises with zero batches), fetch order preserved,
      batching at `_BATCH_ROWS = 2`.
- [ ] 2.4 Write `tests/test_rabbitmq_connector.py` with a fake connection/
      channel covering the five mandated cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/broker failure/malformed payload, schema
      drift) plus the frontier, never-ack/never-declare,
      close-on-every-path, envelope/payload projection, config precedence,
      and batching assertions from tasks 2.1–2.3 — verify `pytest
      tests/test_rabbitmq_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register a `RabbitMQConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the
      connection factory seam with a populated fake — verify the gate
      collects `RabbitMQConnector` and its canonical-window contract
      passes.
- [ ] 3.2 Add `rabbitmq = ["pika>=1.5"]` to
      `[project.optional-dependencies]`, add `rabbitmq` to `all`, and add
      `"pika>=1.5"` to `dev` in `pyproject.toml` — verify the file parses
      and the extra name matches the missing-extra error.

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/rabbitmq/README.md` (install
      `pip install "balt-etl[rabbitmq]"`, `BALT_RABBITMQ_URL`
      environment variable, `RabbitMQStream(spec, queue)` binding, the
      fixed envelope columns and JSON payload projection, the
      strictly non-destructive never-ack guarantee, the publisher-set
      `timestamp` requirement, usage snippet with `ExtractWindow`) and
      seed `CHANGELOG.md` with the initial revision entry — verify the
      README's usage snippet imports names that exist and names the env
      var implemented in task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
