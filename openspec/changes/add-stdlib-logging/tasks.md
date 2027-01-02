# Tasks

## 1. Package convention and shared helper

- [ ] 1.1 Attach one `logging.NullHandler` to the `balt` package logger in
      `src/balt/__init__.py`, with a unit test asserting that importing
      `balt` in a fresh interpreter emits no record and leaves the root
      logger's handlers and level untouched (spec: "Importing balt
      configures no logging"). Verify: the new test passes.
- [ ] 1.2 Create `src/balt/_log.py` with `log_load_completed(logger,
      relation, mode, rows, batches, seconds)` emitting the frozen field
      vocabulary (`relation=`, `mode=`, `rows=`, `batches=`, `seconds=`)
      at INFO from a `balt.*` logger, with a unit test asserting the
      message fields, the level, and the `balt.` logger-name prefix (spec:
      "Every record belongs to the balt logger hierarchy"). Verify: the
      new test passes.

## 2. Writer load lifecycle

- [ ] 2.1 Instrument every module in `src/balt/writers/`: one INFO
      completion record per load via the shared helper, DEBUG per-batch
      progress, and row/batch counters incremented inside the iteration
      loops that already exist (no buffering, no second pass — the
      streaming and `RecordBatchReader` paths stay byte-for-byte the same
      otherwise). Verify: `ruff check src/balt/writers` and
      `pyrefly check src/balt/writers` pass.
- [ ] 2.2 Extend each writer's existing test file with capturing-handler
      assertions: one INFO record per completed load naming target, mode,
      row count, batch count and non-negative seconds; an empty load logs
      zero rows; with the host level at INFO no per-batch record appears
      (spec: "Writers log each load's lifecycle at INFO"). Verify: each
      writer's test file passes standalone, e.g.
      `pytest tests/test_files_writer.py -q`.

## 3. Connector extract entry

- [ ] 3.1 Insert the identical two-statement INFO record (stream name +
      `window.start`/`window.end` UTC bounds) after the docstring of every
      connector's `extract()` using an AST-based codemod; no other line in
      any connector changes. Verify: `grep -l "window=" src/balt/connectors/*/connector.py | wc -l`
      equals the connector count, and the diff shows only insertions.
- [ ] 3.2 Add a registry test that enumerates the connector package and
      asserts each connector module's `extract()` source contains the
      entry record, so a newly scaffolded connector without it fails the
      suite (spec: "Connectors log the extraction window at entry").
      Verify: the test passes today and fails if any one line is removed.
- [ ] 3.3 Add one behavioral assertion in an existing connector test
      (postgres): with a capturing handler at INFO, `extract()` emits one
      record containing the stream name and both requested bounds, and the
      same record appears for a zero-row window. Verify:
      `pytest tests/test_postgres_integration.py -q` (or the covering
      unit file) passes.

## 4. Vendor-CLI seam

- [ ] 4.1 Emit a DEBUG record from `src/balt/_cli.py` naming the binary
      and elapsed seconds around `subprocess.run`, with unit tests in the
      existing `_cli` test file asserting the DEBUG record on success and
      that missing-binary / non-zero-exit raise exactly as before (spec:
      "The vendor-CLI seam logs execution context"). Verify: that test
      file passes standalone.

## 5. Secret hygiene

- [ ] 5.1 Add the sentinel test: run a writer load and a connector extract
      configured with a known password/token while all `balt` loggers are
      at DEBUG with a capturing handler, then assert no formatted record
      contains the sentinel or any credential-bearing URI (spec: "No log
      record contains secrets"). Verify: the test passes, and mutating a
      log call to interpolate the password makes it fail.

## 6. Documentation

- [ ] 6.1 Document the logging contract on the docs site — `balt.*`
      logger hierarchy, INFO-vs-DEBUG policy, the
      silent-by-default/NullHandler behavior, and a `logging.basicConfig`
      example — plus a line in the README's development section. Verify:
      the docs build (dead-link check on) succeeds locally via the
      website build and the links resolve.

## 7. Verification gates

- [ ] 7.1 `ruff check src tests` passes.
- [ ] 7.2 `pyrefly check src tests` passes.
- [ ] 7.3 `pytest -m "not integration"` passes (full unit suite,
      including every test added above).
