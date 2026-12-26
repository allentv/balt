# Tasks

## 1. Package scaffolding

- [ ] 1.1 Create `src/balt/connectors/aws_glue/` with `__init__.py`
      re-exporting `AWSGlueConnector` and the four spec constants
      (`DATABASES_SPEC`, `TABLES_SPEC`, `COLUMNS_SPEC`, `PARTITIONS_SPEC`),
      plus `schemas.py` declaring the four frozen `StreamSpec` constants
      (fixed house-schema pattern per design.md Decision 1; tz="UTC" on
      every timestamp field, `write_mode="overwrite_partition"` keyed on
      each stream's window column), and `README.md`/`CHANGELOG.md`
      matching the postgres connector layout — verify the package imports
      (`python -c "from balt.connectors.aws_glue import AWSGlueConnector,
      DATABASES_SPEC, TABLES_SPEC, COLUMNS_SPEC, PARTITIONS_SPEC"`) and
      each spec validates at construction.
- [ ] 1.2 Declare the constructor `AWSGlueConnector(*, catalog_id=None,
      region=None, databases=None)` with duplicate/unknown stream-name
      rejection for the four declared streams — verify with tests: unknown
      extract stream names raise listing `databases`, `tables`, `columns`,
      `partitions`.

## 2. Connector implementation

- [ ] 2.1 Implement config resolution and the client lifecycle per
      design.md Decisions 2 and 4: `AWSGlueSettings`
      (`pydantic-settings`; `BALT_AWS_GLUE_CATALOG_ID`,
      `BALT_AWS_GLUE_REGION`), constructor overrides with
      constructor → env → SDK-chain precedence, unresolvable region
      raising an error naming `BALT_AWS_GLUE_REGION`, credentials left to
      the AWS SDK chain, lazy `boto3` import raising `ImportError` naming
      `balt-etl[aws-glue]`, API failures translated to chained
      `ConnectionError`s preserving the original `ClientError`, unknown
      scoped database raising an error naming it — verify with tests:
      env-only resolution, constructor overrides env, SDK-chain fallback,
      missing region names `BALT_AWS_GLUE_REGION`, missing extra names
      `balt-etl[aws-glue]`, unknown database named in the error.
- [ ] 2.2 Implement the four extraction flows per design.md Decision 5:
      `databases` via `GetDatabases`, `tables` via `GetTables` per
      in-scope database, `columns` flattened from the same `GetTables`
      responses (storage-descriptor columns by ordinal then partition
      keys), `partitions` via `GetPartitions` for every table in every
      in-scope database — all following `NextToken` to exhaustion, all
      filtering client-side on the stream's window column with bounds
      derived solely from `ExtractWindow`, wall-clock never read — verify
      with tests: per-stream window columns with half-open boundary rows,
      pagination across multiple `NextToken` pages, partition fan-out
      across tables and two databases, `databases` scoping (constructor
      and env), historical windows independent of current time, and an
      assertion that only `get_databases`/`get_tables`/`get_partitions`
      were called on the fake client.
- [ ] 2.3 Implement two-phase validate-then-emit per design.md Decisions
      6–7: collect all rows, pre-validate declared fields (field absent
      from every row of a non-empty extraction raises naming stream and
      field with zero batches; per-row optional keys emit `NULL`), sort
      per stream (`(create_time, name)` databases; `(update_time,
      database_name, name)` tables; `(update_time, database_name,
      table_name, ordinal)` columns; `(creation_time, database_name,
      table_name, partition_values)` partitions), `from_pylist` slices of
      `_BATCH_ROWS = 10_000` — verify with tests: drift cases (extra API
      fields never widen; declared field absent from every row raises with
      zero batches; per-row sparsity → `NULL`), deterministic order under
      shuffled input, empty window yields zero batches with the declared
      schema, batching at `_BATCH_ROWS = 2`.
- [ ] 2.4 Write `tests/test_aws_glue_connector.py` with a fake Glue
      client covering the five mandated cases (populated window via
      `assert_connector_contract`, empty window, idempotent rerun, error
      handling for missing extra/API failure/malformed payload, schema
      drift) plus the pagination, fan-out, scoping, read-only, ordering,
      config precedence, and batching assertions from tasks 2.1–2.3 —
      verify `pytest tests/test_aws_glue_connector.py` passes.

## 3. Contract gate and dependencies

- [ ] 3.1 Register an `AWSGlueConnector` factory in `_FACTORIES` of
      `tests/test_connector_contract_gate.py`, monkeypatching the client
      factory seam with populated fakes for all four streams — verify the
      gate collects `AWSGlueConnector` and its canonical-window contract
      passes.
- [ ] 3.2 Add `aws-glue = ["boto3>=1.44"]` to
      `[project.optional-dependencies]`, add `aws-glue` to `all`, and add
      `"boto3>=1.44"` to `dev` in `pyproject.toml` — verify the file
      parses and the extra name matches the missing-extra error (the
      sibling `aws-sqs` change adds its own line; keep both).

## 4. Docs

- [ ] 4.1 Expand `src/balt/connectors/aws_glue/README.md` (install
      `pip install "balt-etl[aws-glue]"`, `BALT_AWS_GLUE_REGION` /
      `BALT_AWS_GLUE_CATALOG_ID` plus the AWS SDK credential chain, the
      four streams and their window columns, `databases` scoping, the
      metadata-only/read-only guarantee — catalog metadata, not S3 table
      data — usage snippet with `ExtractWindow`) and seed `CHANGELOG.md`
      with the initial revision entry — verify the README's usage snippet
      imports names that exist and names the env vars implemented in
      task 2.1.

## 5. Verification gates

- [ ] 5.1 `ruff check src tests` passes.
- [ ] 5.2 `pyrefly check src tests` passes.
- [ ] 5.3 `pytest -m "not integration"` passes.
