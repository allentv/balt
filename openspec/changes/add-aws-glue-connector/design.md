# Design

## Context

balt connectors are structural implementations of the `Connector` protocol in
`src/balt/contracts.py` (see proposal.md for motivation). The `postgres`
exemplar establishes the fixed-schema house pattern — module-level frozen
`StreamSpec` constants in `schemas.py`, validated at construction — and the
archived `valkey` change establishes the verified-driver-facts citation
style followed below. Glue is a *metadata* source: its API shapes are
stable and identical across accounts, which places it squarely in the
postgres camp rather than the caller-declared camp, and its scope is
explicitly the Data Catalog — never the S3 table data behind it.

API/driver facts verified against official sources:

- **`boto3` 1.44.x** is the current stable AWS SDK for Python release line
  (boto3 docs pinned at 1.44.6, botocore paginator docs at 1.45.5) —
  https://pypi.org/project/boto3/ ; Glue client reference:
  https://docs.aws.amazon.com/boto3/latest/reference/services/glue.html.
- `GetDatabases` returns `DatabaseList` + `NextToken` (paged via
  `MaxResults`); the `Database` object carries `Name` (required),
  `Description`, `LocationUri`, `Parameters`, `CatalogId`, and `CreateTime`
  — "the time at which the metadata database was created in the catalog" —
  and **no `UpdateTime` field**
  (https://docs.aws.amazon.com/glue/latest/webapi/API_GetDatabases.html,
  https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-catalog-databases.html).
- `GetTables` takes a required `DatabaseName` (plus optional `CatalogId`,
  `Expression`, `MaxResults`, `NextToken`, `AttributesToGet`) and returns
  `TableList` + `NextToken`; each `Table` carries `Name`, `DatabaseName`,
  `Description`, `Owner`, `Parameters`, `TableType`, `PartitionKeys`,
  `StorageDescriptor` (whose `Columns` are `{Name, Type, Comment,
  Parameters}`), and the timestamps `CreateTime`, `UpdateTime`,
  `LastAccessTime`, `LastAnalyzedTime` — with AWS documenting
  `LastAccessTime` as sourced from storage and "might not be reliable"
  (https://docs.aws.amazon.com/glue/latest/webapi/API_GetTables.html,
  https://docs.aws.amazon.com/glue/latest/webapi/API_Table.html).
- `GetPartitions` takes `DatabaseName` + `TableName` (optionally
  `Expression`, `Segment`, `ExcludeColumnSchema`, `MaxResults`,
  `NextToken`) and returns `Partitions` + `NextToken`; each `Partition`
  carries `Values`, `StorageDescriptor`, `Parameters`, `LastAccessTime`,
  `LastAnalyzedTime`, and **`CreationTime` (not `CreateTime`)`
  (https://docs.aws.amazon.com/glue/latest/webapi/API_GetPartitions.html,
  https://docs.aws.amazon.com/glue/latest/webapi/API_Partition.html).
- All three operations are read-only catalog lookups; table data itself
  lives in S3 and is reached through other means (AWS Glue developer guide:
  https://docs.aws.amazon.com/glue/latest/dg/what-is-data-catalog.html).
- boto3 credentials resolve through the standard chain (environment,
  shared config/SSO, container/instance providers, assume-role) —
  https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html.
- Alternatives considered: hand-rolled SigV4 over stdlib `urllib`
  (https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigvig.html),
  `botocore` used directly, the Glue REST endpoints called raw.

## Goals / Non-Goals

**Goals:**

- An `AWSGlueConnector` with `name = "aws_glue"` exposing four fixed
  streams — `databases`, `tables`, `columns`, `partitions` — with schemas
  declared as module-level `StreamSpec` constants in `schemas.py`,
  behaviorally isomorphic to the postgres/buildkite connectors'
  obligations (same error wording shape, same zero-batch drift guarantee).
- Half-open window extraction on each stream's catalog timestamp, driven
  entirely by `ExtractWindow`, deterministic across reruns, with strictly
  read-only, metadata-only API usage.
- Tests green with the Glue client entirely faked (no AWS account
  required).

**Non-Goals:**

- No catalog writes of any kind (`CreateDatabase`, `UpdateTable`,
  `BatchDeletePartition`, …) — the connector only reads.
- No access to table data in S3 or any storage location; no Iceberg
  REST/Catalog federation; no Glue job, trigger, ML, or workflow APIs —
  Data Catalog metadata only.
- No view-definition text (`ViewOriginalText`/`ViewExpandedText`),
  `LastIndexedTime`-style internals, or column statistics in the declared
  schemas — they are large, rarely governed, and can be added as schema
  revisions later.
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 9.
- No regex `Expression` filtering pushed to the API in this change —
  window filtering is client-side for uniformity; scoping is the
  `databases` constructor argument (Decision 4).

## Decisions

1. **Package layout follows the postgres fixed-schema pattern**: a new
   `src/balt/connectors/aws_glue/` folder with `__init__.py` re-exporting
   `AWSGlueConnector` and the four spec constants (`DATABASES_SPEC`,
   `TABLES_SPEC`, `COLUMNS_SPEC`, `PARTITIONS_SPEC`), plus `schemas.py`,
   `connector.py`, `README.md`, `CHANGELOG.md`. Glue's API returns the
   same structure in every account — databases have names and create
   times, tables have columns and update times — so schemas are declared
   schema-as-code (AGENTS.md: declare, never infer) and validated by
   `StreamSpec` at construction, exactly like postgres. Folder name uses
   the house underscore convention (`google_play_console` → `aws_glue`);
   the capability path stays hyphenated (`connectors/aws-glue`),
   matching the change id. The contract gate discovers `AWSGlueConnector`
   structurally.
2. **Driver: `boto3` behind the `aws-glue` extra (`boto3>=1.44`).** Same
   reasoning as the sibling `aws-sqs` change, recorded there in full:
   hand-rolled SigV4 is security-critical crypto with no credential chain,
   while ADR 0003 explicitly allows a per-connector SDK extra imported
   lazily inside a function with missing-extra errors naming
   `balt-etl[aws-glue]`. `botocore` directly offers nothing over boto3's
   client for one service; the Glue REST endpoints raw would mean manual
   signing, paging, and error decoding. One choice, no fallback (kafka
   Decision 2 precedent). The `aws-glue` and `aws-sqs` extras are separate
   entries even though both depend on boto3, so each connector's missing-
   extra error names its own extra.
3. **Streams and window mapping — one declared time column per stream:**
   - `databases` windowed on `create_time`. Rationale: `Database` has no
     `UpdateTime` field at all (verified above), so `create_time` is the
     only catalog timestamp it carries; the stream is an append-style
     record of catalog entries.
   - `tables` windowed on `update_time` (the table-definition change
     time). Rationale: `update_time` is CDC-relevant — schema edits,
     relocations, and parameter changes bump it, so a lakehouse mirror
     built from recent windows converges to the current catalog, whereas
     `create_time` (immutable) would freeze every table at its first-seen
     definition and `LastAccessTime` is documented unreliable and is never
     used for windowing.
   - `columns` windowed on the owning table's `update_time` (a column
     change is a table change); rows carry `database_name`, `table_name`,
     `column_name`, `data_type`, `comment`, `ordinal`,
     `is_partition_key`.
   - `partitions` windowed on `creation_time`; rows carry
     `database_name`, `table_name`, `partition_values` (compact JSON of
     `Values`), `location`, `parameters` (compact JSON), `creation_time`,
     `last_access_time`, `last_analyzed_time`.
   Every timestamp is tz-aware UTC (`tz="UTC"` per AGENTS.md); every
   stream defaults to `write_mode="overwrite_partition"` keyed on its
   window column (the AGENTS.md idempotency default), so retries and
   backfills replay cleanly. `columns` derives from the same `GetTables`
   responses as `tables` — no extra API calls; only `partitions` fans out
   (Decision 5).
4. **Scope and config: `AWSGlueSettings` (`pydantic-settings`) +
   constructor overrides.** The prefix is `BALT_AWS_GLUE_` (house
   multi-word convention). Precedence is constructor argument →
   environment → SDK chain: `catalog_id`/`BALT_AWS_GLUE_CATALOG_ID`
   (optional; omitted means the account's own catalog), `region`/
   `BALT_AWS_GLUE_REGION` (omitted falls through to boto3's standard region
   resolution; a region unresolvable anywhere raises a config error
   **naming `BALT_AWS_GLUE_REGION`**), and `databases: tuple[str, ...] |
   None` (None → every database from `GetDatabases`; a scoped database
   that does not exist raises an actionable error naming it). Credentials
   are deliberately NOT re-plumbed: the SDK's standard chain is the
   idiomatic AWS surface — no balt credential variables, no secrets in
   code (google_pubsub Decision 10 precedent). API failures translate to
   chained `ConnectionError("aws-glue … failed: …")` preserving the
   original `ClientError`; the missing extra raises `ImportError` naming
   `balt-etl[aws-glue]` (ADR 0003). The extra is declared in
   `[project.optional-dependencies]`, `all`, and `dev`.
5. **Extraction flows, pagination, and fan-out.** Every list operation
   follows `NextToken` to exhaustion. `databases`: `GetDatabases` → rows.
   `tables`: resolve the database scope, then `GetTables` per database →
   rows. `columns`: the same `GetTables` walk, flattening each table's
   `StorageDescriptor.Columns` (ordinal = storage-descriptor position,
   `is_partition_key=false`) followed by `PartitionKeys` (position
   continues after the data columns, `is_partition_key=true`). `partitions`:
   resolve the database scope, `GetTables` per database, then
   `GetPartitions` per table — an O(tables) fan-out that is the only way to
   enumerate partitions (the API is per-table; see Risks) — filtering each
   partition by `creation_time ∈ [start, end)` client-side. All filtering
   uses bounds derived solely from `ExtractWindow`; wall-clock never enters.
6. **Two-phase extract: collect, validate, then emit.** `extract()` is a
   plain function, not a generator: phase 1 lazily imports the driver,
   builds settings, resolves the client, runs the flow for the requested
   stream, and collects every row as a plain dict; phase 2 validates that
   every row carries all declared columns that the API can return
   (neo4j-style pre-validation): a declared field absent from **every** row
   of a successful non-empty extraction raises `ValueError` naming stream
   and field with **zero batches**, while a field absent for individual
   rows (Glue omits optional keys like `Description` per object) emits
   `NULL` — record-level sparsity is not drift. Phase 3 sorts rows per
   Decision 7 and returns an iterator of
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000`. Because nothing is yielded before phases 1–2
   finish, an API failure or validation failure emits zero batches even if
   the caller never iterates the result. Config/import errors raise
   eagerly when `extract()` is called; unknown stream names list the four
   declared streams.
7. **Deterministic order per stream.** Rows are sorted by a total order
   derived from the source itself: `databases` by
   `(create_time, name)`; `tables` by `(update_time, database_name,
   name)`; `columns` by `(update_time, database_name, table_name,
   ordinal)`; `partitions` by `(creation_time, database_name, table_name,
   partition_values)`. An unchanged catalog therefore yields
   byte-identical batches on rerun (the idempotency contract;
   reconciliation on change happens downstream via `overwrite_partition`).
8. **Read-only, metadata-only posture.** The connector's client code
   references exactly three operations — `get_databases`, `get_tables`,
   `get_partitions` — and no write operation, and it never constructs an S3
   client or URL fetch: the emitted rows are catalog metadata only, while
   the table data itself stays in S3, covered elsewhere. Tests assert the
   fake client saw only `get_*` calls.
9. **Independent duplicate, by house precedent.** No shared base class, no
   shared helpers, no cross-imports between `balt.connectors.aws_glue` and
   any other connector package — including `aws_sqs`, which lands its own
   boto3 extra and settings class in a sibling change
   (postgres/redshift precedent). The protocol is structural; window
   semantics come from `src/balt/contracts.py` unchanged.
10. **Tests fake the client at one seam.** `tests/test_aws_glue_connector.py`
    monkeypatches a module-level client factory with an in-memory fake
    serving canned `get_databases`/`get_tables`/`get_partitions` responses
    (with `NextToken` pages) and recording every method called — only
    `get_*` may appear. The five mandated cases run through
    `assert_connector_contract`; extras cover per-stream window columns and
    half-open boundaries, pagination across `NextToken` pages, the
    partitions fan-out across tables and databases, database scoping
    (constructor and env), read-only call assertion, drift (extra API
    fields never widen; declared field absent from every row raises with
    zero batches; per-row optional keys → `NULL`), sort determinism,
    config precedence and env-var naming, missing-extra wording, and
    batching at `_BATCH_ROWS = 2`. The contract gate registers an
    `_aws_glue_contract_case` factory in `_FACTORIES` of
    `tests/test_connector_contract_gate.py`, monkeypatching the same seam.

## Risks / Trade-offs

- **The `partitions` stream costs O(tables) API calls per extract**
  (one `GetPartitions` per table, paged), which is slow and throttling-
  prone on catalogs with tens of thousands of tables. Accepted — the API
  has no catalog-wide partition query; the `databases` scope bounds the
  fan-out, boto3 retries handle throttling, and correctness beats a
  heuristic (e.g. only tables recently updated) that would silently miss
  partitions created in older tables.
- **`update_time` windowing means an edited table moves between windows**:
  re-running an old window after a table edit legitimately drops that
  table from the old window's output (the source changed). This is the
  standard source-changed case shared by every windowed connector; the
  intended usage is recent-window extraction plus downstream merge/
  overwrite. Recorded as an explicit material assumption.
- **`last_access_time`/`last_analyzed_time` are unreliable per AWS
  docs** — exposed only as nullable informational columns, never used for
  windowing, ordering, or validation.
- **Full-window materialization in memory**: required for the zero-batch
  validation guarantee and deterministic sort — the same trade-off every
  fixed-schema connector in the tree accepts, bounded by the orchestrator's
  window slicing.
- **Column/view drift between Hive-style and Glue-native types** surfaces
  as data in `data_type` strings rather than as schema changes — declared
  schemas are frozen, so API-side type representation changes cannot widen
  output.
- **No live AWS integration test**: same seam as every other connector —
  the contract gate plus the faked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the `aws-glue` extra to `pyproject.toml`, and
archives the change. Recorded follow-ups (not in this change): an
`Expression` push-down for tenant scoping, and a `column_statistics`
addition to the declared schemas if governance consumers need it.
