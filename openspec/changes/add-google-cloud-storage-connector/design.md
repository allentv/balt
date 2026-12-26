# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). Window bounds
are half-open, tz-aware UTC `[start, end)` and must come only from
`ExtractWindow`. File-based sources in this repo parse in native pyarrow
code (the google_play_console precedent) and follow the house five-case
test regime with a faked transport.

Driver facts verified against official sources:

- The official Google Cloud Storage Python client is
  **`google-cloud-storage` on PyPI, version 3.18.2** — "Google Cloud Storage
  API client library", released 2026-12-17
  (https://pypi.org/project/google-cloud-storage/).
- Listing: `bucket.list_blobs(...)` / `Client.list_blobs(bucket_or_name,
  max_results=None, page_token=None, prefix=None, delimiter=None,
  start_offset=None, end_offset=None, versions=None, ...)`
  (https://docs.cloud.google.com/python/docs/reference/storage/latest/google.cloud.storage.client.Client.html
  and .../google.cloud.storage.bucket.Bucket). The JSON API behind it
  returns objects "ordered lexicographically by name"
  (https://cloud.google.com/storage/docs/json_api/v1/objects/list; also
  https://cloud.google.com/storage/docs/listing-objects).
- Blob metadata: `Blob.updated` and `Blob.time_created` are datetimes parsed
  from RFC 3339 timestamps (GCS serves them as `...Z`, i.e. tz-aware UTC);
  they are populated on blobs returned by `list_blobs`
  (https://docs.cloud.google.com/python/docs/reference/storage/latest/google.cloud.storage.blob.Blob).
- Blob reads: `Blob.open("rb", chunk_size=...)` returns a chunked,
  file-like streaming reader usable as a context manager;
  `Blob.download_as_bytes(start=..., end=...)` fetches byte ranges and
  raises `NotFound` for missing objects (same Blob reference).
- Auth: `storage.Client(project=..., credentials=...)` falls back to
  Application Default Credentials when `credentials` is omitted; ADC checks
  `GOOGLE_APPLICATION_CREDENTIALS` first, then the gcloud user file, then
  the GCP metadata server
  (https://cloud.google.com/docs/authentication/application-default-credentials).
  A key file can be loaded explicitly with
  `google.oauth2.service_account.Credentials.from_service_account_file`.

Because the official client exists and is usable, it is the one choice for
this change — no third-party or REST-scratch fallback.

## Goals / Non-Goals

**Goals:**

- A `GoogleCloudStorageConnector` with `name = "google_cloud_storage"` and
  caller-declared `GoogleCloudStorageStream(spec, format, prefix, suffix)`
  bindings that behave like the other connectors' obligations (same
  zero-batch drift guarantee, same config-error wording shape).
- Dataset parsing for the three house formats — parquet, jsonl, csv — in
  pyarrow, projected onto the declared `StreamSpec`.
- Deterministic output: lexicographic blob order → fixed-size batches →
  byte-identical reruns against an unchanged bucket.
- Tests green with the storage SDK entirely faked (no live bucket, no
  credentials required).

**Non-Goals:**

- No writes of any kind, no bucket CRUD, no lifecycle/ACL management, no
  resumable-upload logic; the connector only reads object metadata and
  bytes.
- No schema introspection or auto-discovery of datasets — streams stay
  caller-declared (no `schemas.py`), and the file format is declared, never
  sniffed from bytes.
- No gzip/zip decompression layer, no Hive-partition-column inference, no
  format auto-detection — those can be later, behavior-changing additions.
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decisions 8.

## Decisions

1. **Package layout follows the house connector pattern.** New
   `src/balt/connectors/google_cloud_storage/` with `__init__.py`
   re-exporting only `GoogleCloudStorageConnector` and
   `GoogleCloudStorageStream`, plus `connector.py`, `README.md`,
   `CHANGELOG.md`. The contract gate discovers the class structurally.
2. **No `schemas.py`: caller-declared bindings, by source nature.** The
   house rule offers two schema patterns: module-level frozen `StreamSpec`
   constants (`schemas.py`, postgres/buildkite) for fixed house schemas, or
   caller-declared bindings with no `schemas.py` (neo4j/valkey) for
   arbitrary/schemaless sources. A GCS bucket is an arbitrary object store
   holding whatever datasets the operator uploads — no fixed set of house
   schemas exists — so each stream is a caller-supplied
   `GoogleCloudStorageStream(spec, format, prefix="", suffix=None)` where
   `format ∈ {"parquet", "jsonl", "csv"}` and `suffix` defaults to the
   format's conventional extension (`.parquet`/`.jsonl`/`.csv`). The suffix
   default keeps marker blobs (`_SUCCESS`, `_committed`) out of the parse
   path without extra configuration.
3. **Window semantics: blob `updated` timestamp, not an in-record time
   column.** Each blob is selected iff `start <= blob.updated < end`
   against the tz-aware UTC window (bounds come only from `ExtractWindow`;
   no wall-clock read anywhere in `extract()`), and records of a selected
   blob are emitted whole. Chosen over a declared in-record time column
   because: (a) metadata filtering happens before any download, so
   out-of-window blobs cost only the listing — record-level filtering would
   download and parse every blob under the prefix; (b) arbitrary datasets
   need not carry any timestamp column at all, while `updated` always
   exists on listed blobs; (c) `updated` is immutable for an unchanged
   object, so reruns of the same window select the identical blob set.
   A blob without a determinable `updated` is excluded (NULL-time
   semantics, mirroring valkey). Trade-off: a blob rewritten inside the
   window contributes all of its records even if individual rows carry
   older timestamps — the object-store analogue of a partition file, and
   why reruns rely on `overwrite_partition` reconciliation.
4. **Two-phase extract: validate every selected blob, then emit.** Phase 1
   lists blobs (lexicographic order from the service), applies prefix +
   suffix + window filters, and for each blob in order opens
   `blob.open("rb")` and parses it with the declared format in native
   pyarrow (`pyarrow.parquet`, `pyarrow.csv`, `pyarrow.json`), casting the
   declared column subset onto `spec.schema`. Because AGENTS.md requires a
   missing declared column to raise with **zero** batches, all selected
   blobs are parsed and validated before the first batch is yielded;
   batches (sliced to `_BATCH_ROWS = 10_000`, mirroring the house constant)
   are then emitted in blob-name order. A blob missing a declared column
   raises `ValueError` naming stream, column, and blob; unparsable bytes
   raise naming the blob; naive source timestamps are interpreted as UTC
   before casting; extra source columns are dropped by the projection.
5. **Config: `GoogleCloudStorageSettings` (`pydantic-settings`) +
   constructor override.** Constructor argument → environment → default, in
   that precedence:
   - `BALT_GCS_BUCKET` — bucket name, **required**, no default; missing →
     `ValueError` naming `BALT_GCS_BUCKET`.
   - `BALT_GCS_PREFIX` — base prefix, default `""`; the effective listing
     prefix is `base_prefix + stream.prefix`.
   - `BALT_GCS_PROJECT` — quota/billing project, optional (ADC may supply
     its own project).
   - `BALT_GCS_CREDENTIALS` — path to a service-account JSON key file,
     optional; when unset the client uses Application Default Credentials
     (so `GOOGLE_APPLICATION_CREDENTIALS`, gcloud ADC, and GCP metadata
     credentials all keep working untouched). A path that cannot be read is
     a config error naming `BALT_GCS_CREDENTIALS`.
   The client is built lazily per extract behind a module-level factory
   seam (patched in tests); listing/download/credential failures raise
   `ConnectionError("google cloud storage <op> failed: ...")` chained to the
   original exception, so the SDK's error is preserved for diagnosis.
6. **Optional SDK behind the `google-cloud-storage` extra (ADR 0003).** The
   client is imported lazily inside a function in this connector's own
   package; the missing-extra error names
   `pip install "balt-etl[google-cloud-storage]"`. The extra is proposed
   for `[project.optional-dependencies]`, `all`, and `dev` in tasks.md
   (this planning change does not edit `pyproject.toml`). The SDK must
   never appear in `src/balt/__init__.py`, `src/balt/contracts.py`, or
   `src/balt/testing.py`; core dependencies stay `pyarrow` +
   `pydantic-settings`.
7. **Config errors vs runtime errors.** Resolution/validation problems
   (missing bucket, unreadable credentials file, bad stream binding,
   unknown format) raise `ValueError` at construction or at `extract()`
   entry, naming the environment variable or field involved. Service
   failures (listing, download, auth exchange) raise chained
   `ConnectionError`s. Parse/projection failures raise `ValueError` naming
   the blob (and stream/column) with zero batches emitted.
8. **Independent duplicate of the Azure Blob file-source approach, by house
   precedent.** A parallel Azure Blob Storage file-source change solves the
   same problem on a different cloud. The house precedent
   (`postgres`/`redshift`, `valkey`/`redis`) is near-duplicate independent
   connectors: duplication is preferred over coupling. This connector
   therefore has **no shared helpers, no shared abstractions, and no
   cross-imports between connector packages** — `balt.connectors.
   google_cloud_storage` imports nothing from any sibling object-store
   connector and vice versa; each stands alone behind the structural
   protocol. Both windows-on-blob-metadata decisions are made separately on
   their own merits.
9. **Tests fake the SDK.** `tests/test_google_cloud_storage_connector.py`
   patches the client-factory seam with an in-memory fake whose blobs carry
   names, `updated` timestamps, and byte payloads, and whose `open("rb")`
   yields the payload — so the five mandated cases plus prefix/suffix/window
   selection, lexicographic ordering, per-format parsing, config
   precedence, projection/casting, and batching at `_BATCH_ROWS = 2` run
   without a bucket or credentials. The contract gate registers a
   `GoogleCloudStorageConnector` factory the same way.

## Risks / Trade-offs

- **Full-window materialization before the first batch**: required for the
  zero-batch drift guarantee and the deterministic emit order; bounded by
  the orchestrator's window slicing, same trade-off as the valkey
  connector's validate-then-emit pass.
- **Windowing on `updated` means rewritten blobs re-enter the window**:
  idempotency is scoped to an unchanged bucket (as all object-store
  sources), and reruns reconcile via `overwrite_partition`.
- **Listing is not a snapshot**: objects written during pagination may or
  may not appear; the idempotency contract is scoped to unchanged sources.
- **pyarrow type inference (csv/jsonl) may disagree with declared types**
  (e.g. a numeric-looking id column declared `string`): the cast step
  makes the declared schema authoritative and errors name the offending
  stream/column rather than silently coercing.
- **One large blob is parsed whole**: parquet reads by row group, but
  jsonl/csv build a table in memory; accepted for correctness of the
  zero-batch guarantee, with batching only at emit time.
- **No live integration test**: same seam as the other connectors — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator adds the extra to
`pyproject.toml`, registers the contract-gate factory, and archives the
change.
