# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `neo4j`
and `valkey` exemplars establish caller-declared bindings for
arbitrary-source connectors: a stream tuple on the constructor, no
`schemas.py`, no introspection, pre-validation so schema drift raises with
zero batches. Chroma records (`id`, `document`, `metadata`, embedding) are
schemaless — metadata keys vary per collection — so this connector follows
that same caller-declared pattern.

Driver facts verified against official sources:

- The official Chroma Python client is **`chromadb` on PyPI, version
  1.5.9** ("Chroma - the open-source data infrastructure for AI"),
  `requires-python >=3.9`, maintained at
  https://github.com/chroma-core/chroma
  (https://pypi.org/project/chromadb; PyPI JSON API:
  https://pypi.org/pypi/chromadb/json).
- **Server clients**: `chromadb.HttpClient(host="localhost", port=8000,
  ssl=False, headers=None, settings=None, tenant=..., database=...)`
  connects to a Chroma server; `PersistentClient(path=...)` "is intended
  for local development and testing. For production, prefer a
  server-backed Chroma instance"
  (https://docs.trychroma.com/reference/python/client; signature also in
  https://github.com/chroma-core/chroma/blob/main/chromadb/__init__.py).
- **Collection listing**: `client.list_collections(limit=..., offset=...)`
  and `client.count_collections()` page the collection set; `get_collection(name)`
  returns a collection handle
  (https://docs.trychroma.com/reference/python/client).
- **Record reads**: `collection.get(ids=None, where=None, limit=None,
  offset=None, where_document=None, include=...)` returns a `GetResult`;
  `ids` are always returned; `include` defaults to `metadatas` and
  `documents` and may contain `documents`, `embeddings`, `metadatas`,
  `uris`, `data` (https://docs.trychroma.com/reference/python/collection;
  https://github.com/chroma-core/chroma/blob/main/chromadb/api/models/Collection.py).
  Pagination is `limit`/`offset`
  (https://cookbook.chromadb.dev/core/filters/#pagination).
- **Where filters**: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`,
  `$nin`, `$and`, `$or`; the official filter schema types
  `$gt`/`$gte`/`$lt`/`$lte` as **number-only**
  (https://cookbook.chromadb.dev/core/filters/#metadata-filters).
- **Records carry no server-side timestamps**: the record fields are id,
  document, metadata, and embedding (collection `add`/`get` reference
  above); windowing must therefore run on a caller-declared metadata key.
- **Token auth (v1.0.x)**: pass
  `settings=Settings(chroma_client_auth_provider="chromadb.auth.token_authn.TokenAuthClientProvider",
  chroma_client_auth_credentials=<token>,
  chroma_auth_token_transport_header="X-Chroma-Token")` to `HttpClient`
  (https://cookbook.chromadb.dev/security/auth-1.0.x/).

Because the official client exists and is usable, it is the one choice
for this change — no raw-HTTP fallback.

## Goals / Non-Goals

**Goals:**

- A `ChromadbConnector` with `name = "chromadb"` and caller-declared
  `ChromadbStream(spec, collection_pattern, time_field, time_encoding)`
  bindings, behaviorally isomorphic to the valkey connector's
  obligations (same error wording shape, same zero-batch drift
  guarantee, same three time encodings).
- Read-only extraction from a Chroma server over `HttpClient`: paged
  collection listing, pattern selection, paged record reads with
  `include=["documents", "metadatas"]` (never embeddings).
- Deterministic output: full pagination → sort by `(collection name, id)`
  → fixed 10,000-row batches, so an unchanged source reruns byte-identical.
- Tests green with the client entirely faked (no live server required).

**Non-Goals:**

- No vector search (`query`), no embedding generation, no writes of any
  kind (add/upsert/update/delete/create/reset), no collection or tenant
  administration.
- No `PersistentClient`/`EphemeralClient` file-based sources — this
  change targets a server source; local paths are a possible follow-up.
- No schema introspection or auto-discovery of streams — streams stay
  caller-declared (no `schemas.py`).
- No server-side `where` pushdown of the window predicate (see
  Decision 4); no `where_document` filtering.
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 9.

## Decisions

1. **Package layout mirrors the house arbitrary-source pattern**: a new
   `src/balt/connectors/chromadb/` folder with `__init__.py` re-exporting
   `ChromadbConnector`, `ChromadbStream`, and `ChromadbSettings`,
   `connector.py`, `README.md`, `CHANGELOG.md`. **No `schemas.py`**: per
   the house constraint, fixed house schemas (postgres/buildkite) get
   module-level `StreamSpec` constants while arbitrary/schemaless sources
   get caller-declared bindings (neo4j/valkey). Chroma collections are
   schemaless — every collection defines its own metadata keys — so there
   are no fixed module-level stream constants to declare, and the
   caller's `StreamSpec` arrives with each binding. The contract gate
   discovers `ChromadbConnector` structurally.
2. **`HttpClient`, not `PersistentClient`.** This is a server source:
   `HttpClient(host, port, ssl, ..., tenant, database)` targets the
   deployed Chroma server, while the official docs state `PersistentClient`
   is for local development and testing only (client reference above).
   Defaults are `localhost:8000`, `ssl=False`, default tenant/database —
   so `BALT_CHROMADB_HOST`/`BALT_CHROMADB_PORT` default to `localhost`/
   `8000`. Token auth uses the documented `Settings` token-authn provider
   with the `X-Chroma-Token` transport header, only when a token is
   configured.
3. **`ChromaStream(spec, collection_pattern=None, time_field,
   time_encoding)`.** `collection_pattern` is a case-sensitive glob matched
   with `fnmatch.fnmatchcase` against collection names; `None` matches
   every collection. One stream may merge several collections (e.g.
   sharded `docs_*` collections). Non-matching collections are never read.
4. **Window placement on a metadata field, client-side, with valkey's
   three encodings.** `time_encoding` is `epoch_seconds | epoch_millis |
   iso8601` — the same vocabulary valkey established, and it covers what
   JSON metadata can hold (number epochs, ISO strings); no fourth encoding
   is needed. The window predicate runs **client-side after the paged
   read**, converting per encoding and testing `start <= t < end` against
   tz-aware UTC bounds (missing/NULL time → excluded; present but
   unparseable → `ValueError` naming stream, collection, and id). Server-side
   `where` pushdown is rejected because the official filter schema types
   `$gte`/`$lt`/`$gt`/`$lte` as number-only: pushing down would be correct
   only if the metadata were guaranteed numeric, and a string-typed
   `epoch_*` or any `iso8601` value would silently drop rows or error at
   the server. Client-side filtering is uniform across encodings, matches
   the valkey semantics exactly, and is trivially fake-testable; window
   slicing by the orchestrator bounds the scan.
5. **Field projection with reserved columns.** Declared columns resolve:
   `collection` → the matched collection name, `id` → the record id,
   `document` → the record document, anything else → `metadata[key]`
   (reserved names shadow metadata keys of the same name). Only declared
   columns are read into batches; undeclared metadata is ignored (added
   source fields leave the stream unchanged). An in-window record missing
   a declared column (including `document=None` when `document` is
   declared) raises naming stream/column with zero batches, after all
   records are collected and window-filtered — the valkey two-phase
   validate-then-emit shape, which the deterministic sort makes free.
6. **Embedding vectors are deliberately out of scope.** Reads request
   `include=["documents", "metadatas"]` (ids always come back), so
   embeddings, `uris`, and `data` are never transferred. Justification:
   the house target is fixed narrow columnar schemas for lakehouse loads;
   embeddings are large, high-dimensional, derived artifacts (recomputable
   from documents) whose numeric vectors do not fit the declared-schema
   ETL model, and shipping them would multiply memory and I/O for data
   the destination (Iceberg/Delta/CSV) rarely wants raw. Callers needing
   vectors should query the source directly.
7. **Deterministic ordering for idempotent reruns**: page
   `list_collections` (respecting `limit`/`offset`), sort matched
   collection names, page each collection's `get` with a fixed
   `_PAGE_ROWS` limit/offset loop, sort the windowed records by
   `(collection name, id)`, and emit `pa.RecordBatch.from_pylist(records,
   schema=spec.schema)` slices of `_BATCH_ROWS = 10_000`. Record ids are
   unique within a collection, so `(collection, id)` is a total order and
   an unchanged source yields identical batches on rerun. No wall-clock
   time enters the pipeline; bounds come only from `ExtractWindow`.
   Unknown stream names raise listing the declared streams.
8. **Config: `ChromadbSettings` (`pydantic-settings`) + constructor
   overrides.** Constructor arguments → `BALT_CHROMADB_HOST`,
   `BALT_CHROMADB_PORT`, `BALT_CHROMADB_SSL`, `BALT_CHROMADB_TOKEN`,
   `BALT_CHROMADB_TENANT`, `BALT_CHROMADB_DATABASE` → defaults
   `localhost`, `8000`, `false`, unset (no auth), server default
   tenant/database (mirroring `HttpClient`'s own defaults). A
   non-integer port or invalid value is a config error, so its message
   names the offending `BALT_CHROMADB_*` variable. The client is built
   lazily per extract behind the optional extra: the missing extra raises
   `ImportError` naming `balt-etl[chromadb]` (ADR 0003), and the
   `chromadb = ["chromadb>=1.5.9"]` extra is declared in
   `[project.optional-dependencies]`, `all`, and `dev` (dev ships every
   driver today). Connection failure on the first server call raises
   `ConnectionError("chromadb connection failed: ...")` before any batch;
   later read failures raise `ConnectionError("chromadb read failed:
   ...")`; both chain to the original exception. Config/import errors are
   eager (raised when `extract()` is called).
9. **Independent duplicate of the valkey approach, by house precedent.**
   The isomorphism with `balt.connectors.valkey` is intentional but
   structural only: per AGENTS.md and valkey's Decision 7, this connector
   has **no shared base class, no shared helpers, and no cross-imports**
   with any other connector package (`balt.connectors.chromadb` imports
   nothing from `balt.connectors.valkey` or vice versa; the postgres/
   redshift precedent). Each stands alone behind the structural protocol.
10. **Tests fake the client.** `tests/test_chromadb_connector.py` patches
    the client-construction seam with an in-memory fake implementing
    `list_collections`/`count_collections`/`get_collection` and
    `collection.get(...)` so the five mandated cases plus pattern
    matching, (collection, id) sort determinism, all three encodings
    selecting the same window, config precedence, read-only method
    auditing, and batching at `_BATCH_ROWS=2` run without a server. The
    contract gate registers a `_chromadb_contract_case` factory the same
    way.

## Risks / Trade-offs

- **Full-window materialization in memory**: required for the
  `(collection, id)` sort and the zero-batch validation guarantee; bounded
  by the orchestrator's window slicing, same trade-off as valkey/hubspot.
- **No server-side window pushdown**: a stream over a huge collection
  reads every record before filtering. Accepted for correctness (the
  number-typed `where` operators cannot express `iso8601` bounds and
  cannot verify stored types); pushdown with client-side re-verification
  is a possible later optimization.
- **`limit`/`offset` paging is not a snapshot**: records written during a
  paged read may shift pages. The idempotency contract is scoped to
  unchanged sources, and reruns reconcile via `overwrite_partition`.
- **Reserved column names shadow metadata keys**: a collection storing
  metadata literally keyed `id`/`document`/`collection` cannot expose it
  under that name (rename in the `StreamSpec` projection is not possible —
  the caller must alias at declaration or accept the reserved meaning).
  Documented; edge-case only.
- **No live integration test**: same seam as the other connectors — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the extra to `pyproject.toml`, and archives
the change.
