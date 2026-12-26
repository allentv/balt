# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `neo4j`
and `valkey` exemplars establish caller-declared bindings for
arbitrary-source connectors: a stream tuple on the constructor, no
`schemas.py`, no introspection, full materialization of the window before
emission so schema drift raises with zero batches. This connector follows
that shape. House constraints from AGENTS.md apply verbatim: structural
protocol only (no base classes, no registries), half-open `ExtractWindow`
bounds derived only from the window, no cross-connector shared code,
optional SDKs lazy-imported behind an ADR 0003 extra with errors naming
`balt-etl[<extra>]`, per-connector pydantic-settings with a `BALT_<NAME>_`
prefix, and the five mandated test cases.

Driver facts verified against official sources (2026-12-26):

- The official Pinecone Python SDK is **`pinecone` on PyPI, version
  11.1.0** (published 2026-12-18, requires Python >=3.10), "Pinecone
  Python SDK", `pip install pinecone`
  (https://pypi.org/project/pinecone); the earlier `pinecone-client`
  package is frozen at 6.0.0 and marked "Pinecone client (DEPRECATED)"
  (https://pypi.org/project/pinecone-client). Docs:
  https://sdk.pinecone.io/python/, source:
  https://github.com/pinecone-io/python-sdk.
- Control-plane client: `pinecone.Pinecone(api_key=..., host=...)`;
  `api_key` otherwise reads `PINECONE_API_KEY` and `host` otherwise reads
  `PINECONE_CONTROLLER_HOST` then the public API
  (https://sdk.pinecone.io/python/reference/pinecone.html).
- Data-plane client: `pc.index(name=...)` resolves one index's host with a
  describe-index lookup; `pc.index(host=...)` connects directly; the index
  client exposes `close()` for lifecycle
  (https://sdk.pinecone.io/python/reference/sync-index.html).
- Record enumeration: `index.fetch_by_metadata(filter=..., namespace=...,
  limit=..., pagination_token=...)` returns one page of records whose
  metadata matches a filter as a map of record id to vector (values plus
  metadata), with `pagination.next` to reach the rest; the filter must
  carry at least one condition and `limit` defaults to 100 with a documented
  API maximum of 10,000
  (https://sdk.pinecone.io/python/reference/sync-index.html,
  https://docs.pinecone.io/reference/api/2026-10/data-plane/fetch_by_metadata).
  The operation reached general availability on 2026-04-28
  (https://docs.pinecone.io/release-notes/2026).
- `index.list(...)` returns record IDs only, in sorted bitwise "C"
  collation order, and is **"supported only for serverless indexes"**
  (https://docs.pinecone.io/reference/api/2026-10/data-plane/list), so it
  cannot serve as the enumeration or ordering primitive.
- Metadata filter language: `$eq`/`$ne` accept number, string, boolean;
  **`$gt`/`$gte`/`$lt`/`$lte` are Number-only**; `$exists` checks field
  presence; `$and` joins clauses
  (https://docs.pinecone.io/guides/search/filter-by-metadata). Legacy vector
  indexes use the same operator table — the legacy query guide defers to it
  (https://docs.pinecone.io/guides/legacy/vectors-api/query-vectors).
- Exception hierarchy: everything derives from `PineconeError`, with
  `PineconeConnectionError`, `PineconeTimeoutError`, `NotFoundError` (404),
  and `ApiError` subclasses among them
  (https://sdk.pinecone.io/python/reference/exceptions.html).

## Goals / Non-Goals

**Goals:**

- A `PineconeConnector` with `name = "pinecone"` and caller-declared
  `PineconeStream(spec, time_field, time_encoding, prefix)` bindings,
  behaviorally isomorphic to the neo4j/valkey obligations (same error
  wording shape, same zero-batch drift guarantee).
- Server-side window narrowing where the filter language supports it,
  with an authoritative client-side half-open check that can never drop an
  in-window record.
- Deterministic output: id-deduplicated, id-sorted, fixed 10,000-row
  batches; read-only calls only; tests green with the SDK entirely faked
  (no live project required).

**Non-Goals:**

- No schema-based (document) indexes and no legacy Records API — this
  connector targets vector indexes (created from `dimension`/`metric`)
  through the vectors data-plane API; document indexes reject those
  operations with 400 by design
  (https://docs.pinecone.io/reference/api/2026-10/data-plane/fetch_by_metadata).
- No vector values in the output, no embedding/inference calls, no writes
  of any kind (upsert/update/delete/import), no control-plane index
  management.
- No schema introspection or stream auto-discovery — streams stay
  caller-declared (no `schemas.py`).
- One index and one namespace per connector instance: no index-name
  patterns, no cross-index fan-out; callers construct one connector per
  source.
- No shared base class or shared module with any other connector — the
  protocol is structural (house precedent: postgres/redshift, valkey
  Decision 7).

## Decisions

1. **Package layout mirrors the house keyspace pattern**: a new
   `src/balt/connectors/pinecone/` folder with `__init__.py` re-exporting
   only `PineconeConnector`, `PineconeStream`, and `PineconeSettings`,
   plus `connector.py`, `README.md`, `CHANGELOG.md`. **No `schemas.py`**:
   Pinecone record metadata is arbitrary and schemaless — any field can be
   added per record — so schemas arrive with the caller's stream bindings
   exactly as in neo4j/valkey; the postgres/buildkite module-level
   `StreamSpec` pattern is reserved for sources with fixed house schemas,
   which this source does not have. The contract gate discovers
   `PineconeConnector` structurally.
2. **Enumeration is `fetch_by_metadata`, not `list()`+`fetch()` and not
   `query()`.** `list()` is serverless-only and returns IDs without
   metadata, which would force a full-namespace scan plus client-side
   filtering and break on pod-based indexes; `query()` requires a query
   vector, pulling inference into a read path. `fetch_by_metadata` filters
   on the server, returns metadata directly, and works on any index served
   by the vectors API (both serverless and pod-based). Pages are followed
   via `pagination.next` with `limit=_BATCH_ROWS` (10,000 — the documented
   API maximum), collecting into a dict keyed by record id so overlapping
   or repeated ids deduplicate for free.
3. **Window filter: server-side narrowing, client-side authority.**
   Because range operators are Number-only, the filter is built per
   encoding:
   - `epoch_seconds` / `epoch_millis`: `{"$and": [{tf: {"$gte": lo}},
     {tf: {"$lt": hi}}]}` where `lo = floor(start)`, `hi = ceil(end)` in
     the encoding's unit (seconds or milliseconds). Bounds are deliberately
     widened by floor/ceil so float rendering of the datetime can only
     admit a superset — it can never exclude an in-window record.
   - `iso8601`: `{tf: {"$exists": true}}` — the filter language offers no
     string ranges, so the server only narrows to records that carry the
     time field at all.

   The client-side check is always authoritative: parse the value per the
   encoding (same conversion table as valkey — `fromtimestamp` for epoch
   values, `fromisoformat` for ISO strings with `Z` normalized to
   `+00:00`, naive interpreted as UTC), then test
   `window.start <= t < window.end` against the tz-aware UTC bounds. A
   missing/NULL `time_field` excludes the record (SQL NULL semantics); a
   present but unparseable value raises `ValueError` naming stream and
   record id, before any batch. Bounds come only from `ExtractWindow` —
   no wall-clock time ever enters `extract()`.
4. **Deterministic id order for idempotent reruns.** Pages arrive in
   server order (unspecified for `fetch_by_metadata`), so records are
   collected into a dict keyed by record id — deduplicating any page
   overlap — then sorted lexicographically by id before emission. Record
   ids are unique within a namespace, giving a total order and a
   tie-breaker for free: an unchanged index yields byte-identical batches
   on rerun.
5. **Record shape: `id` plus declared metadata; vectors excluded.**
   Each emitted row carries the record id in a required string `id` column
   (never read from metadata — Pinecone ids are the source of truth and
   need not be duplicated into metadata) and the declared columns projected
   from the record's metadata dict. Vector values are never read: they are
   index-dimension-specific float payloads belonging to the embedding
   model, not to the business record, and including them would make every
   output schema depend on the index dimension and bloat row width for
   loads that consume metadata. `fetch_by_metadata` returns values
   regardless (no omit flag exists), so exclusion is a projection decision,
   documented rather than bandwidth-saving. The constructor validates each
   stream: the schema must declare `id` as `pa.string()` and `time_field`
   as a tz-aware timestamp, else `ValueError` names the stream and column.
6. **Three-phase extract: collect, validate, emit.** Phase 1 pages
   `fetch_by_metadata`, applies the prefix check (`id.startswith(prefix)`,
   client-side — the filter language matches metadata only, never IDs),
   parses/window-filters, and projects rows. Phase 2 validates that every
   in-window row carries all declared columns (neo4j/valkey pre-validation
   — free here because the window is already materialized), raising
   `ValueError` naming stream and missing columns with zero batches.
   Phase 3 sorts by id and yields `pa.RecordBatch.from_pylist(rows,
   schema=spec.schema)` slices of `_BATCH_ROWS = 10_000`; an empty window
   yields zero batches. Unknown stream names raise `KeyError` listing the
   declared streams. Config and import errors are eager (raised when
   `extract()` is called); SDK failures translate during consumption —
   `NotFoundError` resolving the index raises an error naming
   `BALT_PINECONE_INDEX` chained to the original, connection/timeout
   failures raise `ConnectionError("pinecone connection failed: ...")` and
   other API failures `ConnectionError("pinecone read failed: ...")`, both
   chained. The index client is closed by `finally` on every path —
   success, failure, or abandonment of the returned iterator.
7. **Config: `PineconeSettings` (pydantic-settings) + constructor
   overrides.** Fields under prefix `BALT_PINECONE_`: `api_key` (required),
   `index` (required), `environment` (optional), `namespace` (default
   `""` = the index's default namespace). Constructor arguments
   `api_key/index/environment/namespace` win over environment values.
   `environment` is the modern reinterpretation of the legacy Pinecone
   "environment" concept (region-style deployment names are gone in the
   2026-10 API): it maps to the control-plane endpoint
   `Pinecone(host=...)`, defaulting to the public API, while the
   data-plane host is resolved from the index name. Missing `api_key` /
   `index` raise config errors naming `BALT_PINECONE_API_KEY` /
   `BALT_PINECONE_INDEX`; the SDK's own `PINECONE_API_KEY` fallback is
   deliberately not relied on, so balt configuration stays uniform.
8. **Lazy optional extra (ADR 0003).** `import pinecone` happens inside a
   function; `ImportError` names
   `pip install "balt-etl[pinecone]"`. The extra
   `pinecone = ["pinecone>=11.1.0"]` is proposed for
   `[project.optional-dependencies]`, `all`, and `dev` (dev ships every
   driver today) — tasks propose it; pyproject.toml is edited only during
   implementation. Core dependencies stay `pyarrow` + `pydantic-settings`.
9. **Read-only by construction.** The connector calls exactly four things:
   `Pinecone(...)`, `pc.index(name=...)`, `index.fetch_by_metadata(...)`,
   and `index.close()`. No write method (`upsert`, `update`, `delete`,
   `start_import`, `documents.*`) is reachable from this package, and the
   test fake asserts it by raising on any mutating call.
10. **Independent duplicate, by house precedent.** No base class, no
    shared helpers, no cross-imports with any other connector package —
    `balt.connectors.pinecone` imports nothing from sibling connector
    packages and stands alone behind the structural protocol.
11. **Tests fake the SDK at the `pinecone.Pinecone` seam.**
    `tests/test_pinecone_connector.py` patches the client constructor with
    an in-memory fake whose fake index implements
    `fetch_by_metadata`/`close` (and raises on write methods), so the five
    mandated cases plus pagination dedupe/sort determinism, prefix scoping,
    server-filter construction per encoding, configuration precedence, and
    batching at `_BATCH_ROWS=2` run without a live Pinecone project. The
    contract gate registers a `_pinecone_contract_case` factory the same
    way.

## Risks / Trade-offs

- **Full-window materialization in memory**: required for the zero-batch
  validation guarantee and the global id sort; bounded by the
  orchestrator's window slicing, same trade-off as valkey/neo4j.
- **Values travel but are discarded**: `fetch_by_metadata` returns vector
  values with every page and there is no omit flag, so egress is not
  reduced by the id/metadata projection; the server-side window filter is
  what bounds traffic, and the `iso8601` path (presence filter only) reads
  every record carrying the time field in the namespace — numeric time
  fields are the cost-efficient choice.
- **Prefix is client-side**: the filter language cannot match IDs, so a
  prefix only discards after fetch; multiple prefixed streams over one
  namespace re-fetch the same windowed records. Callers should use one
  stream per namespace or a namespace per record family.
- **Widened server bounds fetch a superset** (floor/ceil): slightly more
  records than the window, always re-cut exactly client-side; the
  alternative (exact float bounds) risks dropping a boundary record, which
  the superset invariant forbids.
- **Wrong-typed time values never reach the client** on numeric encodings
  (a string does not satisfy a Number range), so they are excluded rather
  than raised on — consistent with a range predicate's NULL-like behavior;
  on the `iso8601` path every present value is parsed and raises if
  malformed.
- **Index-type mismatch fails loudly**: document and legacy Records API
  indexes reject vectors-API operations with 400, surfacing as a chained
  `ConnectionError` naming the failing read — the documented Non-Goal.
- **No live integration test**: same seam as the other connectors — the
  contract gate plus the mocked five-case suite is the verification.
