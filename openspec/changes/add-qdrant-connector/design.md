# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `valkey`
and `neo4j` exemplars establish caller-declared bindings for
arbitrary/schemaless sources: a stream tuple on the constructor, no
`schemas.py`, no introspection, pre-validation so schema drift raises with
zero batches. Qdrant collections are schemaless (payloads are arbitrary
JSON per point), so this connector follows that same pattern.

Driver facts verified against official sources:

- The official Qdrant Python client is **`qdrant-client` on PyPI, version
  1.21.0** (released 2026-12-21), `requires-python >=3.11` — satisfied by
  this repo's `>=3.13` floor (https://pypi.org/project/qdrant-client,
  https://pypi.org/rss/project/qdrant-client/releases.xml). Runtime deps:
  `httpx[http2]`, `grpcio`, `pydantic`, `protobuf`, `numpy`, `portalocker`.
- Client construction: `QdrantClient(url=..., api_key=..., port=6333,
  prefer_grpc=False, https=None, timeout=..., host=...)`; `location="
  :memory:"` selects the built-in local mode, and when `url`/`host` are
  omitted it defaults to `localhost:6333`
  (https://github.com/qdrant/qdrant-client/blob/master/qdrant_client/qdrant_client.py).
  Construction performs no request-path I/O, and `close()` exists to release
  the underlying HTTP client.
- Extraction API: `client.scroll(collection_name, scroll_filter=None,
  limit=10, order_by=None, offset=None, with_payload=True,
  with_vectors=False, ...) -> tuple[list[Record], PointId | None]`;
  the docstring states "points sorted by id in ascending order", the
  continuation token is `next_page_offset` (`None` when exhausted), and
  `with_vectors=False` is already the default
  (https://github.com/qdrant/qdrant-client/blob/master/qdrant_client/qdrant_client.py,
  https://api.qdrant.tech/api-reference/points/scroll-points — "By default,
  all resulting points are sorted by {id}").
- A `Record` carries `id`, `payload: Optional[dict]`, and
  `vector: Optional[...]` — payload is the record body we project from
  (https://github.com/qdrant/qdrant-client/blob/master/qdrant_client/http/models/models.py).
- Payload filtering: server-side range filters exist —
  `models.FieldCondition(key=..., range=models.Range(gt/gte/lt/lte))` for
  numbers and `models.DatetimeRange` for datetime values
  (https://qdrant.tech/documentation/search/filtering,
  https://qdrant.tech/documentation/snippets/filter-condition/datetime-range/index.md).
- Errors: transport failures are wrapped in
  `qdrant_client.http.exceptions.ResponseHandlingException` (with the
  original in `.source`); non-2xx responses raise `UnexpectedResponse`
  (both subclass `ApiException`)
  (https://github.com/qdrant/qdrant-client/blob/master/qdrant_client/http/exceptions.py,
  https://github.com/qdrant/qdrant-client/blob/master/qdrant_client/http/api_client.py).
- Authentication: `api_key` is a first-class constructor argument (API-key
  header auth for Qdrant Cloud and secured servers)
  (https://qdrant.tech/documentation/guides/security).

Because the official client exists and is usable, it is the one choice for
this change — no third-party fallback.

## Goals / Non-Goals

**Goals:**

- A `QdrantConnector` with `name = "qdrant"` and caller-declared
  `QdrantStream(spec, collection, time_field, time_encoding)` bindings,
  behaviorally isomorphic to the valkey connector's obligations (same
  error wording shape, same zero-batch drift guarantee, same three time
  encodings).
- Payload-only, read-only extraction: vectors are never requested, no
  write method is ever called.
- Deterministic output from the scroll API's documented point-id order,
  with fixed 10,000-row batches.
- Tests green with the client entirely faked (no live server required).

**Non-Goals:**

- No vector search, upsert, collection/index management, quantization, or
  any other write or admin operation.
- No schema introspection or auto-discovery of collections — streams stay
  caller-declared (no `schemas.py`).
- No local-mode (`:memory:`) execution path in the connector: it is a
  client test convenience, not a source deployment mode. Configuration is
  URL-based against a real deployment.
- No server-side window pushdown in this change (see Decision 3).
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 7.

## Decisions

1. **Package layout follows the schemaless-source pattern**: a new
   `src/balt/connectors/qdrant/` folder with `__init__.py` re-exporting
   only `QdrantConnector` and `QdrantStream`, `connector.py`,
   `README.md`, `CHANGELOG.md`. No `schemas.py`: Qdrant payloads are
   arbitrary and schemaless (the server does not enforce a payload
   schema), so — like neo4j and valkey — schemas arrive with the caller's
   stream bindings and there are no fixed module-level stream constants
   to declare. The contract gate discovers `QdrantConnector`
   structurally. This is the pattern AGENTS.md prescribes for
   arbitrary/schemaless sources; the postgres/buildkite `schemas.py`
   pattern applies to sources with fixed house schemas.
2. **Window placement on a declared payload `time_field` with explicit
   encodings.** Each binding declares `time_field` (a payload key) and
   `time_encoding` ∈ `epoch_seconds | epoch_millis | iso8601`, mirroring
   valkey: numeric values convert via
   `datetime.fromtimestamp(v, tz=UTC)` (after `/1000` for millis),
   `iso8601` strings via `datetime.fromisoformat` with tz-aware values
   normalized to UTC and naive values interpreted as UTC. The half-open
   test is `start <= t < end` against the tz-aware UTC window bounds.
   Missing/NULL `time_field` → excluded (SQL NULL semantics); present but
   unparseable → `ValueError` naming the stream, raised before any batch.
   Bounds come only from `ExtractWindow`; no wall-clock time enters the
   pipeline.
3. **Client-side window filtering; server-side range filters deliberately
   not used for windowing.** Qdrant supports numeric `Range` and
   `DatetimeRange` payload filters that could push `[start, end)` into
   `scroll_filter`. Rejected for this change: (a) a range filter silently
   drops points whose `time_field` is present but typed differently than
   the declared encoding expects, whereas the valkey-compatible contract
   requires an unparseable value to *raise* — pushdown would change
   observable behavior; (b) the `DatetimeRange` path depends on server
   datetime support/version, while client-side conversion is uniform
   across all three encodings; (c) the connector contract already
   materializes the windowed records for the zero-batch pre-validation
   (Decision 4), so pushdown would save payload transfer but not the
   validation pass. Filtering every scrolled payload keeps one semantics
   path, exactly mirroring the valkey exemplar. A `scroll_filter`
   pushdown for the numeric encodings is a documented future
   optimization that would need to preserve the raise-on-unparseable
   rule.
4. **Deterministic ordering: rely on scroll's documented point-id order;
   two-phase validate-then-emit.** The scroll API guarantees points
   sorted by id ascending, and `next_page_offset` continues that order —
   an unchanged collection therefore yields byte-identical batches on
   rerun, so no client-side re-sort is needed (and sorting mixed
   integer/UUID ids client-side would only risk diverging from the
   server's defined order). Phase 1 paginates `scroll(collection_name,
   limit=..., offset=..., with_payload=True, with_vectors=False)` to
   completion, converts/window-filters payloads, and records each point's
   id as an ordering token; phase 2 validates that every in-window record
   carries all declared columns (neo4j/valkey-style pre-validation,
   raising `ValueError` naming stream and missing columns with zero
   batches); phase 3 emits `pa.RecordBatch.from_pylist(records,
   schema=spec.schema)` slices of `_BATCH_ROWS = 10_000` in collected
   order. Unknown stream names raise listing the declared streams.
   Config/import errors are eager (raised when `extract()` is called);
   connection/command errors translate during consumption.
5. **Vectors excluded; payload only.** `with_vectors=False` (the client
   default, passed explicitly) means stored vectors are never
   transferred, and output records are the declared payload fields only.
   Rationale: vectors are high-dimensional floats that balt's
   tabular sinks do not model, they would dwarf the payload data in
   every batch, and the declared `StreamSpec` columns already express the
   record contract — same rationale as valkey excluding the key itself:
   the point id is an ordering token, not a record column. The
   server-side `with_payload` list could pre-project payload keys, but
   `with_payload=True` plus client-side projection keeps a single
   projection path that also serves the schema-drift rules.
6. **Config: `QdrantSettings` (`pydantic-settings`) + constructor
   overrides.** Resolution: constructor `url`/`api_key` →
   `BALT_QDRANT_URL`/`BALT_QDRANT_API_KEY` → default
   `http://localhost:6333` with no API key. The client is built lazily
   per extract via `QdrantClient(url=url, api_key=api_key)` and closed on
   every path. Failures translate as: `ResponseHandlingException`
   (transport) → `ConnectionError("qdrant connection failed: ...")`;
   `ApiException`/`UnexpectedResponse` (server rejected the command, e.g.
   unknown collection) → `ConnectionError("qdrant command failed: ...")`;
   both chained to the original exception so the httpx error or HTTP
   status stays visible. An unusable URL is a config error, so its
   message names `BALT_QDRANT_URL`; a rejected key surfaces through the
   chained server error (the server owns that verdict). The missing extra
   raises `ImportError` naming `balt-etl[qdrant]` (ADR 0003); the
   `qdrant` extra is declared as `qdrant-client>=1.21.0` in
   `[project.optional-dependencies]`, `all`, and `dev` (dev ships every
   driver today).
7. **Independent duplicate, by house precedent.** No cross-connector
   shared code: `balt.connectors.qdrant` imports nothing from any other
   connector package (no base class, no shared window/filter helpers).
   The duplication of valkey's window/validation logic is deliberate —
   postgres/redshift and valkey's redis requirement establish
   duplication-over-coupling as the house rule behind the structural
   protocol.
8. **Tests fake the client at the factory seam.**
   `tests/test_qdrant_connector.py` patches the connector's client
   factory with an in-memory fake implementing `scroll`/`close` (paging
   via `next_page_offset`, returning `Record`-like objects with
   `id`/`payload`/`vector`) so the five mandated cases plus pagination
   determinism, encoding conversion, vector exclusion, config
   precedence, and batching at `_BATCH_ROWS=2` run without a server.
   The contract gate registers a `_qdrant_contract_case` factory the same
   way. Qdrant's local `:memory:` mode was considered for tests and
   rejected: the error-path cases (connection refused, server-rejected
   command) still require fault injection, and the fake keeps the suite
   uniform with the other connectors.

## Risks / Trade-offs

- **Full-collection scroll on every extract** → accepted for
  correctness and one semantics path (Decision 3); payload-only reads
  (`with_vectors=False`) keep the transfer to record data, windows are
  orchestrator-sliced, and a numeric `scroll_filter` pushdown is the
  documented follow-up if large collections make this hot.
- **Pre-validation materializes the windowed records in memory** →
  required for the zero-batch drift guarantee (same trade-off as
  valkey/neo4j); bounded by the window, not by collection size.
- **Scroll is not a snapshot**: points written/removed during pagination
  may be seen inconsistently. The idempotency contract is scoped to
  unchanged sources, and reruns reconcile via `overwrite_partition`.
- **A rejected API key or unknown collection arrives as a server error,
  not a config error** → the chained `qdrant command failed` message
  preserves the HTTP status and server body for diagnosis.
- **Payload type drift (e.g. epoch stored as string)** → explicit
  encodings convert or raise deterministically; unparseable in-window
  values raise naming the stream with zero batches rather than silently
  dropping data.
- **No live integration test** → same seam as the other connectors: the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the extra to `pyproject.toml`, and archives
the change. A server-side numeric range-filter pushdown is an optional
later optimization, not part of this change.
