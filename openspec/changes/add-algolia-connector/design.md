# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `neo4j`
and `valkey` exemplars establish caller-declared bindings for
arbitrary-schema sources: a stream tuple on the constructor, no
`schemas.py`, pre-validation so schema drift raises with zero batches.
The API connectors `typeform`/`ashby` instead ship module-level
`schemas.py` constants because their sources have fixed house schemas;
Algolia indexes do not, so the valkey/neo4j pattern applies here.

Driver facts verified against official sources:

- The official Algolia Python client is **`algoliasearch` on PyPI, version
  4.56.0** (released 2026-12-15)
  (https://pypi.org/project/algoliasearch), maintained at
  https://github.com/algolia/algoliasearch-client-python; the v4 upgrade
  guide prescribes `pip install 'algoliasearch>=4.0,<5.0'`
  (https://www.algolia.com/doc/libraries/sdk/upgrade/python).
- The sync client is `SearchClientSync(app_id, api_key)` imported from
  `algoliasearch.search.client`; it exposes `browse(index_name,
  browse_params=...) -> BrowseResponse` and `close()`
  (https://www.algolia.com/doc/libraries/sdk/methods/search/browse —
  Python example; method source at
  https://github.com/algolia/algoliasearch-client-python/blob/main/algoliasearch/search/client.py).
- `browse` retrieves records up to **1,000 per request**, requires the
  `browse` API-key ACL, and paginates by cursor: the response carries
  `hits` plus `cursor`, and "the last page of the response does not return
  a `cursor` attribute"; the cursor is passed back as the `cursor`
  browse parameter (https://www.algolia.com/doc/rest-api/search/browse,
  which publishes the OpenAPI schema for
  `POST /1/indexes/{indexName}/browse`).
- The browse request schema accepts `numericFilters`,
  `attributesToRetrieve`, `filters`, `query`, and `cursor`
  (same OpenAPI reference). `numericFilters` is a flat list of comparison
  strings combined with AND, supporting `<`, `<=`, `=`, `!=`, `>=`, `>`
  plus inclusive `low TO high` ranges; it only filters **numeric**
  attributes, values are limited to ±4611686018427387 with three-decimal
  precision (https://www.algolia.com/doc/api-reference/api-parameters/numericFilters) —
  epoch seconds (~1.7e9) and epoch milliseconds (~1.7e12) fit comfortably.
- Browse returns records "ranked by attributes and custom ranking", i.e.
  in the index's ranking-settings order — not a stable contractual order
  (https://www.algolia.com/doc/libraries/sdk/methods/search/browse).
- Algolia records are "schemaless JSON objects", and every record has a
  unique string `objectID` (https://www.algolia.com/doc/rest-api/search —
  Records tag; `Hit.object_id` is required in the client's model).
- The client's exception hierarchy lives in
  `algoliasearch.http.exceptions`: `AlgoliaException` (base),
  `RequestException`, `AlgoliaUnreachableHostException` (all hosts failed),
  `AlgoliaApiException` (API error response)
  (https://github.com/algolia/algoliasearch-client-python/blob/main/AGENTS.md).
- The Search API hosts are `https://{appId}.algolia.net` with the
  documented multi-host retry strategy implemented by all official
  clients (OpenAPI info section of
  https://www.algolia.com/doc/rest-api/search/browse).

Because the official client exists and is usable, it is the one choice for
this change — no raw-HTTP fallback.

## Goals / Non-Goals

**Goals:**

- An `AlgoliaConnector` with `name = "algolia"` and caller-declared
  `AlgoliaStream(spec, time_field, time_encoding, index)` bindings,
  behaviorally isomorphic to the valkey connector's obligations (same
  error wording shape, same zero-batch drift guarantee).
- Cursor-based `browse` extraction with server-side window narrowing for
  numeric time attributes and an explicit client-side half-open window
  check for every stream.
- Deterministic output: collect the window, sort by `objectID`, emit fixed
  10,000-row batches.
- Strictly read-only call surface: only `browse` (plus client lifecycle)
  is ever invoked.
- Tests green with the client entirely faked (no live Algolia app needed).

**Non-Goals:**

- No index management, settings, synonym/rule, or record-writing APIs —
  no `save_objects`, `push_objects`, `clear_objects`, `delete_index`, or
  settings calls, ever.
- No schema introspection or auto-discovery of index attributes — streams
  stay caller-declared (no `schemas.py`).
- No query/relevance features (search strings, facet filters, ranking
  customization): extraction is an export, not a search.
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decision 8.
- No `search_single_index` pagination path: search caps result pages
  (`paginationLimitedTo`) and orders by relevance; `browse` is the
  export-oriented API.

## Decisions

1. **Package layout follows the caller-declared pattern.** A new
   `src/balt/connectors/algolia/` folder with `__init__.py` re-exporting
   only `AlgoliaConnector` and `AlgoliaStream`, `connector.py`,
   `README.md`, `CHANGELOG.md`. No `schemas.py`: Algolia documents records
   as schemaless JSON objects, so schemas arrive with the caller's stream
   bindings (valkey/neo4j pattern), unlike typeform/ashby whose sources
   have fixed house schemas. The contract gate discovers
   `AlgoliaConnector` structurally.
2. **Stream binding and config surface.**
   `AlgoliaStream(spec, time_field, time_encoding, index=None)` validates
   `time_encoding` against `{"epoch_seconds", "epoch_millis",
   "iso8601"}`; `AlgoliaConnector(*, streams, app_id=None, api_key=None,
   index=None)` rejects duplicate/unknown stream names. Credentials
   resolve constructor argument → `BALT_ALGOLIA_APP_ID` /
   `BALT_ALGOLIA_API_KEY` (no default — both are required); a stream's
   index resolves `stream.index` → constructor `index` →
   `BALT_ALGOLIA_INDEX`. Unresolved config raises before any client is
   built, naming the environment variable.
3. **Window placement per `time_encoding`, narrowed server-side when
   numeric.** Each record's `time_field` value converts per the binding:
   `epoch_seconds` → `datetime.fromtimestamp(v, tz=UTC)`; `epoch_millis`
   → same after `/1000` (int or float accepted); `iso8601` →
   `datetime.fromisoformat`, tz-aware values normalized to UTC and naive
   values interpreted as UTC. The half-open test is `start <= t < end`
   against tz-aware UTC window bounds; missing/NULL `time_field` → record
   excluded (SQL NULL semantics); present but unparseable → `ValueError`
   naming stream and `objectID`. For the two epoch encodings the browse
   request additionally pushes the window down as
   `numericFilters: ["<field> >= <start_s>", "<field> < <end_s>"]` (flat
   list = AND, comparisons exclusive on the end — exactly `[start, end)`),
   so unchanged index pages outside the window are never transferred; the
   client-side half-open check still runs on every returned record and is
   the semantic source of truth. `iso8601` streams cannot narrow
   server-side (`numericFilters` only compares numbers) and browse the
   whole index, filtered client-side. No wall-clock time enters the
   pipeline; bounds come only from `ExtractWindow`.
4. **Cursor browse loop.** Per stream, call
   `client.browse(index_name, browse_params=...)` with `query: ""`,
   `attributesToRetrieve` = the declared columns, and the
   `numericFilters` narrowing from Decision 3; follow `response.cursor`
   via `browse_params={"cursor": ...}` until the response carries no
   cursor, collecting hits. `browse` is the export API (1,000 records per
   request, `browse` ACL) and avoids search's relevance ordering and page
   caps. The client is created lazily per extract with
   `SearchClientSync(app_id, api_key)` and `close()`d on every path.
5. **Deterministic order: sort the collected window by `objectID`.**
   Browse's own order follows the index's ranking settings (attributes +
   custom ranking), which is not a stable contract; `objectID` is unique
   per record, giving a total order and a free tie-breaker, so an
   unchanged index yields byte-identical batches on rerun. All in-window
   records are materialized, then sorted, then sliced into
   `_BATCH_ROWS = 10_000` `pa.RecordBatch.from_pylist(records,
   schema=spec.schema)` batches.
6. **Two-phase extract: validate, then emit.** Phase 1 runs the browse
   loop, converts, and window-filters; phase 2 validates that every
   in-window record carries all declared columns (valkey/neo4j-style
   pre-validation — free here because the deterministic sort already
   requires materializing the window), raising `ValueError` naming stream
   and missing columns with zero batches; phase 3 emits batches. Unknown
   stream names raise listing the declared streams. Config and import
   errors are eager (raised when `extract()` starts, before any network
   I/O); connection and API failures translate during consumption.
7. **Projection is read-only and declared-only.** Only the declared
   columns are requested (`attributesToRetrieve`) and only those keys are
   read from each hit — undeclared source fields never reach a batch even
   if the server returns them. `objectID` is read only for ordering and
   error messages, and only appears in output when the caller declares it.
8. **Config, failures, and the optional extra.** `AlgoliaSettings` is a
   pydantic-settings `BaseSettings` with `env_prefix="BALT_ALGOLIA_"`;
   config errors name the env var (`BALT_ALGOLIA_APP_ID`,
   `BALT_ALGOLIA_API_KEY`, `BALT_ALGOLIA_INDEX`). The lazy import raises
   `ImportError` naming `balt-etl[algolia]` (ADR 0003); the `algolia`
   extra is declared in `[project.optional-dependencies]`, `all`, and
   `dev`. `AlgoliaUnreachableHostException`/`RequestException` translate to
   `ConnectionError("algolia connection failed: ...")` and
   `AlgoliaApiException` (e.g. missing `browse` ACL, index not found) to
   `ConnectionError("algolia browse failed: ...")`, both chained to the
   original exception.
9. **Strictly read-only, independent duplicate.** The connector's code
   path calls only `browse` (verified by a fake client that records every
   call and fails on anything else); indexing/settings methods are never
   referenced. Per house precedent (`postgres`/`redshift`, valkey
   Decision 7): no shared base class, no shared helpers, no cross-imports
   between connector packages — `balt.connectors.algolia` imports nothing
   from other connector packages; it stands alone behind the structural
   protocol.
10. **Tests fake the client.** `tests/test_algolia_connector.py` patches
    the client factory seam with an in-memory fake implementing
    `browse`/`close` (cursor pages, recorded `browse_params`) so the five
    mandated cases plus cursor-loop continuation, numericFilters
    narrowing, encoding conversion, objectID sort determinism, config
    precedence, read-only call surface, and batching at `_BATCH_ROWS=2`
    run without a live Algolia app. The contract gate registers an
    `_algolia_contract_case` factory the same way.

## Risks / Trade-offs

- **Full-window materialization in memory** → required for the
  objectID sort and the zero-batch validation guarantee; bounded by the
  orchestrator's window slicing, same trade-off as valkey/hubspot.
- **Epoch narrowing requires a numeric attribute** → if a caller declares
  `epoch_seconds` but stores the value as a string, the server-side
  `numericFilters` excludes those records; documented in the README, and
  the client-side check keeps semantics correct for the records that do
  arrive. JSON numbers are the natural epoch representation in Algolia.
- **`numericFilters` magnitude/precision limits** (±4.6e15, three
  decimals) → epoch seconds/milliseconds integers fit with orders of
  magnitude to spare; only exotic fractional encodings could truncate.
- **Browse order changes when ranking settings change** → discarded
  entirely; output order is the `objectID` sort, so ranking edits cannot
  affect batches.
- **Index mutated during the browse loop** → not a snapshot; the
  idempotency contract is scoped to an unchanged index, and reruns
  reconcile via `overwrite_partition`.
- **Rate limits / transient host failures** → the official client
  implements Algolia's documented multi-host retry strategy; residual
  failures surface as chained `ConnectionError`s with the original cause.
- **No live integration test** → same seam as the other connectors — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the extra to `pyproject.toml`, and archives
the change.
