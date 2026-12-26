# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `neo4j` and
`valkey` exemplars establish caller-declared bindings for arbitrary-source
connectors: a stream tuple on the constructor, no `schemas.py`, no
introspection, pre-validation so schema drift raises with zero batches.
Elasticsearch documents are schemaless at the API surface (mappings evolve
per index), so that pattern fits directly.

Driver facts verified against official sources:

- The official Elasticsearch Python client is **`elasticsearch` on PyPI,
  version 9.6.2** (released 2026-12-15), requiring Python `>=3.10` and
  shipping 3.13/3.14 wheels — https://pypi.org/project/elasticsearch and
  https://www.elastic.co/docs/release-notes/elasticsearch/clients/python.
- Compatibility is major-locked: the **9.x client works with Elasticsearch
  9.x and 10.x servers, is not compatible with 8.x servers**, and the client
  is additionally published as `elasticsearch8`/`elasticsearch9` to avoid
  name collisions —
  https://www.elastic.co/docs/reference/elasticsearch/clients/python
  ("Compatibility" table). Supporting the legacy 8.x server line would mean
  the `elasticsearch8` package; that is out of scope for this change.
- Constructor and auth: `Elasticsearch("https://host:9200",
  basic_auth=("user", "password"))` / `api_key=...` —
  https://www.elastic.co/docs/reference/elasticsearch/clients/python/connecting.
- API surface used (verified in the client source,
  https://github.com/elastic/elasticsearch-py):
  `client.open_point_in_time(index=..., keep_alive=...)` returns an `id`;
  `client.search(pit={"id": ..., "keep_alive": ...}, query=..., sort=...,
  size=..., search_after=..., source=[...])` where the `source` kwarg maps
  to the `_source` query parameter; `client.close_point_in_time(id=...)`.
  A PIT search must not pass `index`, and each response may carry a newer
  `pit_id` that must be reused for the next page —
  https://www.elastic.co/docs/api/elasticsearch/operation/operation-open-point-in-time.
- PIT + `search_after` semantics: all PIT searches get an implicit
  `_shard_doc` tiebreaker (shard index + Lucene doc ID, unique per document
  and constant within a PIT), and the documented pattern is sort →
  `search_after` with the previous page's sort values —
  https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results.
- Errors: `elasticsearch.ConnectionError` and `elasticsearch.ApiError` are
  re-exported from `elastic_transport` —
  https://elasticsearch-py.readthedocs.io/en/stable/exceptions.html.

Because the official client exists, is maintained by Elastic, and provides
PIT/`search_after`/projection directly, it is the one choice for this
change — no stdlib-HTTP fallback (see Decision 2).

## Goals / Non-Goals

**Goals:**

- An `ElasticsearchConnector` with `name = "elasticsearch"` and
  caller-declared `ElasticsearchStream(spec, index, time_field,
  time_encoding)` bindings, behaviorally isomorphic to the valkey/neo4j
  obligations (same error wording shape, same zero-batch drift guarantee).
- Snapshot-consistent, deterministic extraction: PIT + `search_after`
  paging, server-side range narrowing on the declared time field, exact
  client-side half-open filtering, deterministic emission order, 10,000-row
  batches.
- Config through `BALT_ELASTICSEARCH_*` env vars (URL plus optional auth)
  with a constructor `url` override; the client entirely faked in tests.

**Non-Goals:**

- No scroll API, no ES|QL, no DSL-module usage, no aggregations, no
  writes, no index/mapping management, no mapping introspection or stream
  auto-discovery.
- No support for the legacy `elasticsearch8` client line against
  Elasticsearch 8.x servers (current major only — Decision 2).
- No shared base class or shared module with any other connector — the
  protocol is structural (Decision 8).
- No `_source`-disabled indices: extraction reads `_source`; indices that
  disable it cannot be projected to declared columns and fail the
  declared-column validation.

## Decisions

1. **Package layout follows the caller-declared pattern**: a new
   `src/balt/connectors/elasticsearch/` folder with `__init__.py`
   re-exporting only `ElasticsearchConnector` and `ElasticsearchStream`,
   plus `connector.py`, `README.md`, `CHANGELOG.md`. **No `schemas.py`**:
   Elasticsearch indices carry dynamic, per-index mappings that balt
   cannot declare as fixed house schemas, so — like neo4j/valkey — the
   schemas arrive with the caller's stream bindings (the postgres/buildkite
   `schemas.py` pattern is for sources with fixed house schemas, which
   Elasticsearch is not). The contract gate discovers
   `ElasticsearchConnector` structurally.
2. **Official client, current major only, lazy extra.** The `elasticsearch`
   package (9.x line, floor `elasticsearch>=9.6.2`) is imported lazily
   inside the extract path; a missing import raises `ImportError` naming
   `pip install "balt-etl[elasticsearch]"` (ADR 0003), and the extra is
   added to `[project.optional-dependencies]`, `all`, and `dev` (dev ships
   every driver today). The stdlib-HTTP approach used by the gong/buildkite
   family was considered and rejected: those APIs are plain
   date-ranged JSON pages, while Elasticsearch extraction needs PIT
   lifecycle, `search_after` paging, range queries, and `_source`
   projection — reimplementing that over raw HTTP would be more code and
   less tested than using the official client, and the house rule already
   permits a per-connector optional SDK behind an extra. Per the verified
   compatibility table, the 9.x client targets 9.x/10.x servers; 8.x-server
   users would need the separate `elasticsearch8` package, which this
   change deliberately does not support.
3. **Stream binding.** `ElasticsearchStream(spec, index, time_field,
   time_encoding)` is a frozen dataclass: `index` is a non-empty index
   name or pattern (e.g. `logs-*`), `time_encoding` is validated against
   `{"epoch_seconds", "epoch_millis", "iso8601"}`, and `time_field` must be
   one of `spec.schema` field names (validated at construction). The
   constructor `ElasticsearchConnector(*, streams, url=None)` rejects
   duplicate stream names; unknown extract stream names raise listing the
   declared streams — same shape as valkey.
4. **Extraction is PIT + `search_after`, never scroll.** Per stream:
   open a PIT with `open_point_in_time(index=stream.index,
   keep_alive=_PIT_KEEP_ALIVE)`, then loop `search(pit={"id": pit_id,
   "keep_alive": _PIT_KEEP_ALIVE}, query=..., sort=[{time_field: {"order": "asc",
   "unmapped_type": "date"}}, {"_shard_doc": "asc"}], size=_PAGE_HITS,
   source=declared_columns, search_after=last_sort)`, carrying forward the
   most recent `pit_id` from each response (the API contract says it may
   change), and `close_point_in_time(id=...)` in a `finally` (best-effort:
   a close failure after extraction does not fail the extract). Constants:
   `_PIT_KEEP_ALIVE = "1m"` (every search renews it) and
   `_PAGE_HITS = 1_000` hits per search request. The query
   is `{"range": {time_field: {"gte": ..., "lt": ...}}}` — bounds expressed
   in the stream's declared encoding: exact ISO 8601 UTC strings for
   `iso8601`, integer floor(start)/ceil(end) for the epoch encodings, so
   the server-side filter is a superset of the window. Scroll is rejected:
   it is the legacy paging mechanism PIT replaced, holds a scroll context
   open per query, and gives no tiebreaker guarantees of its own.
5. **Exact window placement is client-side.** Every hit's `time_field` in
   `_source` is converted exactly as in the valkey design —
   `epoch_seconds` → `datetime.fromtimestamp(v, tz=UTC)`;
   `epoch_millis` → same after `/1000`; `iso8601` → `datetime.fromisoformat`
   with tz-aware values normalized to UTC and naive values interpreted as
   UTC — then tested against `start <= t < end`. The server range only
   narrows recall (cheap, mapping-aware); the half-open predicate that the
   spec promises is applied to the converted value regardless of how the
   mapping parsed the query bounds. Missing/NULL `time_field` → document
   excluded (SQL NULL semantics); present but unparseable → `ValueError`
   naming stream, field, and document `_id`.
6. **Two-phase extract: collect, validate, then emit.** Phase 1 pages the
   PIT, projects each hit's `_source` (restricted server-side to the
   declared columns), converts/filters the window, and collects rows.
   Phase 2 validates that every in-window row carries all declared
   non-time columns (absent or NULL raises `ValueError` naming stream and
   column — this is what makes the zero-batch guarantee hold for every
   failure mode: any paging or validation error happens before emission).
   Phase 3 sorts rows by `(converted time, _id)` — `_id` comes from hit
   metadata, is unique per document, and is not emitted — and emits
   `pa.RecordBatch.from_pylist(rows, schema=spec.schema)` slices of
   `_BATCH_ROWS = 10_000`. The client-side total order (rather than
   relying on `_shard_doc`) is what guarantees byte-identical batches on
   rerun; `_shard_doc` only has to make pagination complete within a
   PIT snapshot. No wall-clock time enters the pipeline; bounds come only
   from `ExtractWindow`.
7. **Config: `ElasticsearchSettings` (`pydantic-settings`) + constructor
   override.** `url` constructor argument → `BALT_ELASTICSEARCH_URL` →
   default `http://localhost:9200`. Optional auth: a truthy
   `BALT_ELASTICSEARCH_API_KEY` → `api_key=` on the client; otherwise
   `BALT_ELASTICSEARCH_USERNAME` (+ `BALT_ELASTICSEARCH_PASSWORD`) →
   `basic_auth=(...)`. Pydantic validation errors are re-named after the
   `BALT_ELASTICSEARCH_*` variables (the gong connector's
   `_settings_error` shape). The client is built lazily per extract and
   closed on every path. Failures translate as: `elastic_transport`
   connection failures → `ConnectionError("elasticsearch connection
   failed: ...")`; `elasticsearch.ApiError` (including PIT/search errors)
   → `ConnectionError("elasticsearch search failed: ...")`; both chained
   (`from exc`) to the original exception. The connector catches the
   client's own `ConnectionError` class under an alias so it is never
   confused with the builtin.
8. **Independence from every other connector.** Per the house precedent
   (`postgres`/`redshift`; valkey Decision 7), this connector has no shared
   base class, no shared helpers, and no cross-imports with any other
   connector package — including the stdlib-HTTP connectors whose
   transport approach Decision 2 rejects; each stands alone behind the
   structural `Connector` protocol (`name`, `streams()`, `extract()` —
   `src/balt/contracts.py`), with no base-class inheritance or plugin
   registry.
9. **Tests fake the client.** `tests/test_elasticsearch_connector.py`
   patches the private client-factory seam with an in-memory fake
   implementing `open_point_in_time`/`search`/`close_point_in_time`, where
   `search` honors the range query, `source` projection, sort, and
   `search_after` pagination like a real cluster. That runs the five
   mandated cases plus pagination/boundary/projection/config/batching
   checks without a server; the contract gate registers an
   `ElasticsearchConnector` factory the same way.

## Risks / Trade-offs

- **Full-window materialization in memory**: required for the zero-batch
  validation guarantee and the deterministic client-side sort; bounded by
  the orchestrator's window slicing, the same trade-off as the valkey and
  hubspot connectors. A later optimization could stream with a two-batch
  emission delay, at the cost of the strict zero-batch error guarantee.
- **PIT `keep_alive` expiry**: each search renews the PIT, so expiry only
  matters if a single request stalls longer than `_PIT_KEEP_ALIVE`; the
  resulting `ApiError` surfaces as an actionable search failure.
- **`time_field` mapping assumptions**: the sort needs a single-valued
  sortable field (date, date_nanos, numeric, or uniformly formatted ISO
  keyword). Multi-valued or object fields fail the server-side sort with an
  actionable `ApiError`; keyword fields with inconsistent fractional-second
  formats can be over-included server-side but are trimmed by the exact
  client-side filter (under-inclusion of a boundary document would require
  such a format mismatch — documented in the README as a mapping
  requirement).
- **`_source` disabled** on an index removes every column and fails
  validation with a declared-column error rather than silently emitting
  empty rows — the correct failure, but worth documenting.
- **Concurrent writers during extraction**: the PIT snapshot is
  consistent within a run; cross-run idempotency is scoped to an unchanged
  index, and reruns reconcile via `overwrite_partition`.
- **No live integration test**: same seam as the other connectors — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the extra to `pyproject.toml`, and archives the
change.
