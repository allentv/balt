# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The archived
valkey change is the direct template: the `neo4j` exemplar establishes
caller-declared bindings for arbitrary-source connectors (stream tuple on
the constructor, no `schemas.py`, pre-validation so schema drift raises
with zero batches), and the valkey connector already implements the
keyspace extraction pattern. This change builds the redis twin of that
connector.

Driver facts verified against official sources:

- The official Redis Python client is **`redis` on PyPI, version 8.2.1**
  (released 2026-12-14) — "Python client for Redis database and key-value
  store" (https://pypi.org/project/redis; release notes:
  https://github.com/redis/redis-py/releases/tag/v8.2.1). It declares
  Python >=3.11, which the repo's `requires-python` floor satisfies.
- The API surface used: `redis.Redis.from_url(url, **kwargs)` classmethod
  (and module-level `redis.from_url`) in
  https://github.com/redis/redis-py/blob/master/redis/client.py;
  `scan_iter(match=..., count=...)`, `hmget`, `get`, and `type` are defined
  in https://github.com/redis/redis-py/blob/master/redis/commands/core.py
  and documented at
  https://redis.readthedocs.io/en/stable/commands.html.
- URL schemes: `redis://` (TCP), `rediss://` (SSL), `unix://`
  (https://redis.readthedocs.io/en/stable/examples/connection_examples.html),
  so the default config URL is `redis://localhost:6379/0`.
- Exceptions hierarchy rooted at `redis.RedisError` with
  `redis.exceptions.ConnectionError` and `redis.exceptions.TimeoutError`
  as subclasses
  (https://redis.io/docs/latest/develop/clients/redis-py/error-handling;
  https://github.com/redis/redis-py/blob/master/redis/exceptions.py).

Differences from the facts the valkey design recorded (valkey-py 6.2.0,
`valkey://`/`valkeys://` schemes, SCAN type filter parameter named `type`):
the package/version and scheme names differ as above, and redis-py names
the SCAN type-filter parameter `_type` (it shadows `type`, the per-key
command method). Neither point changes the approach: this connector does
not use server-side type filtering — it scans by `match` only and dispatches
per key on `type()` — and `redis.exceptions.ConnectionError` shadows the
builtin name, so the connector raises the **builtin** `ConnectionError`
chained to the client's original exception, exactly as the valkey
connector does.

Because the official client exists and is usable, it is the one choice for
this change — no fallback client.

## Goals / Non-Goals

**Goals:**

- A `RedisConnector` with `name = "redis"` and caller-declared
  `RedisStream(spec, pattern, time_field, time_encoding)` bindings,
  behaviorally isomorphic to the valkey connector's obligations (same
  error wording shape, same zero-batch drift guarantee).
- Explicit, documented key-type dispatch (hash / JSON string / other) and
  explicit time-encoding conversion for half-open windows.
- Deterministic output: SCAN → dedupe → lexicographic key sort → fixed
  10,000-row batches.
- Tests green with the client entirely faked (no live server required).

**Non-Goals:**

- No cluster-slot-aware scanning beyond what the client's `scan_iter`
  provides, no pub/sub, no TTL/index management, no writes of any kind.
- No schema introspection or auto-discovery of keyspace patterns — streams
  stay caller-declared (no `schemas.py`).
- **No shared base class or shared module with any other connector —
  the protocol is structural; see Decision 7.**
- No `rediss://`/`unix://` special handling beyond what the client's URL
  parsing provides; the default URL scheme is `redis://`.

## Decisions

1. **Package layout mirrors the house keyspace pattern**: a new
   `src/balt/connectors/redis/` folder with `__init__.py` re-exporting
   only `RedisConnector` and `RedisStream`, `connector.py`,
   `README.md`, `CHANGELOG.md`. No `schemas.py`: Redis is an
   arbitrary/schemaless source, so schemas arrive with the caller's
   stream bindings (neo4j/valkey pattern) rather than as fixed
   module-level stream constants (postgres/buildkite pattern, reserved
   for fixed house schemas). The contract gate discovers
   `RedisConnector` structurally.
2. **SCAN collect → dedupe → lexicographic sort.** Each stream runs
   `scan_iter(match=pattern, count=1000)` collecting keys into a set
   (SCAN may return the same key more than once during rehashing), then
   sorts the unique keys lexicographically. Keys — unique by definition —
   give a total order and a tie-breaker for free, so an unchanged source
   yields byte-identical batches on rerun. No wall-clock time enters the
   pipeline; bounds come only from `ExtractWindow`.
3. **Key-type dispatch rule (explicit).** For each sorted key, dispatch on
   the key's Redis type:
   - `hash` → read **only the declared columns** via `hmget(key, columns)`
     (undeclared hash fields are never fetched);
   - `string` → `get(key)` and parse as a JSON object, reading only the
     declared columns from the parsed mapping;
   - anything else (`list`, `set`, `zset`, `stream`, `ReJSON-RL`, …) →
     **excluded, never read**: it cannot carry the declared record shape,
     so it behaves exactly like a record lacking the time field.
   A string value that fails JSON parsing (or parses to a non-object) is
   malformed, not merely non-record: it raises `ValueError` naming the key,
   before any batch. The client is created with `decode_responses=True` so
   keys and values arrive as `str` and lexicographic ordering is well
   defined; non-UTF-8 values surface as decode errors translated like other
   client errors.
4. **Window placement per `time_encoding`.** Each record's `time_field`
   value is converted per the binding: `epoch_seconds` →
   `datetime.fromtimestamp(v, tz=UTC)`; `epoch_millis` → same after `/1000`
   (integer or float values accepted); `iso8601` →
   `datetime.fromisoformat`, tz-aware values normalized to UTC and naive
   values interpreted as UTC. The half-open test is
   `start <= t < end` against the tz-aware UTC window bounds. Missing/NULL
   `time_field` → record excluded (SQL NULL semantics); present but
   unparseable → `ValueError` naming stream and key. Because every record
   is collected and window-filtered before emission, both errors raise with
   zero batches.
5. **Two-phase extract: validate, then emit.** Phase 1 collects keys and
   parses/window-filters records; phase 2 validates that every in-window
   record carries all declared columns (neo4j-style pre-validation — here
   free, because the deterministic sort already requires materializing the
   window), raising `ValueError` naming stream and missing columns with
   zero batches; phase 3 emits `pa.RecordBatch.from_pylist(records,
   schema=spec.schema)` slices of `_BATCH_ROWS = 10_000`. Unknown stream
   names raise listing the declared streams. Config/import errors are
   eager (raised when `extract()` is called), connection/command errors
   translate during consumption — same shape as neo4j/valkey.
6. **Config: `RedisSettings` (`pydantic-settings`) + constructor
   override.** `url` constructor argument → `BALT_REDIS_URL` → default
   `redis://localhost:6379/0`. The client is built lazily per extract via
   `redis.Redis.from_url(url, decode_responses=True)` and closed on every
   path; connection failures raise `ConnectionError("redis connection
   failed: ...")` and command failures `ConnectionError("redis command
   failed: ...")`, both chained to the original exception (the builtin
   `ConnectionError`, never the shadowing `redis.exceptions.ConnectionError`).
   An invalid URL is a config error, so its message names
   `BALT_REDIS_URL`. The missing extra raises `ImportError` naming
   `balt-etl[redis]` (ADR 0003); the `redis` extra is declared in
   `[project.optional-dependencies]`, `all`, and `dev` (dev ships every
   driver today).
7. **Headline decision — relationship to the valkey connector: independent
   duplicate, by house precedent.** The shipped valkey connector approaches
   the same problem through the `valkey` client. The house precedent
   (`postgres`/`redshift`) is near-duplicate independent connectors:
   duplication is preferred over coupling, and valkey's design Decision 7
   already requires the redis side to be an independent duplicate. This
   connector therefore has **no shared base class, no shared helpers, and
   no cross-imports between connector packages** —
   `balt.connectors.redis` imports nothing from `balt.connectors.valkey`
   or vice versa; each stands alone behind the structural protocol. The
   behavioral contract (SCAN dedupe + lexicographic sort, hash/JSON-string
   dispatch, three time encodings, two-phase zero-batch validation,
   `_BATCH_ROWS = 10_000`) is deliberately identical where the sources are
   equivalent; only the client, URL scheme, env prefix, and extra name
   differ, per the driver-fact divergences recorded in Context.
8. **Tests fake the client.** `tests/test_redis_connector.py` patches the
   client factory seam with an in-memory fake implementing
   `scan_iter/type/hmget/get` so the five mandated cases plus SCAN/sort
   determinism, key-type dispatch, encoding conversion, config precedence,
   and batching at `_BATCH_ROWS=2` run without a server. The contract gate
   registers a `_redis_contract_case` factory the same way.

## Risks / Trade-offs

- **Full-window materialization in memory**: required for the
  lexicographic sort and the zero-batch validation guarantee; bounded by
  the orchestrator's window slicing, same trade-off as the valkey
  connector's dedupe pass.
- **SCAN is not a snapshot**: keys written/removed during a scan may be
  seen inconsistently. The idempotency contract is scoped to unchanged
  sources, and reruns reconcile via `overwrite_partition`.
- **`hmget`/`get` per key is one round trip per key** (pipelining is a
  possible later optimization): accepted for correctness and the
  fake-able seam; patterns are expected to be scoped per stream.
- **Duplication with the valkey connector**: two nearly identical
  implementations must be maintained in parallel; accepted explicitly per
  the independence precedent (Decision 7) — coupling two optional-extra
  clients behind a shared abstraction costs more than the duplication.
- **Non-record keys silently excluded** under a broad pattern: documented
  dispatch rule; the caller scopes `pattern` to record keys, and the
  alternative (raising on any list/set hit) would make legitimate mixed
  keyspaces unextractable.
- **No live integration test**: same seam as the other connectors — the
  contract gate plus the mocked five-case suite is the verification.

## Migration / Follow-ups

None. Existing pipelines are unaffected; the integrator registers the
contract-gate factory, adds the extra to `pyproject.toml`, and archives the
change.
