# Design

## Context

balt connectors are structural implementations of the `Connector` protocol
in `src/balt/contracts.py` (see proposal.md for motivation). The `neo4j`
exemplar establishes caller-declared bindings for arbitrary-source
connectors: a stream tuple on the constructor, no `schemas.py`, no
introspection, pre-validation so schema drift raises with zero batches. The
keyspace extraction approach here mirrors the house keyspace pattern.

Driver facts verified against official sources:

- The official Valkey Python client is **`valkey` on PyPI, version 6.2.0**
  — "Python client for Valkey forked from redis-py"
  (https://pypi.org/project/valkey); the Valkey project itself lists
  `valkey-py` as the community fork with `pip install valkey`
  (https://valkey.io/clients), maintained at
  https://github.com/valkey-io/valkey-py.
- The API mirrors redis-py: `valkey.Valkey()` / module-level
  `valkey.from_url(...)` (https://valkey-py.readthedocs.io/en/latest/),
  `scan_iter(match=..., count=..., type=...)`, `get`, `hget`/`hmget`,
  `type`, `ping`
  (https://valkey-py.readthedocs.io/en/stable/commands.html).
- URL schemes: `valkey://` (TCP), `valkeys://` (SSL), `unix://`
  (https://valkey-py.readthedocs.io/en/latest/connections.html), so the
  default config URL is `valkey://localhost:6379/0`.

Because the official client exists and is usable, it is the one choice for
this change — no `redis`-client fallback.

## Goals / Non-Goals

**Goals:**

- A `ValkeyConnector` with `name = "valkey"` and caller-declared
  `ValkeyStream(spec, pattern, time_field, time_encoding)` bindings,
  behaviorally isomorphic to the neo4j connector's obligations (same error
  wording shape, same zero-batch drift guarantee).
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
- No shared base class or shared module with any other connector — the
  protocol is structural; see Decisions 7.
- No `redis://` compatibility shim inside this connector; the default URL
  scheme is `valkey://` (the client also accepts `valkeys://`/`unix://`).

## Decisions

1. **Package layout mirrors the house keyspace pattern**: a new
   `src/balt/connectors/valkey/` folder with `__init__.py` re-exporting
   only `ValkeyConnector` and `ValkeyStream`, `connector.py`,
   `README.md`, `CHANGELOG.md`. No `schemas.py`: like neo4j/postgres-style
   arbitrary sources, schemas arrive with the caller's stream bindings, so
   there are no fixed module-level stream constants to declare. The
   contract gate discovers `ValkeyConnector` structurally.
2. **SCAN collect → dedupe → lexicographic sort.** Each stream runs
   `scan_iter(match=pattern, count=1000)` collecting keys into a set
   (SCAN may return the same key more than once during rehashing), then
   sorts the unique keys lexicographically. Keys — unique by definition —
   give a total order and a tie-breaker for free, so an unchanged source
   yields byte-identical batches on rerun. No wall-clock time enters the
   pipeline; bounds come only from `ExtractWindow`.
3. **Key-type dispatch rule (explicit).** For each sorted key, dispatch on
   the key's Valkey type:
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
   translate during consumption — same shape as neo4j.
6. **Config: `ValkeySettings` (`pydantic-settings`) + constructor
   override.** `url` constructor argument → `BALT_VALKEY_URL` → default
   `valkey://localhost:6379/0`. The client is built lazily per extract via
   `valkey.Valkey.from_url(url, decode_responses=True)` and closed on every
   path; connection failures raise `ConnectionError("valkey connection
   failed: ...")` and command failures `ConnectionError("valkey command
   failed: ...")`, both chained to the original exception. An invalid URL
   is a config error, so its message names `BALT_VALKEY_URL`. The missing
   extra raises `ImportError` naming `balt-etl[valkey]` (ADR 0003); the
   `valkey` extra is declared in `[project.optional-dependencies]`, `all`,
   and `dev` (dev ships every driver today).
7. **Relationship to the redis connector approach: independent duplicate,
   by house precedent.** The parallel redis connector approaches the same
   problem through the `redis` client. The house precedent
   (`postgres`/`redshift`) is near-duplicate independent connectors:
   duplication is preferred over coupling. This connector therefore has
   **no shared base class, no shared helpers, and no cross-imports between
   connector packages** — `balt.connectors.valkey` imports nothing from
   `balt.connectors.redis` or vice versa; each stands alone behind the
   structural protocol.
8. **Tests fake the client.** `tests/test_valkey_connector.py` patches the
   client factory seam with an in-memory fake implementing
   `scan_iter/type/hmget/get` so the five mandated cases plus SCAN/sort
   determinism, key-type dispatch, encoding conversion, config precedence,
   and batching at `_BATCH_ROWS=2` run without a server. The contract gate
   registers a `_valkey_contract_case` factory the same way.

## Risks / Trade-offs

- **Full-window materialization in memory**: required for the
  lexicographic sort and the zero-batch validation guarantee; bounded by
  the orchestrator's window slicing, same trade-off as the hubspot
  connector's dedupe pass.
- **SCAN is not a snapshot**: keys written/removed during a scan may be
  seen inconsistently. The idempotency contract is scoped to unchanged
  sources, and reruns reconcile via `overwrite_partition`.
- **`hmget`/`get` per key is one round trip per key** (pipelining is a
  possible later optimization): accepted for correctness and the
  fake-able seam; patterns are expected to be scoped per stream.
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
