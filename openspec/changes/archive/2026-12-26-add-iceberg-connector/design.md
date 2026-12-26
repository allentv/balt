# Design

## Context

The iceberg *writer* already loads catalogs via
`load_iceberg_catalog(name, config)` (`src/balt/writers/iceberg.py`), and
ARCHITECTURE.md documents that config-as-data pattern (REST URIs, ARNs,
`PYICEBERG_CATALOG__*` env). Extraction goes the other way: `Table.scan()`
in installed pyiceberg 0.12 accepts `row_filter` (string or
`BooleanExpression`) and `selected_fields: tuple[str, ...]` — both verified
against the installed package before this design was written:

- `And(GreaterThanOrEqual(col, aware_dt), LessThan(col, aware_dt))` builds a
  `TimestampLiteral` in epoch micros automatically (verified:
  `1767225600000000` for 2026-01-01T00:00Z);
- `Schema.find_field` raises builtins `ValueError` on a miss, and there is
  **no** `pa_schema_to_pyiceberg_schema` helper — but `selected_fields`
  makes manual schema conversion unnecessary: projection is names only;
- exception hierarchy is flat: `NoSuchTableError`/`NoSuchIdentifierError`
  derive from `Exception` directly, `ServiceUnavailableError` derives from
  `RESTError` — there is no common pyiceberg base to catch.

## Goals / Non-Goals

**Goals:**

- A `IcebergConnector` satisfying the six house spec requirements with the
  fake-catalog test seam the other connectors use.
- Drift detection *before* any scan by reading the table's Iceberg schema.

**Non-Goals:**

- No snapshot-pinning API (a rerun against an unchanged table *is* the
  same snapshot; exposing `snapshot_id` per extract is a follow-up if
  users need cross-time-point repeatability).
- No metadata-table streams (`entries`, `manifests`, ...) — regular data
  tables only.
- No writes; writers stay in `balt.writers`.
- No eager table loading at construction: catalogs resolve on first
  extract (cheaper, and lets env config land between construction and use).

## Decisions

1. **Package layout mirrors `postgres`**: `src/balt/connectors/iceberg/`
   with `__init__.py` (re-exports), `connector.py`, `README.md`,
   `CHANGELOG.md`; no `schemas.py` (caller-declared streams).
2. **Config**: `IcebergConnector(catalog_name=None, catalog_config=None,
   *, streams)` — name from arg, else `BALT_ICEBERG_CATALOG`, else
   `ValueError` naming it; `catalog_config` is a dict passed as pyiceberg
   properties (`None` → `{}` → pyiceberg's `PYICEBERG_CATALOG__<NAME>__*`
   environment applies), matching the writer's config-as-data pattern.
   Credentials never hardcode: REST properties, AWS defaults, and
   `GOOGLE_APPLICATION_CREDENTIALS`-style integrations all flow through
   pyiceberg's own mechanisms.
3. **Stream binding**: `IcebergStream(spec, table, time_column)` where
   `table` is 1–3 dot-separated parts validated `[A-Za-z_][A-Za-z0-9_]*`
   (SQL-catalog identifiers only allow these anyway; prevents odd
   identifiers reaching `load_table`), passed to
   `catalog.load_table(identifier)`.
4. **Projection and drift, one pass**: `table.schema().fields` gives the
   declared-name check — any declared column absent → `ValueError` naming
   stream/table/column *before* `scan()` (zero batches guaranteed, the
   cleanest possible implementation of drift rule 5). The scan then uses
   `selected_fields=tuple(spec.schema.names)`; undeclared columns are
   never fetched.
5. **Window filter**: `And(GreaterThanOrEqual(time_column, window.start),
   LessThan(time_column, window.end))` — half-open by construction, values
   are the tz-aware UTC datetimes from `ExtractWindow`. Iceberg `timestamp`
   (no tz) columns compare on epoch micros, so the same filter works for
   both timestamp flavors; a `date` column with a datetime literal is a
   caller error surfaced by pyiceberg (documented in README: time_column
   must be a timestamp-typed column).
6. **Normalization** (spec-schema enforcement): `scan.to_arrow()` →
   `to_pylist()` → naive datetimes on tz-less Iceberg timestamp columns
   get `UTC` attached (Iceberg stores UTC wall time internally) →
   `pa.Table.from_pylist(rows, schema=spec.schema)`. This forces exact
   `StreamSpec.schema` equality regardless of the source's nullability
   metadata, and a value the declared type cannot hold raises (the
   house drift rule for incompatible retypes).
7. **Deterministic ordering**: Iceberg scans have no `ORDER BY` and file
   order is an implementation detail, so the normalized table is sorted
   client-side with Arrow `sort_by` on the house order rule
   (`spec.primary_key`, else `(time_column, first-column)` deduped,
   ascending, nulls last) — reruns on an unchanged snapshot then produce
   byte-identical batches.
8. **Batching**: the window is materialized by `to_arrow()` (Iceberg
   scans are inherently batch-file reads; matches the SQL connectors'
   buffering behavior) and sliced with `to_batches(max_chunksize=10_000)`.
9. **Errors**: missing extra → `ImportError` naming `balt-etl[iceberg]`;
   `NoSuchTableError`/`NoSuchIdentifierError` → `ValueError` naming
   stream + identifier, chained; `RESTError` family (incl.
   `ServiceUnavailableError`) → `ConnectionError("iceberg catalog request
   failed: ...")`, chained. Anything else propagates with its own type —
   no blanket catch.
10. **Test seam**: monkeypatch the connector's thin `_load_catalog(name,
    config)` wrapper (module-private, wraps `pyiceberg.catalog.load_catalog`)
    to return a fake catalog whose `load_table` hands back a fake table:
    real `pyiceberg.schema.Schema` objects (constructed inline) for the
    drift check, fake scan capturing `(row_filter, selected_fields)` and
    replaying a scripted `pa.Table`. Real `BooleanExpression` objects are
    asserted structurally (`And`, `GreaterThanOrEqual`, literal micros).

## Risks / Trade-offs

- **Materialized windows**: `to_arrow()` + `to_pylist()` doubles peak
  memory vs. streaming file-by-file; accepted for correctness (exact
  schema + stable sort) and consistency with the other connectors'
  buffered paths; very large restatements should slice narrower windows.
- **Client-side sort cost**: O(n log n) per extract — negligible against
  scan time for windowed loads.
- **No live catalog test**: no public Iceberg container in the compose
  stack; mocked five-case suite + contract gate is the verification, same
  as every other connector.

## Migration / Follow-ups

None for existing code. Possible follow-ups: `snapshot_id` parameter for
point-in-time extraction; metadata-table streams.
