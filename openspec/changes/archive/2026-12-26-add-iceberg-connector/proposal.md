# Proposal

## Why

balt can write to Iceberg warehouses but cannot read from them: pipelines
that restate or migrate lakehouse data (S3 Tables, Lakekeeper, Polaris,
Glue, any REST-catalog hosting), or fan one governed table out to other
destinations, need an extraction path that honors the same window and
idempotency contract as every other source.

## What Changes

- Add an `iceberg` source connector: caller-declared `IcebergStream`
  bindings (identifier, window time column), catalog configuration via
  constructor arguments or `BALT_ICEBERG_CATALOG` / pyiceberg's own
  `PYICEBERG_CATALOG__*` environment, spec-driven projection through
  `Table.scan(selected_fields=...)` (never `*`), a parameterized half-open
  window predicate as Iceberg expressions, deterministic client-side
  ordering, and 10,000-row batches.
- Schema-drift rule 5 is enforced *before* the scan by comparing the
  declared columns against the table's Iceberg schema — a declared column
  missing from the table raises naming stream, table, and column with zero
  batches; undeclared columns are excluded by the projection.
- The existing `iceberg` extra (`pyiceberg>=0.8.0`) already covers the
  dependency; the SDK is imported lazily per ADR 0003 and missing-extra
  errors name `balt-etl[iceberg]`.

## Capabilities

### New Capabilities

- `connectors/iceberg` — window-bounded extraction from Iceberg tables:
  window semantics, catalog configuration, zero-row streams, deterministic
  reruns, catalog/query failure translation, schema-drift rules.

### Modified Capabilities

- None. SPEC.md text is unchanged: the connector is a conforming
  implementation of the existing `Connector` protocol,
  `stream-schema-projection`, and window semantics.

## Impact

- **SPEC.md: not affected** — no protocol or writer obligation changes;
  like the previous connector additions, only `openspec/specs/` gains a
  capability.
- **Package version: not affected** — `0.3.0` (bumped by the
  `add-relational-writers` change this session per §7.1); no contract text
  changes here, and no new dependency (`iceberg` extra exists).
- **Files**: new `src/balt/connectors/iceberg/`, a contract-gate factory
  entry, `tests/test_iceberg_connector.py`.
