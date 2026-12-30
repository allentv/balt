# Changelog — Pinecone connector

Notable changes to `balt.connectors.pinecone`, newest first.

## [Unreleased]

### Added

- Initial implementation: `PineconeConnector` (structural Connector over one
  index and namespace, `BALT_PINECONE_*` settings with constructor overrides
  and missing-value errors naming the variables, lazy `pinecone` import naming
  `balt-etl[pinecone]`, eager index resolution naming `BALT_PINECONE_INDEX`,
  chained `ConnectionError` translation, `index.close()` on every path),
  caller-declared `PineconeStream(spec, time_field, time_encoding, prefix)`
  bindings validated at construction (encoding table, string `id` column,
  tz-aware timestamp `time_field`), server-side window filter per encoding
  (`$and` widened `$gte`/`$lt` for epoch values, `$exists` for ISO strings)
  with authoritative client-side half-open `[start, end)` verification,
  id-deduplicated, id-sorted, 10,000-row deterministic batches over the
  record id plus declared metadata columns (vector values excluded),
  read-only by construction, plus the five-case test suite in
  `tests/test_pinecone_connector.py` and the contract-gate case in
  `tests/contract_cases/pinecone.py`.
