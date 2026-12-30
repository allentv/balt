# Changelog — Algolia connector

## Unreleased

- Initial release: window-bounded, read-only extraction from an Algolia
  index over the official client's cursor-based `browse` loop
  (`SearchClientSync`, `attributesToRetrieve` projection, server-side
  `numericFilters` window narrowing for `epoch_seconds`/`epoch_millis`
  attributes, `epoch_seconds`/`epoch_millis`/`iso8601` window conversion,
  `objectID` sort for deterministic reruns) with `BALT_ALGOLIA_APP_ID` /
  `BALT_ALGOLIA_API_KEY` / `BALT_ALGOLIA_INDEX` configuration and the
  `algolia` install extra.
