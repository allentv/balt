# Changelog — Valkey connector

## Unreleased

- Initial release: window-bounded keyspace extraction over the official
  Valkey Python client (`scan_iter` collect, dedupe, lexicographic sort;
  hash/JSON-string dispatch; `epoch_seconds`/`epoch_millis`/`iso8601`
  window conversion) with `BALT_VALKEY_URL` configuration and the `valkey`
  install extra.
