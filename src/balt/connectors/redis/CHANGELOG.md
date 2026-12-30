# Changelog — Redis connector

## Unreleased

- Initial release: window-bounded keyspace extraction over the official
  Redis Python client (`scan_iter` collect, dedupe, lexicographic sort;
  hash/JSON-string dispatch; `epoch_seconds`/`epoch_millis`/`iso8601`
  window conversion) with `BALT_REDIS_URL` configuration and the `redis`
  install extra.
