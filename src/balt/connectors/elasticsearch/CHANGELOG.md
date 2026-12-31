# Changelog — Elasticsearch connector

## Unreleased

- Initial release: window-bounded extraction from Elasticsearch index
  patterns over the official `elasticsearch` client (point-in-time
  snapshot with `search_after` pagination, server-side range narrowing,
  exact `epoch_seconds`/`epoch_millis`/`iso8601` half-open window filter,
  `_source` projection to the declared schema, deterministic
  `(time, _id)` batch order) with `BALT_ELASTICSEARCH_URL` and optional
  API-key/basic authentication, and the `elasticsearch` install extra.
