# Changelog — Google Pub/Sub connector

Notable changes to `balt.connectors.google_pubsub`, newest first.

## [Unreleased]

### Added

- Initial revision: `GooglePubSubConnector` with caller-declared
  `GooglePubSubStream(spec, subscription)` bindings, client-side half-open
  window extraction on server-assigned `publish_time` with frontier/empty
  termination, the fixed envelope plus JSON payload projection with zero-batch
  schema-drift validation, deterministic `(publish_time, message_id)` order and
  `message_id` dedupe, strictly read-only consumption (never acknowledge;
  release every pulled `ack_id` with a zero ack deadline before any batch is
  emitted), `BALT_GOOGLE_PUBSUB_PROJECT_ID` / constructor `project_id`
  configuration with the standard Google credential chain, the lazily imported
  `google-cloud-pubsub` driver behind the `google-pubsub` extra, and the
  five-case test suite in `tests/test_google_pubsub_connector.py`.
