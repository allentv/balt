# Proposal

## Why

balt extracts from databases, SaaS APIs, and files, but has no streaming-log
source: Google Cloud Pub/Sub is the event backbone of most GCP data
platforms, and teams with Pub/Sub subscriptions have no path into balt
pipelines today — they must export messages to files manually before balt can
load them.

## What Changes

- Add a `google_pubsub` source connector that extracts window-bounded message
  streams from a subscription: the connector pulls messages in bounded
  responses, applies the half-open `[start, end)` window to the server-assigned
  `publish_time` (never wall-clock), and stops at the window frontier, so
  reruns of an unchanged subscription are identical.
- Caller-declared bindings mirroring the neo4j/kafka constructor shape:
  `GooglePubSubConnector(*, streams: tuple[GooglePubSubStream, ...])` and
  `GooglePubSubStream(spec, subscription)` — no schema introspection, no
  `schemas.py`.
- Fixed envelope columns available to every stream spec — `topic` (string,
  the subscription's resolved topic), `message_id` (string), `publish_time`
  (timestamp us UTC), `ordering_key` (string, nullable), `attributes` (string,
  compact JSON object), `data` (string, nullable) — with any other declared
  column projected from `data` parsed as JSON: extra JSON keys never widen the
  schema, a declared payload column absent from an in-window message raises
  naming the stream/column with zero batches, and non-JSON or empty data
  raises an actionable error when payload columns are declared.
- Strictly read-only consumption: the connector NEVER calls `acknowledge` —
  nothing is ever marked processed — and instead releases every pulled
  `ack_id` with a zero ack deadline (`modify_ack_deadline(..., 0)`) once
  reading finishes and before any batch is emitted, so messages stay
  available to other consumers and un-acked redelivery keeps reruns
  identical.
- Deterministic output: rows are sorted by `(publish_time, message_id)` and
  redelivered messages are deduplicated by `message_id`, so at-least-once
  redelivery can never change an extract's batches.
- Configuration through `BALT_GOOGLE_PUBSUB_PROJECT_ID` (used to resolve bare
  subscription names), a constructor `project_id` override, and the standard
  Google credential chain (`GOOGLE_APPLICATION_CREDENTIALS` / ADC) plus
  `PUBSUB_EMULATOR_HOST`, which the SDK reads itself.
- The `google-cloud-pubsub` driver behind a lazy optional extra
  (`google-pubsub = ["google-cloud-pubsub>=2.44"]`, added to `all` and `dev`
  in `pyproject.toml`), with missing-extra errors naming
  `balt-etl[google-pubsub]`.
- `tests/test_google_pubsub_connector.py` covering the five mandated cases
  plus frontier/empty termination, half-open boundary messages, deterministic
  ordering, dedupe, envelope/payload projection, and the never-ack /
  release-everything assertions against a faked subscriber, plus a
  `_google_pubsub_contract_case` factory registered in `_FACTORIES` of
  `tests/test_connector_contract_gate.py`.

## Capabilities

### New Capabilities

- `connectors/google-pubsub` — window-bounded extraction from Google Cloud
  Pub/Sub pull subscriptions: window semantics (half-open on server-assigned
  `publish_time`, frontier termination), the fixed envelope and JSON payload
  projection rules, configuration, zero-row windows, deterministic reruns,
  read-only never-acknowledge posture with release of pulled messages,
  driver failure translation, and schema-drift rules.

### Modified Capabilities

- None. The BALT protocol contract (SPEC.md) is unchanged: the connector
  implements the existing `Connector` protocol and
  `stream-schema-projection` rules as written.

## Impact

- **SPEC.md: not affected.** No data-plane, control-contract, window,
  idempotency, or writer obligation changes; the connector is a conforming
  implementation of the existing contract.
- **Package version in pyproject.toml: not affected by this change.**
  Version bumps happen through the release workflow; this change only adds
  the optional `google-pubsub` extra (and its `all`/`dev` references) to
  `pyproject.toml` and the connector package itself.
- **Files:** new `src/balt/connectors/google_pubsub/`
  (`__init__.py`, `connector.py`, `README.md`, `CHANGELOG.md`; no
  `schemas.py` — bindings are caller-declared),
  `tests/test_google_pubsub_connector.py`, a `_google_pubsub_contract_case`
  factory in `tests/test_connector_contract_gate.py`, and the
  `google-pubsub` extra in `pyproject.toml`.
- **Dependencies:** core dependencies stay `pyarrow` + `pydantic-settings`;
  `google-cloud-pubsub` enters only as the optional `google-pubsub` extra
  (cloud SDK stays inside this connector package only — never in
  `src/balt/__init__.py`, `contracts.py`, or `testing.py`).
