# Google Pub/Sub connector

Window-bounded, strictly read-only extraction from Google Cloud Pub/Sub pull
subscriptions. The connector pulls messages in bounded responses, keeps the
half-open `[window.start, window.end)` window on the server-assigned
`publish_time` (never wall-clock), stops at the window frontier, and never
acknowledges anything — so reruns of an unchanged subscription are identical
and other consumers keep seeing the same backlog.

## Endpoint and window mapping

There is no server-side time filter on Pub/Sub `pull`, and the only cursor
operation (`seek`) mutates the subscription's acknowledgment state, so
windowing is client-side over the un-acknowledged backlog:

- every pulled message is kept only when `window.start <= publish_time <
  window.end` (half-open); messages published before `window.start` are
  skipped as pre-window backlog;
- extraction pulls (`pull(subscription, max_messages=500)`) until a response
  in which every message is at or after `window.end`, or until 3 consecutive
  empty responses — the stop rule never reads the wall clock;
- rows are deduplicated by `message_id` and sorted by
  `(publish_time, message_id)`, so batches are byte-identical on rerun.

Bounds come only from `ExtractWindow`; the connector never calls
`datetime.now()` to derive them.

## API reference

- [Pub/Sub pull](https://cloud.google.com/pubsub/docs/pull)
- [`projects.subscriptions.pull` REST](https://cloud.google.com/pubsub/docs/reference/rest/v1/projects.subscriptions/pull)
- [`projects.subscriptions.modifyAckDeadline` REST](https://cloud.google.com/pubsub/docs/reference/rest/v1/projects.subscriptions/modifyAckDeadline)
- [`google-cloud-pubsub` client library](https://cloud.google.com/python/docs/reference/pubsub/latest)

## Authentication and configuration

Install the extra first; the SDK is imported lazily inside `extract()` so balt
never loads it unless this connector runs:

```bash
pip install "balt-etl[google-pubsub]"
```

Credentials come from the Google client library's standard chain — application
default credentials (`GOOGLE_APPLICATION_CREDENTIALS` or ADC on GCP) — and the
emulator is honored natively via `PUBSUB_EMULATOR_HOST`. balt defines no
credential variables of its own and never hardcodes keys.

The subscription needs `pubsub.subscriptions.get` (used once per extract to
resolve the envelope's `topic`), `pubsub.subscriptions.pull`, and
`pubsub.subscriptions.modifyAckDeadline` rights.

## Environment variables

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_GOOGLE_PUBSUB_PROJECT_ID` | Project used to resolve bare subscription names | Yes, unless `project_id=` is passed or the binding is a full `projects/{project}/subscriptions/{name}` path | `project_id` |

A missing project for a bare subscription raises an error naming
`BALT_GOOGLE_PUBSUB_PROJECT_ID`. Full resource paths in a binding need no
project at all.

## Streams

Streams are caller-declared bindings — the connector never introspects
subscriptions or topics to discover streams or columns:

```python
GooglePubSubStream(spec=StreamSpec(...), subscription="orders-sub")
```

`subscription` is either a bare name (resolved against the project) or a full
`projects/{project}/subscriptions/{name}` path. Every emitted record carries
exactly the fixed envelope:

| Column | Type | Source |
| ------ | ---- | ------ |
| `topic` | `string` | the subscription's resolved topic (full `projects/{p}/topics/{t}` path) |
| `message_id` | `string` | server-assigned message id |
| `publish_time` | `timestamp[us, tz=UTC]` | server-assigned publish time |
| `ordering_key` | `string` (nullable) | the message's ordering key |
| `attributes` | `string` | compact JSON object of the message attributes |
| `data` | `string` (nullable) | UTF-8 decoded payload (`NULL` when empty) |

Any other declared column is projected from `data` parsed as a JSON object:
extra JSON keys never widen the schema, and a declared payload column missing
from an in-window message — or non-JSON/`NULL` data when payload columns are
declared — raises an error naming the stream and column with zero batches
emitted (never silently NULL-filled).

## Read-only guarantee

The connector **never** calls `acknowledge`: nothing is ever marked processed.
Instead, every pulled `ack_id` is released with a zero acknowledgment deadline
(`modify_ack_deadline(..., 0)`) once reading finishes and **before** any batch
is emitted, on success and on failure alike. The backlog therefore stays
available to other consumers, and re-extraction sees the same messages under
the same window rule — rerun determinism holds for shared subscriptions as
long as other consumers do not acknowledge the backlog mid-extract (on
dedicated subscriptions the release step restores it exactly).

## Usage

```python
from datetime import UTC, datetime

import pyarrow as pa

from balt import ExtractWindow
from balt.connectors.google_pubsub import GooglePubSubConnector, GooglePubSubStream
from balt.contracts import StreamSpec

orders = StreamSpec(
    name="orders",
    schema=pa.schema(
        [
            pa.field("topic", pa.string()),
            pa.field("message_id", pa.string()),
            pa.field("publish_time", pa.timestamp("us", tz="UTC")),
            pa.field("ordering_key", pa.string()),
            pa.field("attributes", pa.string()),
            pa.field("data", pa.string()),
            pa.field("order_id", pa.string()),  # projected from data's JSON
        ]
    ),
    partition_by=("publish_time",),
)

connector = GooglePubSubConnector(
    project_id="my-gcp-project",  # or set BALT_GOOGLE_PUBSUB_PROJECT_ID
    streams=(GooglePubSubStream(spec=orders, subscription="orders-sub"),),
)

batches = connector.extract(
    "orders",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="publish_time",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only (`GooglePubSubConnector`,
  `GooglePubSubStream`; no `schemas.py` — streams are caller-declared)
- `connector.py` — settings resolution, the subscriber-factory seam, the
  windowed pull loop, envelope/payload projection, release, and batching
- `CHANGELOG.md` — revision history for this connector

Unit tests live in `tests/test_google_pubsub_connector.py`.
