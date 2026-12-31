# Amazon SQS connector

Extracts window-bounded message streams from Amazon SQS standard and FIFO
queues into Arrow record batches, so balt pipelines can capture queue
backlogs into Iceberg, Delta, or flat files for audit, replay, and analytics —
without deleting a single message out from under live consumers.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[aws-sqs]"
```

## Configuration

- Constructor: `AWSSqsConnector(streams=(...), region=...)` — `region` is
  optional and overrides the environment.
- Environment (loaded through `AWSSqsSettings`, a `pydantic-settings`
  `BaseSettings` class):

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_AWS_SQS_REGION` | AWS region of the queue | No — falls back to the AWS SDK's standard region chain | `region` |

Region precedence is constructor argument → `BALT_AWS_SQS_REGION` → the AWS
SDK's standard region resolution; a region that cannot be resolved anywhere
raises an error naming `BALT_AWS_SQS_REGION`. Credentials come exclusively
from the AWS SDK's standard credential chain (environment keys,
`~/.aws` profiles/SSO, container/instance providers, assume-role) — the
connector defines no balt credential variables and never hardcodes secrets.

## Window mapping

`extract(stream, window)` derives its bounds solely from `ExtractWindow`
(never the wall clock), half-open `[start, end)`. SQS offers no server-side
time filter and no seek, so windowing is client-side: the connector long-polls
`ReceiveMessage` (`MaxNumberOfMessages=10`, `WaitTimeSeconds=10`,
`MessageSystemAttributeNames=["All"]`) and keeps only messages whose
broker-assigned `SentTimestamp` system attribute (epoch milliseconds →
tz-aware UTC) falls in `[start, end)`. There is deliberately no frontier
rule — standard queues deliver with no ordering guarantee, so one
out-of-window message proves nothing about later messages — and the loop
instead drains the visible backlog until the first empty receive, skipping
pre-window rows and dropping out-of-window ones. Reruns of an unchanged queue
are byte-identical.

## Streams

Streams are declared by the caller, never introspected: each
`AWSSqsStream(spec, queue_url)` binds one fixed `StreamSpec` to one queue.
Every record carries the fixed envelope, and any other declared column is
projected from the message body parsed as a JSON object:

| Column | Type | Source |
| ------ | ---- | ------ |
| `queue` | `string` | the binding's queue URL |
| `message_id` | `string` | broker-assigned `MessageId` |
| `sent_timestamp` | `timestamp[us, tz=UTC]` | broker `SentTimestamp` (epoch ms) |
| `attributes` | `string` | compact JSON object of the message system attributes (`{}` when none) |
| `message_attributes` | `string` | compact JSON object of the sender's message attributes (`{}` when none) |
| `body` | `string` (nullable) | UTF-8 message body; binary → `NULL` |

Schema drift cannot widen or null-fill output: extra JSON keys in a body are
ignored, a declared payload column missing from an in-window message raises
naming the stream and the column with zero batches emitted, and a non-JSON or
binary body raises when payload columns are declared.

## Read-only guarantee

Extraction never deletes or mutates the queue: `DeleteMessage`,
`SetQueueAttributes`, queue creation, and queue deletion are never called.
Each receive passes a per-request `VisibilityTimeout` of 900 seconds (a
request parameter, not a queue-attribute mutation) so receipt handles stay
valid, and every received handle is returned to immediate visibility with
`ChangeMessageVisibility(..., 0)` in a `finally` — on success and on failure,
before any batch exists. Even a total release failure loses nothing: expired
visibility automatically returns messages.

## Ordering and determinism

Rows are deduplicated by `message_id`, so at-least-once redelivery contributes
one row. **Standard queues** emit rows sorted by
`(sent_timestamp, message_id)` — a total order derived from source metadata,
because receive order is explicitly best-effort. **FIFO queues** (queue URLs
ending in `.fifo`) preserve the receive order the FIFO service guarantees;
sorting by millisecond timestamps could reorder same-millisecond messages
within a group.

## Usage

```python
from datetime import UTC, datetime

import pyarrow as pa

from balt import ExtractWindow, StreamSpec
from balt.connectors.aws_sqs import AWSSqsConnector, AWSSqsStream

spec = StreamSpec(
    name="orders",
    schema=pa.schema(
        [
            pa.field("queue", pa.string()),
            pa.field("message_id", pa.string()),
            pa.field("sent_timestamp", pa.timestamp("us", tz="UTC")),
            pa.field("attributes", pa.string()),
            pa.field("message_attributes", pa.string()),
            pa.field("body", pa.string(), nullable=True),
            pa.field("order_id", pa.string()),  # projected from the JSON body
        ]
    ),
    partition_by=("sent_timestamp",),
)
connector = AWSSqsConnector(
    streams=(
        AWSSqsStream(
            spec=spec,
            queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/orders",
        ),
    ),
    region="us-east-1",  # or BALT_AWS_SQS_REGION / the SDK chain
)
batches = connector.extract(
    "orders",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="sent_timestamp",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only (no `schemas.py`: bindings are
  caller-declared)
- `connector.py` — implementation (settings resolution, lazy driver import,
  receive loop, release-on-every-path, envelope/payload projection,
  validation, ordering)
- `CHANGELOG.md` — revision history for this connector

The behavior contract is the `connectors/aws-sqs` capability (delta spec in
`openspec/changes/add-aws-sqs-connector/specs/`); unit tests live in
`tests/test_aws_sqs_connector.py`.
