# RabbitMQ connector

Extracts window-bounded message streams from RabbitMQ queues into Arrow
record batches, so balt pipelines can load broker messages (routed events,
job payloads, integration messages) into Iceberg, Delta, or flat files —
strictly non-destructively: nothing is ever acked, published, or declared,
and the queue is left exactly as found.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[rabbitmq]"
```

## Non-destructive read guarantee

Every fetch uses `basic_get(queue, auto_ack=False)`. The connector never
calls `basic.ack` or `basic.nack`, never publishes, and never declares,
deletes, or modifies a queue or exchange. The connection is closed the
moment extraction ends or fails, and RabbitMQ automatically requeues every
unacked delivery, so after any extraction — successful or failed — every
message fetched during it is back in the queue and eligible for other
consumers. Note that fetched-but-unacked messages are invisible to other
consumers while an extract runs; the window is bounded by extract duration.

## Window semantics

Window bounds derive solely from `ExtractWindow` (never the wall clock):
each message's publisher-set AMQP `timestamp` property (epoch seconds) is
converted to tz-aware UTC and filtered against the half-open interval
`[start, end)`. Pre-window messages are skipped, fetching stops at the
first message at or after `window.end` (the frontier), and an empty queue
yields a valid zero-row stream. Re-extraction of an unchanged queue is
deterministic: emission follows FIFO queue delivery order.

**The `timestamp` property is a hard requirement**: it is set by the
publisher, and a fetched message without one raises an error naming the
stream and the message id (with zero batches) rather than guessing. Surface
this to producers before first use.

## Configuration

- Constructor: `RabbitMQConnector(url=..., streams=(...))`
- Environment: `BALT_RABBITMQ_URL` — the AMQP broker URL
  (`amqp://user:pass@host/vhost`), used when the constructor omits `url`;
  defaults to `amqp://localhost:5672/%2F` when neither is set. Configuration
  errors name `BALT_RABBITMQ_URL`, and the URL (which carries credentials)
  is never logged.

## Streams

Streams are caller-declared bindings, never introspected: each
`RabbitMQStream(spec, queue)` binds one fixed `StreamSpec` to one queue.
Every record carries the fixed envelope, and any other declared column is
projected from the message `body` parsed as a JSON object:

| Column | Type | Source |
| ------ | ---- | ------ |
| `queue` | `string` | the stream's bound queue |
| `exchange` | `string` | `GetOk` method frame |
| `routing_key` | `string` | `GetOk` method frame |
| `message_id` | `string` (nullable) | `BasicProperties.message_id` |
| `timestamp` | `timestamp[us, tz=UTC]` | `BasicProperties.timestamp` (required) |
| `content_type` | `string` (nullable) | `BasicProperties.content_type` |
| `headers` | `string` | `BasicProperties.headers` as compact JSON (`{}` when absent) |
| `body` | `string` (nullable) | message body as UTF-8; non-UTF-8 (binary) → `NULL` |

Projection rules: extra JSON keys in a body never widen the schema; a
declared payload column absent from any in-window message raises naming the
stream and the column with zero batches emitted (never NULL-filled); a
non-JSON or binary body raises an actionable error when payload columns are
declared. An envelope-only spec never parses the body as JSON.

## Usage

```python
from datetime import datetime, timezone

import pyarrow as pa
from balt import ExtractWindow
from balt.connectors.rabbitmq import RabbitMQConnector, RabbitMQStream
from balt.contracts import StreamSpec

spec = StreamSpec(
    name="orders",
    schema=pa.schema(
        [
            pa.field("queue", pa.string()),
            pa.field("exchange", pa.string()),
            pa.field("routing_key", pa.string()),
            pa.field("message_id", pa.string()),
            pa.field("timestamp", pa.timestamp("us", tz="UTC")),
            pa.field("content_type", pa.string()),
            pa.field("headers", pa.string()),
            pa.field("body", pa.string()),
            pa.field("order_id", pa.string()),
        ]
    ),
    partition_by=("timestamp",),
)

connector = RabbitMQConnector(streams=(RabbitMQStream(spec=spec, queue="orders"),))
batches = connector.extract(
    "orders",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        partition_column="timestamp",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only
- `connector.py` — implementation (config resolution, the `_connection`
  seam, the non-destructive fetch loop, envelope/payload projection,
  validation, batching, error translation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract lives in
`openspec/specs/connectors/rabbitmq/spec.md`; unit tests live in
`tests/test_rabbitmq_connector.py`.
