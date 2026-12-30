# Kafka connector

Extracts offset-bounded, window-bounded message streams from Kafka topics
into Arrow record batches, so balt pipelines can load event streams into
Iceberg, Delta, or flat files without exporting topics to files first.

## Install

The driver is an optional extra and is imported lazily on first extract:

```bash
pip install "balt-etl[kafka]"
```

## Configuration

- Constructor: `KafkaConnector(streams=(...), bootstrap_servers=...)` —
  `bootstrap_servers` is optional and overrides the environment.
- Environment (loaded through `KafkaSettings`, a `pydantic-settings`
  `BaseSettings` class):

| Variable | Purpose | Required | Constructor override |
| -------- | ------- | -------- | -------------------- |
| `BALT_KAFKA_BOOTSTRAP_SERVERS` | Comma-separated broker list | No — defaults to `localhost:9092` | `bootstrap_servers` |
| `BALT_KAFKA_SECURITY_PROTOCOL` | e.g. `SASL_SSL` for authenticated clusters | No | — |
| `BALT_KAFKA_SASL_MECHANISM` | e.g. `PLAIN` | No | — |
| `BALT_KAFKA_SASL_USERNAME` | SASL username | No | — |
| `BALT_KAFKA_SASL_PASSWORD` | SASL password (never logged) | No | — |

A configuration value rejected by the client raises an error naming the
environment variable that supplied it. Credentials are never hardcoded.

## Window mapping

`extract(stream, window)` derives its bounds solely from `ExtractWindow`
(never the wall clock), half-open `[start, end)`: for every partition of the
bound topic the connector resolves the first offset whose message timestamp
is at or after `window.start` via `offsets_for_times`, assigns those offsets
manually, and consumes until a message timestamp reaches `window.end`,
pausing that partition. Partitions with no message at or after `start` are
skipped as exhausted. Reruns of an unchanged topic are byte-identical;
rows are ordered by `(partition, offset)` across partitions.

## Streams

Streams are declared by the caller, never introspected: each
`KafkaStream(spec, topic)` binds one fixed `StreamSpec` to one topic. Every
record carries the fixed envelope, and any other declared column is
projected from the message `value` parsed as a JSON object:

| Column | Type | Source |
| ------ | ---- | ------ |
| `topic` | `string` | message topic |
| `partition` | `int32` | message partition |
| `offset` | `int64` | message offset |
| `timestamp` | `timestamp[us, tz=UTC]` | broker message timestamp |
| `key` | `string` (nullable) | UTF-8 message key, `NULL` when absent |
| `headers` | `string` | compact JSON array of `[name, value]` pairs (`[]` when none) |
| `value` | `string` (nullable) | UTF-8 message value, `NULL` for tombstones |

Schema drift cannot widen or null-fill output: extra JSON keys in a value
are ignored, a declared payload column missing from an in-window message
raises naming the stream and column with zero batches emitted, and a
non-JSON or tombstoned value raises when payload columns are declared.

## Read-only guarantee

Extraction never disturbs any consumer group: manual partition assignment
only (never `subscribe()`), `enable.auto.commit=False`, no offset commit or
store call anywhere in the connector, and a unique throwaway
`group.id` per extract that exists only because the client requires one.
The consumer is closed on every path — success, validation failure, or
client error — before any batch exists.

## Usage

```python
from datetime import UTC, datetime

import pyarrow as pa

from balt import ExtractWindow, StreamSpec
from balt.connectors.kafka import KafkaConnector, KafkaStream

spec = StreamSpec(
    name="clicks",
    schema=pa.schema(
        [
            pa.field("topic", pa.string()),
            pa.field("partition", pa.int32()),
            pa.field("offset", pa.int64()),
            pa.field("timestamp", pa.timestamp("us", tz="UTC")),
            pa.field("key", pa.string(), nullable=True),
            pa.field("headers", pa.string()),
            pa.field("value", pa.string(), nullable=True),
            pa.field("kind", pa.string()),  # projected from the JSON value
        ]
    ),
    partition_by=("timestamp",),
)
connector = KafkaConnector(
    streams=(
        KafkaStream(spec=spec, topic="clicks"),
    ),
    bootstrap_servers="kafka.internal:9092",  # or BALT_KAFKA_BOOTSTRAP_SERVERS
)
batches = connector.extract(
    "clicks",
    ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 1, 2, tzinfo=UTC),
        partition_column="timestamp",
    ),
)
```

## Layout

- `__init__.py` — public re-exports only (no `schemas.py`: bindings are
  caller-declared)
- `connector.py` — implementation (settings resolution, lazy driver import,
  offset resolution, consume loop, envelope/payload projection, validation)
- `CHANGELOG.md` — revision history for this connector

The behavior contract is the `connectors/kafka` capability (delta spec in
`openspec/changes/add-kafka-connector/specs/`); unit tests live in
`tests/test_kafka_connector.py`.
