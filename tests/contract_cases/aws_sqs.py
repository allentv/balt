"""Contract case for AWSSqsConnector."""

from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.aws_sqs import AWSSqsConnector, AWSSqsStream
from balt.connectors.aws_sqs import connector as aws_sqs_connector
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "AWSSqsConnector"

_QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/events"
#: 2026-01-01T00:30:00Z in epoch milliseconds (inside the canonical window).
_MESSAGE_MS = 1_767_227_400_000


class _FakeClient:
    """In-memory SQS client serving one spec-exact in-window message, then empty receives.

    Every mutating queue API raises on the spot: extraction must never delete,
    create, or reconfigure anything.
    """

    def __init__(self) -> None:
        self._served = False

    def receive_message(self, **kwargs: Any) -> dict[str, Any]:
        del kwargs
        if self._served:
            return {}
        self._served = True
        return {
            "Messages": [
                {
                    "MessageId": "msg-1",
                    "ReceiptHandle": "rh-1",
                    "Attributes": {
                        "SentTimestamp": str(_MESSAGE_MS),
                        "ApproximateFirstReceiveTimestamp": str(_MESSAGE_MS),
                    },
                    "MessageAttributes": {
                        "source": {"StringValue": "contract-case", "DataType": "String"},
                    },
                    "Body": '{"id": "1"}',
                }
            ]
        }

    def change_message_visibility(self, ReceiptHandle: str, VisibilityTimeout: int) -> None:
        del ReceiptHandle, VisibilityTimeout

    def delete_message(self, ReceiptHandle: str) -> None:
        del ReceiptHandle
        raise AssertionError("extraction must never delete messages")

    def set_queue_attributes(self, **kwargs: Any) -> None:
        del kwargs
        raise AssertionError("extraction must never change queue attributes")

    def create_queue(self, **kwargs: Any) -> None:
        del kwargs
        raise AssertionError("extraction must never create queues")

    def delete_queue(self, **kwargs: Any) -> None:
        del kwargs
        raise AssertionError("extraction must never delete queues")


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured AWSSqsConnector over an in-memory SQS client fake.

    The fake serves one in-window message for the canonical window
    2026-01-01T00:00Z -> 2026-01-01T01:00Z, then an empty receive, which
    terminates the drain-to-empty loop after the first long poll.
    """
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("queue", pa.string()),
                pa.field("message_id", pa.string()),
                pa.field("sent_timestamp", pa.timestamp("us", tz="UTC")),
                pa.field("attributes", pa.string()),
                pa.field("message_attributes", pa.string()),
                pa.field("body", pa.string(), nullable=True),
            ]
        ),
    )

    def client_factory(region: str | None) -> _FakeClient:
        del region
        return _FakeClient()

    monkeypatch.setattr(aws_sqs_connector, "_client_factory", client_factory)
    return AWSSqsConnector(
        streams=(AWSSqsStream(spec=spec, queue_url=_QUEUE_URL),),
        region="us-east-1",
    )
