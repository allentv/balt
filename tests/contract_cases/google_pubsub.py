"""Contract case for GooglePubSubConnector."""

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.google_pubsub import GooglePubSubConnector, GooglePubSubStream
from balt.connectors.google_pubsub import connector as google_pubsub_connector
from balt.contracts import Connector, StreamSpec

CONNECTOR_NAME = "GooglePubSubConnector"


def factory(monkeypatch: pytest.MonkeyPatch) -> Connector:
    """A configured GooglePubSubConnector over a faked subscriber (one spec-exact row).

    The fake serves one in-window message for the canonical window
    2026-01-01T00:00Z -> 2026-01-01T01:00Z, then empty pulls, which terminate
    extraction after the bounded consecutive-empty allowance.
    """
    spec = StreamSpec(
        name="events",
        schema=pa.schema(
            [
                pa.field("topic", pa.string()),
                pa.field("message_id", pa.string()),
                pa.field("publish_time", pa.timestamp("us", tz="UTC")),
                pa.field("ordering_key", pa.string()),
                pa.field("attributes", pa.string()),
                pa.field("data", pa.string()),
            ]
        ),
    )
    message = SimpleNamespace(
        message_id="msg-1",
        publish_time=datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
        data=b'{"id": "1"}',
        attributes={"source": "contract-case"},
        ordering_key="",
    )
    received: list[Any] = [SimpleNamespace(ack_id="ack-1", message=message)]

    class _FakeSubscriber:
        def subscription_path(self, project: str, subscription: str) -> str:
            return f"projects/{project}/subscriptions/{subscription}"

        def get_subscription(self, subscription: str) -> Any:
            del subscription
            return SimpleNamespace(topic="projects/demo/topics/events")

        def pull(self, subscription: str, max_messages: int) -> Any:
            del subscription, max_messages
            return SimpleNamespace(
                received_messages=[received.pop(0)] if received else [],
            )

        def modify_ack_deadline(
            self, subscription: str, ack_ids: list[str], ack_deadline_seconds: int
        ) -> None:
            del subscription, ack_ids, ack_deadline_seconds

        def acknowledge(self, subscription: str, ack_ids: list[str]) -> None:
            raise AssertionError("extraction must never acknowledge messages")

        def close(self) -> None:
            pass

    def subscriber() -> Any:
        return _FakeSubscriber()

    monkeypatch.setattr(google_pubsub_connector, "_subscriber", subscriber)
    monkeypatch.setenv("BALT_GOOGLE_PUBSUB_PROJECT_ID", "demo")
    return GooglePubSubConnector(
        streams=(GooglePubSubStream(spec=spec, subscription="events"),),
    )
