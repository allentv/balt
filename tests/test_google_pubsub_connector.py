"""Unit tests for the Google Pub/Sub connector: AGENTS.md's five mandated cases.

The subscriber is faked at one module-level seam (``_subscriber``), so no GCP
project is required: canned pull responses exercise window/frontier
termination, the fixed envelope and JSON payload projection, config
precedence, deterministic order and dedupe, and the never-acknowledge /
release-everything posture on success and on failure.
"""

import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.google_pubsub import GooglePubSubConnector, GooglePubSubStream
from balt.connectors.google_pubsub import connector as pubsub_module
from balt.connectors.google_pubsub.connector import GooglePubSubSettings
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

TOPIC = "projects/demo/topics/orders"
SUBSCRIPTION_PATH = "projects/demo/subscriptions/events"

ENVELOPE_SCHEMA = pa.schema(
    [
        pa.field("topic", pa.string()),
        pa.field("message_id", pa.string()),
        pa.field("publish_time", pa.timestamp("us", tz="UTC")),
        pa.field("ordering_key", pa.string()),
        pa.field("attributes", pa.string()),
        pa.field("data", pa.string()),
    ]
)
PAYLOAD_SCHEMA = pa.schema(
    [*ENVELOPE_SCHEMA, pa.field("event_type", pa.string()), pa.field("count", pa.int64())]
)

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, tzinfo=UTC),
)
NOON_WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)
HISTORICAL_WINDOW = ExtractWindow(
    start=datetime(2020, 6, 1, 12, tzinfo=UTC),
    end=datetime(2020, 6, 1, 13, tzinfo=UTC),
)

Response = list[tuple[str, Any]]


def _message(
    message_id: str,
    publish_time: datetime | None,
    data: bytes = b"",
    attributes: dict[str, str] | None = None,
    ordering_key: str = "",
) -> Any:
    return SimpleNamespace(
        message_id=message_id,
        publish_time=publish_time,
        data=data,
        attributes={} if attributes is None else attributes,
        ordering_key=ordering_key,
    )


class _FakeSubscriber:
    """In-memory SubscriberClient standing in for the real gRPC client.

    ``responses`` is consumed one pull at a time (an ``Exception`` entry is
    raised by ``pull``); once exhausted, pulls return empty responses, which
    terminates extraction after the bounded consecutive-empty allowance.
    """

    def __init__(
        self,
        responses: list[Response | Exception],
        *,
        topic: str | Exception = TOPIC,
        fail_release: bool = False,
    ) -> None:
        self._responses = list(responses)
        self._topic = topic
        self._fail_release = fail_release
        self.pull_calls: list[tuple[str, int]] = []
        self.paths: list[tuple[str, str]] = []
        self.lookups: list[str] = []
        self.releases: list[tuple[str, list[str], int]] = []
        self.acknowledged: list[tuple[str, list[str]]] = []
        self.closed = False

    def subscription_path(self, project: str, subscription: str) -> str:
        self.paths.append((project, subscription))
        return f"projects/{project}/subscriptions/{subscription}"

    def get_subscription(self, subscription: str) -> Any:
        self.lookups.append(subscription)
        if isinstance(self._topic, Exception):
            raise self._topic
        return SimpleNamespace(topic=self._topic)

    def pull(self, subscription: str, max_messages: int) -> Any:
        self.pull_calls.append((subscription, max_messages))
        next_response: Response | Exception = self._responses.pop(0) if self._responses else []
        if isinstance(next_response, Exception):
            raise next_response
        return SimpleNamespace(
            received_messages=[
                SimpleNamespace(ack_id=ack_id, message=message) for ack_id, message in next_response
            ]
        )

    def modify_ack_deadline(
        self, subscription: str, ack_ids: list[str], ack_deadline_seconds: int
    ) -> None:
        if self._fail_release:
            raise ConnectionError("modify_ack_deadline refused by server")
        self.releases.append((subscription, list(ack_ids), ack_deadline_seconds))

    def acknowledge(self, subscription: str, ack_ids: list[str]) -> None:
        self.acknowledged.append((subscription, list(ack_ids)))

    def close(self) -> None:
        self.closed = True


def _install(
    monkeypatch: pytest.MonkeyPatch,
    responses: list[Response | Exception],
    **kwargs: Any,
) -> _FakeSubscriber:
    """Patch the module's subscriber factory with a fake over ``responses``; return it."""
    fake = _FakeSubscriber(responses, **kwargs)
    monkeypatch.setattr(pubsub_module, "_subscriber", lambda: fake)
    return fake


def _spec(schema: pa.Schema = ENVELOPE_SCHEMA, name: str = "events") -> StreamSpec:
    return StreamSpec(name=name, schema=schema)


def _stream(
    spec: StreamSpec | None = None,
    subscription: str = "events",
) -> GooglePubSubStream:
    return GooglePubSubStream(
        spec=spec if spec is not None else _spec(), subscription=subscription
    )


def _connector(
    streams: tuple[GooglePubSubStream, ...] | None = None,
    *,
    project_id: str | None = "demo",
) -> GooglePubSubConnector:
    return GooglePubSubConnector(
        streams=streams if streams is not None else (_stream(),),
        project_id=project_id,
    )


def rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


@pytest.fixture(autouse=True)
def _no_project_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_GOOGLE_PUBSUB_PROJECT_ID must not leak into configuration tests."""
    monkeypatch.delenv("BALT_GOOGLE_PUBSUB_PROJECT_ID", raising=False)


# --- configuration -----------------------------------------------------------


def test_settings_read_project_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_PUBSUB_PROJECT_ID", "env-project")
    assert GooglePubSubSettings().project_id == "env-project"


def test_constructor_settings_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_PUBSUB_PROJECT_ID", "env-project")
    assert GooglePubSubSettings(project_id="ctor-project").project_id == "ctor-project"


def test_env_project_resolves_bare_subscription(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_PUBSUB_PROJECT_ID", "env-project")
    fake = _install(monkeypatch, [[]])
    list(_connector(project_id=None).extract("events", WINDOW))
    assert fake.paths == [("env-project", "events")]
    assert fake.lookups == ["projects/env-project/subscriptions/events"]


def test_constructor_project_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_GOOGLE_PUBSUB_PROJECT_ID", "env-project")
    fake = _install(monkeypatch, [[]])
    list(_connector(project_id="ctor-project").extract("events", WINDOW))
    assert fake.paths == [("ctor-project", "events")]


def test_full_path_subscription_needs_no_project(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, [[]])
    stream = _stream(subscription="projects/other/subscriptions/solo")
    list(_connector(streams=(stream,), project_id=None).extract("events", WINDOW))
    assert fake.paths == []  # subscription_path never consulted
    assert fake.pull_calls[0][0] == "projects/other/subscriptions/solo"


def test_missing_project_names_environment_variable() -> None:
    with pytest.raises(ValueError, match="BALT_GOOGLE_PUBSUB_PROJECT_ID"):
        _connector(project_id=None).extract("events", WINDOW)


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "google", None)
    monkeypatch.setitem(sys.modules, "google.cloud.pubsub_v1", None)
    with pytest.raises(ImportError, match=r"balt-etl\[google-pubsub\]"):
        _connector().extract("events", WINDOW)


# --- streams -----------------------------------------------------------------


def test_streams_returns_declared_specs() -> None:
    assert _connector().streams() == (_spec(),)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        _connector(streams=(_stream(), _stream()))


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") ------


def test_1_populated_window_matches_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 1 — populated window matching spec.schema."""
    _install(
        monkeypatch,
        [
            [
                ("ack-1", _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC), b"{}")),
                ("ack-2", _message("m2", datetime(2026, 1, 1, 0, 20, tzinfo=UTC), b"{}")),
                ("ack-3", _message("m3", datetime(2026, 1, 1, 0, 30, tzinfo=UTC), b"{}")),
            ]
        ],
    )
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 3}


def test_2_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    _install(monkeypatch, [[]])
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    responses: list[Response | Exception] = [
        [
            ("ack-1", _message("m2", datetime(2026, 1, 1, 0, 40, tzinfo=UTC), b'{"n": 2}')),
            ("ack-2", _message("m1", datetime(2026, 1, 1, 0, 15, tzinfo=UTC), b'{"n": 1}')),
        ]
    ]
    _install(monkeypatch, responses)
    first = rows_of(_connector().extract("events", WINDOW))
    _install(monkeypatch, responses)  # unchanged backlog, fresh leases
    second = rows_of(_connector().extract("events", WINDOW))
    assert first == second
    assert [row["message_id"] for row in first] == ["m1", "m2"]


def test_4_service_failure_raises_and_emits_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 4 — a service failure raises, chained, with zero batches emitted."""
    failure = ConnectionError("connection refused by server")
    _install(
        monkeypatch,
        [
            [("ack-1", _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC), b"{}"))],
            failure,
        ],
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="pull failed") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "connection refused by server" in str(excinfo.value)
    assert excinfo.value.__cause__ is failure


def test_5a_added_json_key_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 5a — source fields not declared in the spec never widen the output."""
    spec = _spec(PAYLOAD_SCHEMA)
    _install(
        monkeypatch,
        [
            [
                (
                    "ack-1",
                    _message(
                        "m1",
                        datetime(2026, 1, 1, 0, 10, tzinfo=UTC),
                        b'{"event_type": "created", "count": 2, "extra": "x"}',
                    ),
                )
            ]
        ],
    )
    batches = list(_connector(streams=(_stream(spec),)).extract("events", WINDOW))
    assert batches[0].schema.equals(PAYLOAD_SCHEMA, check_metadata=False)
    assert "extra" not in batches[0].schema.names
    assert batches[0].to_pylist()[0]["count"] == 2


def test_5b_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    spec = _spec(PAYLOAD_SCHEMA)
    fake = _install(
        monkeypatch,
        [
            [
                (
                    "ack-1",
                    _message(
                        "m1",
                        datetime(2026, 1, 1, 0, 10, tzinfo=UTC),
                        b'{"event_type": "created"}',
                    ),
                )
            ]
        ],
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="count") as excinfo:
        for batch in _connector(streams=(_stream(spec),)).extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "events" in str(excinfo.value)  # names the stream
    assert fake.closed and fake.releases and fake.acknowledged == []


# --- window semantics ---------------------------------------------------------


def test_half_open_boundary_messages(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        [
            [
                ("ack-a", _message("pre", datetime(2026, 1, 1, 9, 59, tzinfo=UTC))),
                ("ack-b", _message("start", datetime(2026, 1, 1, 10, 0, tzinfo=UTC))),
                ("ack-c", _message("last", datetime(2026, 1, 1, 11, 59, 59, 999000, tzinfo=UTC))),
                ("ack-d", _message("end", datetime(2026, 1, 1, 12, 0, tzinfo=UTC))),
            ]
        ],
    )
    rows = rows_of(_connector().extract("events", NOON_WINDOW))
    assert [row["message_id"] for row in rows] == ["start", "last"]


def test_frontier_response_stops_pulling(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(
        monkeypatch,
        [
            [("ack-1", _message("m1", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)))],
            [("ack-2", _message("m2", datetime(2026, 1, 1, 12, 0, tzinfo=UTC)))],
        ],
    )
    rows = rows_of(_connector().extract("events", NOON_WINDOW))
    assert [row["message_id"] for row in rows] == ["m1"]
    assert len(fake.pull_calls) == 2  # frontier seen; no further pulls


def test_empty_backlog_terminates_after_bounded_pulls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, [[]])
    rows = rows_of(_connector().extract("events", WINDOW))
    assert rows == []
    assert len(fake.pull_calls) == 3  # _MAX_CONSECUTIVE_EMPTY_PULLS


def test_pre_window_response_keeps_extracting(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(
        monkeypatch,
        [
            [("ack-1", _message("old", datetime(2026, 1, 1, 9, 0, tzinfo=UTC)))],
            [("ack-2", _message("in", datetime(2026, 1, 1, 10, 30, tzinfo=UTC)))],
        ],
    )
    rows = rows_of(_connector().extract("events", NOON_WINDOW))
    assert [row["message_id"] for row in rows] == ["in"]
    assert len(fake.pull_calls) == 5  # pre-window + in-window + 3 empties


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(
        monkeypatch,
        [[("ack-1", _message("old", datetime(2020, 6, 1, 12, 30, tzinfo=UTC)))]],
    )
    counts = assert_connector_contract(_connector(), HISTORICAL_WINDOW)
    assert counts == {"events": 1}


# --- envelope -----------------------------------------------------------------


def test_envelope_columns_are_populated_from_the_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(
        monkeypatch,
        [
            [
                (
                    "ack-1",
                    _message(
                        "m1",
                        datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
                        data=b"payload",
                        attributes={"b": "2", "a": "1"},
                        ordering_key="key-1",
                    ),
                )
            ]
        ],
    )
    rows = rows_of(_connector().extract("events", WINDOW))
    assert rows == [
        {
            "topic": TOPIC,
            "message_id": "m1",
            "publish_time": datetime(2026, 1, 1, 0, 30, tzinfo=UTC),
            "ordering_key": "key-1",
            "attributes": '{"a":"1","b":"2"}',
            "data": "payload",
        }
    ]
    assert fake.lookups == [SUBSCRIPTION_PATH]  # one read-only topic lookup per extract
    assert len(fake.pull_calls) == 4  # in-window response + 3 empties


def test_message_without_publish_time_raises_naming_stream_and_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, [[("ack-1", _message("m1", None))]])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError) as excinfo:
        for batch in _connector().extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "events" in str(excinfo.value) and "m1" in str(excinfo.value)
    assert fake.closed and fake.releases  # the pulled ack_id is still released


def test_empty_data_yields_null_data_column(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        [[("ack-1", _message("m1", datetime(2026, 1, 1, 0, 30, tzinfo=UTC), attributes={"a": "1"}))]],
    )
    row = rows_of(_connector().extract("events", WINDOW))[0]
    assert row["data"] is None
    assert row["attributes"] == '{"a":"1"}'


def test_non_utf8_data_raises_naming_stream_and_id(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        [[("ack-1", _message("m1", datetime(2026, 1, 1, 0, 30, tzinfo=UTC), data=b"\xff\xfe"))]],
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="UTF-8") as excinfo:
        for batch in _connector().extract("events", WINDOW):
            emitted.append(batch)
    assert emitted == []
    assert "events" in str(excinfo.value) and "m1" in str(excinfo.value)


# --- JSON payload projection ---------------------------------------------------


def test_payload_columns_are_projected_from_json_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = _spec(PAYLOAD_SCHEMA)
    _install(
        monkeypatch,
        [
            [
                (
                    "ack-1",
                    _message(
                        "m1",
                        datetime(2026, 1, 1, 0, 10, tzinfo=UTC),
                        b'{"event_type": "created", "count": 3, "noise": true}',
                    ),
                )
            ]
        ],
    )
    row = rows_of(_connector(streams=(_stream(spec),)).extract("events", WINDOW))[0]
    assert row["event_type"] == "created"
    assert row["count"] == 3
    assert "noise" not in row


def test_non_json_data_with_payload_columns_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(PAYLOAD_SCHEMA)
    _install(
        monkeypatch,
        [
            [
                (
                    "ack-1",
                    _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC), b"not json{"),
                )
            ]
        ],
    )
    with pytest.raises(ValueError, match="not valid JSON") as excinfo:
        rows_of(_connector(streams=(_stream(spec),)).extract("events", WINDOW))
    assert "events" in str(excinfo.value) and "m1" in str(excinfo.value)


def test_non_object_json_with_payload_columns_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(PAYLOAD_SCHEMA)
    _install(
        monkeypatch,
        [[("ack-1", _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC), b"[1, 2]"))]],
    )
    with pytest.raises(ValueError, match="not a JSON object"):
        rows_of(_connector(streams=(_stream(spec),)).extract("events", WINDOW))


def test_null_data_with_payload_columns_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    spec = _spec(PAYLOAD_SCHEMA)
    _install(
        monkeypatch,
        [
            [
                (
                    "ack-1",
                    _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC), attributes={"a": "1"}),
                )
            ]
        ],
    )
    with pytest.raises(ValueError, match="empty data") as excinfo:
        rows_of(_connector(streams=(_stream(spec),)).extract("events", WINDOW))
    assert "events" in str(excinfo.value)


# --- determinism ----------------------------------------------------------------


def test_interleaved_deliveries_are_reordered(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(
        monkeypatch,
        [
            [
                ("ack-b", _message("b", datetime(2026, 1, 1, 0, 45, tzinfo=UTC))),
                ("ack-z", _message("z", datetime(2026, 1, 1, 0, 30, tzinfo=UTC))),
                ("ack-a", _message("a", datetime(2026, 1, 1, 0, 30, tzinfo=UTC))),
            ],
            [("ack-e", _message("e", datetime(2026, 1, 1, 1, tzinfo=UTC)))],
        ],
    )
    rows = rows_of(_connector().extract("events", WINDOW))
    assert [row["message_id"] for row in rows] == ["a", "z", "b"]
    assert len(fake.pull_calls) == 2


def test_redelivered_message_is_emitted_once(monkeypatch: pytest.MonkeyPatch) -> None:
    message = _message("m1", datetime(2026, 1, 1, 0, 30, tzinfo=UTC), b"{}")
    fake = _install(monkeypatch, [[("ack-1", message)], [("ack-2", message)]])
    rows = rows_of(_connector().extract("events", WINDOW))
    assert [row["message_id"] for row in rows] == ["m1"]
    assert fake.releases == [(SUBSCRIPTION_PATH, ["ack-1", "ack-2"], 0)]


# --- read-only posture: never acknowledge, release everything --------------------


def test_success_releases_every_ack_id_and_never_acknowledges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(
        monkeypatch,
        [
            [
                ("ack-1", _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC))),
                ("ack-2", _message("m2", datetime(2026, 1, 1, 0, 20, tzinfo=UTC))),
            ]
        ],
    )
    list(_connector().extract("events", WINDOW))
    assert fake.releases == [(SUBSCRIPTION_PATH, ["ack-1", "ack-2"], 0)]
    assert fake.acknowledged == []
    assert fake.closed


def test_failure_releases_pulled_ack_ids_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(
        monkeypatch,
        [
            [("ack-1", _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC)))],
            ConnectionError("service unavailable"),
        ],
    )
    with pytest.raises(ConnectionError, match="pull failed"):
        rows_of(_connector().extract("events", WINDOW))
    assert fake.releases == [(SUBSCRIPTION_PATH, ["ack-1"], 0)]
    assert fake.acknowledged == []
    assert fake.closed


def test_topic_lookup_failure_is_chained_and_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure = ConnectionError("subscription not found")
    fake = _install(monkeypatch, [], topic=failure)
    with pytest.raises(ConnectionError, match="subscription lookup failed") as excinfo:
        rows_of(_connector().extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure
    assert fake.releases == []  # nothing was pulled
    assert fake.acknowledged == [] and fake.closed


def test_release_failure_raises_when_extract_would_succeed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(
        monkeypatch,
        [[("ack-1", _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC)))]],
        fail_release=True,
    )
    with pytest.raises(ConnectionError, match="release failed"):
        rows_of(_connector().extract("events", WINDOW))


def test_release_failure_never_masks_an_in_flight_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(
        monkeypatch,
        [
            [("ack-1", _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC)))],
            ConnectionError("connection refused by server"),
        ],
        fail_release=True,
    )
    with pytest.raises(ConnectionError, match="pull failed") as excinfo:
        rows_of(_connector().extract("events", WINDOW))
    assert "connection refused by server" in str(excinfo.value)


def test_client_closes_on_validation_failure_after_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = _spec(PAYLOAD_SCHEMA)
    fake = _install(
        monkeypatch,
        [
            [
                (
                    "ack-1",
                    _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC), b'{"event_type": "x"}'),
                )
            ]
        ],
    )
    with pytest.raises(ValueError, match="count"):
        rows_of(_connector(streams=(_stream(spec),)).extract("events", WINDOW))
    assert fake.releases == [(SUBSCRIPTION_PATH, ["ack-1"], 0)]
    assert fake.closed and fake.acknowledged == []


# --- batching --------------------------------------------------------------------


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pubsub_module, "_BATCH_ROWS", 2)
    _install(
        monkeypatch,
        [
            [
                ("ack-1", _message("m1", datetime(2026, 1, 1, 0, 10, tzinfo=UTC))),
                ("ack-2", _message("m2", datetime(2026, 1, 1, 0, 20, tzinfo=UTC))),
                ("ack-3", _message("m3", datetime(2026, 1, 1, 0, 30, tzinfo=UTC))),
                ("ack-4", _message("m4", datetime(2026, 1, 1, 0, 40, tzinfo=UTC))),
                ("ack-5", _message("m5", datetime(2026, 1, 1, 0, 50, tzinfo=UTC))),
            ]
        ],
    )
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(ENVELOPE_SCHEMA, check_metadata=False) for batch in batches)
