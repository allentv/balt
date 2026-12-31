"""Unit tests for the Amazon SQS connector: checklist cases + window/envelope/read-only cases.

The boto3 SQS client is faked at the module-level ``_client_factory`` seam
(design Decision 10): the fake replays scripted receive batches, records every
call — including ``delete_message``/``set_queue_attributes``/``create_queue``/
``delete_queue``, which must never occur — and can fail receives or releases
on demand. The five-case checklist from AGENTS.md (populated / empty /
idempotent / error / schema drift) is joined by configuration precedence,
window semantics, deterministic ordering, envelope and payload projection,
the never-delete/release-on-every-path guarantees, and batching cases.
"""

import sys
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest

from balt.connectors.aws_sqs import AWSSqsConnector, AWSSqsStream
from balt.connectors.aws_sqs import connector as sqs_connector
from balt.connectors.aws_sqs.connector import AWSSqsSettings
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/events"
FIFO_QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/events.fifo"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 10, tzinfo=UTC),
    end=datetime(2026, 1, 1, 12, tzinfo=UTC),
)

ENVELOPE_SCHEMA = pa.schema(
    [
        pa.field("queue", pa.string()),
        pa.field("message_id", pa.string()),
        pa.field("sent_timestamp", pa.timestamp("us", tz="UTC")),
        pa.field("attributes", pa.string()),
        pa.field("message_attributes", pa.string()),
        pa.field("body", pa.string(), nullable=True),
    ]
)
PAYLOAD_SCHEMA = pa.schema(
    [*ENVELOPE_SCHEMA, pa.field("event_type", pa.string()), pa.field("count", pa.int64())]
)
ENVELOPE_SPEC = StreamSpec(name="events", schema=ENVELOPE_SCHEMA)
PAYLOAD_SPEC = StreamSpec(name="events", schema=PAYLOAD_SCHEMA)

_STREAMS = (AWSSqsStream(spec=ENVELOPE_SPEC, queue_url=QUEUE_URL),)
_PAYLOAD_STREAMS = (AWSSqsStream(spec=PAYLOAD_SPEC, queue_url=QUEUE_URL),)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_FORBIDDEN_CALLS = {"delete_message", "set_queue_attributes", "create_queue", "delete_queue"}


@pytest.fixture(autouse=True)
def _no_sqs_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient BALT_AWS_SQS_* variables must not leak into configuration tests."""
    monkeypatch.delenv("BALT_AWS_SQS_REGION", raising=False)


def _at(hour: int, minute: int = 0, second: int = 0) -> datetime:
    return datetime(2026, 1, 1, hour, minute, second, tzinfo=UTC)


def _message(
    message_id: str,
    sent: datetime,
    body: str | bytes | None = b"{}",
    *,
    attributes: dict[str, str] | None = None,
    message_attributes: dict[str, Any] | None = None,
    receipt_handle: str | None = None,
) -> dict[str, Any]:
    """One message dict as ``receive_message`` returns it (system attributes are strings)."""
    ms = str((sent - _EPOCH) // timedelta(milliseconds=1))
    system = {"SentTimestamp": ms, "ApproximateFirstReceiveTimestamp": ms}
    message: dict[str, Any] = {
        "MessageId": message_id,
        "ReceiptHandle": receipt_handle or f"rh-{message_id}",
        "Attributes": system if attributes is None else attributes,
        "Body": body,
    }
    if message_attributes is not None:
        message["MessageAttributes"] = message_attributes
    return message


class _FakeClient:
    """In-memory SQS client replaying scripted receive batches and recording every call."""

    def __init__(self, batches: list[list[dict[str, Any]]]) -> None:
        self._batches = [list(batch) for batch in batches]
        self.calls: list[str] = []
        self.regions: list[str | None] = []
        self.receive_kwargs: list[dict[str, Any]] = []
        self.released: list[tuple[str, int]] = []
        self.deleted: list[str] = []
        self.fail_receive: Exception | None = None
        #: 1-based receive call number from which ``fail_receive`` starts raising.
        self.fail_receive_at: int = 1
        self.fail_release: Exception | None = None

    def receive_message(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append("receive_message")
        self.receive_kwargs.append(kwargs)
        if self.fail_receive is not None and len(self.calls) >= self.fail_receive_at:
            raise self.fail_receive
        if not self._batches:
            return {}
        batch = self._batches.pop(0)
        if not batch:
            return {}
        return {"Messages": [dict(message) for message in batch]}

    def change_message_visibility(self, ReceiptHandle: str, VisibilityTimeout: int) -> None:
        self.calls.append("change_message_visibility")
        if self.fail_release is not None:
            raise self.fail_release
        self.released.append((ReceiptHandle, VisibilityTimeout))

    def delete_message(self, ReceiptHandle: str) -> None:
        self.calls.append("delete_message")
        self.deleted.append(ReceiptHandle)

    def set_queue_attributes(self, **kwargs: Any) -> None:
        del kwargs
        self.calls.append("set_queue_attributes")

    def create_queue(self, **kwargs: Any) -> None:
        del kwargs
        self.calls.append("create_queue")

    def delete_queue(self, **kwargs: Any) -> None:
        del kwargs
        self.calls.append("delete_queue")


def _install(
    monkeypatch: pytest.MonkeyPatch,
    batches: list[list[dict[str, Any]]],
) -> _FakeClient:
    """Patch the module's client factory with a fake over ``batches``; return it."""
    fake = _FakeClient(batches)

    def factory(region: str | None) -> _FakeClient:
        fake.regions.append(region)
        return fake

    monkeypatch.setattr(sqs_connector, "_client_factory", factory)
    return fake


def _fake_boto3(region: str | None) -> Any:
    """A boto3 stand-in whose Session resolves ``region`` (None = unresolvable)."""

    class _Session:
        def __init__(self) -> None:
            self.region_name = region

    class _Module:
        def Session(self) -> _Session:
            return _Session()

    return _Module()


def _connector(
    *,
    streams: tuple[AWSSqsStream, ...] | None = None,
    region: str | None = "us-east-1",
) -> AWSSqsConnector:
    return AWSSqsConnector(
        streams=streams if streams is not None else _STREAMS,
        region=region,
    )


def rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


# --- configuration -------------------------------------------------------------


def test_settings_read_region_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AWS_SQS_REGION", "eu-west-1")
    assert AWSSqsSettings().region == "eu-west-1"


def test_constructor_region_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AWS_SQS_REGION", "env-region")
    fake = _install(monkeypatch, [[]])
    rows_of(_connector(region="ctor-region").extract("events", WINDOW))
    assert fake.regions == ["ctor-region"]


def test_env_region_used_when_constructor_omits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_AWS_SQS_REGION", "us-west-2")
    fake = _install(monkeypatch, [[]])
    rows_of(_connector(region=None).extract("events", WINDOW))
    assert fake.regions == ["us-west-2"]


def test_sdk_chain_region_is_the_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, [[]])
    monkeypatch.setattr(sqs_connector, "_boto3", lambda: _fake_boto3("eu-central-1"))
    rows_of(_connector(region=None).extract("events", WINDOW))
    assert fake.regions == ["eu-central-1"]


def test_missing_region_names_environment_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, [[]])
    monkeypatch.setattr(sqs_connector, "_boto3", lambda: _fake_boto3(None))
    with pytest.raises(ValueError, match="BALT_AWS_SQS_REGION"):
        _connector(region=None).extract("events", WINDOW)
    assert fake.regions == []  # rejected before any client exists


def test_missing_extra_names_the_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "boto3", None)
    with pytest.raises(ImportError, match=r"balt-etl\[aws-sqs\]"):
        _connector().extract("events", WINDOW)


def test_settings_declare_no_credential_variables() -> None:
    """Credentials stay with the AWS SDK chain — the settings class is region-only."""
    assert set(AWSSqsSettings.model_fields) == {"region"}


# --- streams -------------------------------------------------------------------


def test_streams_returns_declared_specs() -> None:
    assert _connector().streams() == (ENVELOPE_SPEC,)


def test_unknown_stream_lists_declared_names() -> None:
    with pytest.raises(KeyError, match="unknown stream") as excinfo:
        _connector().extract("nope", WINDOW)
    assert "'events'" in str(excinfo.value)


def test_duplicate_stream_names_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="duplicate stream name"):
        AWSSqsConnector(streams=(_STREAMS[0], _STREAMS[0]))


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -------


def test_1_populated_window_matches_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 1 — populated window matching spec.schema."""
    _install(
        monkeypatch,
        [[_message("m1", _at(10, 30)), _message("m2", _at(11, 0))], []],
    )
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 2}


def test_2_empty_window_yields_valid_zero_row_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    _install(monkeypatch, [[]])
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}


def test_3_idempotent_rerun_emits_identical_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    scripted = [[_message("m1", _at(11, 0)), _message("m2", _at(10, 30))], []]
    _install(monkeypatch, scripted)
    first = rows_of(_connector().extract("events", WINDOW))
    _install(monkeypatch, scripted)
    second = rows_of(_connector().extract("events", WINDOW))
    assert first == second
    assert [row["message_id"] for row in first] == ["m2", "m1"]  # sorted, not receive order


def test_4_api_failure_raises_chained_with_zero_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 4 — an SQS API failure raises, chained, with zero batches emitted."""
    fake = _install(monkeypatch, [[_message("m1", _at(10, 30))], []])
    failure = RuntimeError("InternalError: service unavailable")
    fake.fail_receive = failure
    fake.fail_receive_at = 2  # first receive delivers, the retry fails
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ConnectionError, match="aws-sqs receive failed") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure
    assert emitted == []
    assert fake.released == [("rh-m1", 0)]  # the first batch's message is still released
    assert fake.deleted == []


def test_5a_added_json_key_leaves_stream_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 5a — source fields not declared in the spec never widen the output."""
    body = b'{"event_type": "click", "count": 2, "noise": "ignored"}'
    _install(monkeypatch, [[_message("m1", _at(10, 30), body)], []])
    batches = list(_connector(streams=_PAYLOAD_STREAMS).extract("events", WINDOW))
    assert batches[0].schema.equals(PAYLOAD_SCHEMA, check_metadata=False)
    row = batches[0].to_pylist()[0]
    assert row["event_type"] == "click" and row["count"] == 2
    assert "noise" not in row


def test_5b_declared_column_missing_raises_with_zero_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 5b — a declared column missing from the source raises, never NULL-fills."""
    _install(monkeypatch, [[_message("m1", _at(10, 30), b'{"event_type": "click"}')], []])
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="count") as excinfo:
        emitted.extend(_connector(streams=_PAYLOAD_STREAMS).extract("events", WINDOW))
    assert "events" in str(excinfo.value)
    assert emitted == []


# --- window semantics ----------------------------------------------------------


def test_half_open_boundary_messages(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        [
            [
                _message("before", _at(9, 59)),
                _message("start", _at(10, 0)),
                _message("last", _at(11, 59)),
                _message("end", _at(12, 0)),
            ],
            [],
        ],
    )
    rows = rows_of(_connector().extract("events", WINDOW))
    assert [row["message_id"] for row in rows] == ["start", "last"]


def test_out_of_order_receive_does_not_truncate_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """No frontier: an at-or-after-end message arriving first does not stop the drain."""
    fake = _install(
        monkeypatch,
        [
            [_message("late", _at(12, 30))],
            [_message("in-window", _at(10, 30))],
            [],
        ],
    )
    rows = rows_of(_connector().extract("events", WINDOW))
    assert [row["message_id"] for row in rows] == ["in-window"]
    assert len(fake.receive_kwargs) == 3  # drained to an empty receive


def test_empty_queue_terminates_after_one_empty_receive(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, [[]])
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}
    assert len(fake.receive_kwargs) == 1


def test_pre_window_messages_are_skipped_but_still_released(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, [[_message("pre", _at(9, 0))], []])
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"events": 0}
    assert fake.released == [("rh-pre", 0)]


def test_historical_window_is_independent_of_current_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    past = ExtractWindow(
        start=datetime(2025, 6, 1, tzinfo=UTC),
        end=datetime(2025, 6, 2, tzinfo=UTC),
    )
    _install(monkeypatch, [[_message("old", datetime(2025, 6, 1, 12, 30, tzinfo=UTC))], []])
    rows = rows_of(_connector().extract("events", past))
    assert [row["message_id"] for row in rows] == ["old"]


def test_message_without_sent_timestamp_raises_naming_stream_and_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(
        monkeypatch,
        [[_message("m1", _at(10, 30), attributes={"ApproximateFirstReceiveTimestamp": "1"})], []],
    )
    emitted: list[pa.RecordBatch] = []
    with pytest.raises(ValueError, match="SentTimestamp") as excinfo:
        emitted.extend(_connector().extract("events", WINDOW))
    assert "events" in str(excinfo.value) and "m1" in str(excinfo.value)
    assert emitted == []
    assert fake.released == [("rh-m1", 0)]  # the message is returned to visibility anyway


# --- envelope ------------------------------------------------------------------


def test_envelope_columns_are_populated_from_the_message(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        [
            [
                _message(
                    "m1",
                    _at(10, 30),
                    b"hello",
                    message_attributes={"source": {"StringValue": "crawler", "DataType": "String"}},
                ),
            ],
            [],
        ],
    )
    [row] = rows_of(_connector().extract("events", WINDOW))
    assert row["queue"] == QUEUE_URL
    assert row["message_id"] == "m1"
    assert row["sent_timestamp"] == _at(10, 30)
    assert row["sent_timestamp"].tzinfo is not None
    assert '"SentTimestamp":"' in row["attributes"]
    assert row["message_attributes"] == '{"source":{"DataType":"String","StringValue":"crawler"}}'
    assert row["body"] == "hello"


def test_binary_body_renders_null_without_payload_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [[_message("m1", _at(10, 30), b"\xff\xfe")], []])
    [row] = rows_of(_connector().extract("events", WINDOW))
    assert row["body"] is None


def test_receive_request_shape_is_long_polling_with_receipt_visibility(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(monkeypatch, [[]])
    rows_of(_connector().extract("events", WINDOW))
    assert fake.receive_kwargs == [
        {
            "QueueUrl": QUEUE_URL,
            "MaxNumberOfMessages": 10,
            "WaitTimeSeconds": 10,
            "VisibilityTimeout": 900,
            "MessageSystemAttributeNames": ["All"],
        }
    ]


# --- JSON payload projection ----------------------------------------------------


def test_payload_columns_are_projected_from_json_body(monkeypatch: pytest.MonkeyPatch) -> None:
    body = b'{"event_type": "click", "count": 3, "extra": true}'
    _install(monkeypatch, [[_message("m1", _at(10, 30), body)], []])
    [row] = rows_of(_connector(streams=_PAYLOAD_STREAMS).extract("events", WINDOW))
    assert row["event_type"] == "click"
    assert row["count"] == 3
    assert row["body"] == body.decode()
    assert "extra" not in row


def test_non_json_body_with_payload_columns_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [[_message("m1", _at(10, 30), b"not json at all")], []])
    with pytest.raises(ValueError, match="not valid JSON") as excinfo:
        rows_of(_connector(streams=_PAYLOAD_STREAMS).extract("events", WINDOW))
    assert "events" in str(excinfo.value) and "m1" in str(excinfo.value)


def test_non_object_json_with_payload_columns_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [[_message("m1", _at(10, 30), b"[1, 2]")], []])
    with pytest.raises(ValueError, match="not a JSON object"):
        rows_of(_connector(streams=_PAYLOAD_STREAMS).extract("events", WINDOW))


def test_binary_body_with_payload_columns_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, [[_message("m1", _at(10, 30), b"\xff\xfe")], []])
    with pytest.raises(ValueError, match="non-UTF-8") as excinfo:
        rows_of(_connector(streams=_PAYLOAD_STREAMS).extract("events", WINDOW))
    assert "events" in str(excinfo.value) and "m1" in str(excinfo.value)


# --- determinism: order and dedupe ------------------------------------------------


def test_standard_queue_sorts_by_sent_timestamp_then_message_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install(
        monkeypatch,
        [
            [_message("c", _at(11, 0)), _message("b", _at(10, 0)), _message("a", _at(10, 0))],
            [],
        ],
    )
    rows = rows_of(_connector().extract("events", WINDOW))
    assert [row["message_id"] for row in rows] == ["a", "b", "c"]


def test_fifo_queue_keeps_receive_order(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        [[_message("late", _at(11, 0)), _message("early", _at(10, 0))], []],
    )
    streams = (AWSSqsStream(spec=ENVELOPE_SPEC, queue_url=FIFO_QUEUE_URL),)
    rows = rows_of(_connector(streams=streams).extract("events", WINDOW))
    assert [row["message_id"] for row in rows] == ["late", "early"]


def test_redelivered_message_is_emitted_once(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(
        monkeypatch,
        [
            [_message("m1", _at(10, 30), receipt_handle="rh-1")],
            [_message("m1", _at(10, 30), receipt_handle="rh-2")],
            [],
        ],
    )
    rows = rows_of(_connector().extract("events", WINDOW))
    assert [row["message_id"] for row in rows] == ["m1"]
    assert fake.released == [("rh-1", 0), ("rh-2", 0)]  # both receipt handles returned


# --- read-only posture: never delete, release everything ---------------------------


def test_success_releases_every_handle_and_never_mutates_the_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _install(
        monkeypatch,
        [
            [
                _message("in", _at(10, 30)),
                _message("pre", _at(9, 0)),
                _message("post", _at(13, 0)),
            ],
            [_message("in2", _at(11, 0))],
            [],
        ],
    )
    rows = rows_of(_connector().extract("events", WINDOW))
    assert [row["message_id"] for row in rows] == ["in", "in2"]
    assert fake.deleted == []
    assert set(fake.calls) == {"receive_message", "change_message_visibility"}
    assert not (_FORBIDDEN_CALLS & set(fake.calls))
    assert fake.released == [("rh-in", 0), ("rh-pre", 0), ("rh-post", 0), ("rh-in2", 0)]


def test_failure_still_releases_every_received_handle(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, [[_message("m1", _at(10, 30))]])
    failure = RuntimeError("timeout")
    fake.fail_receive = failure
    fake.fail_receive_at = 2  # first receive delivers, the next fails
    with pytest.raises(ConnectionError, match="aws-sqs receive failed"):
        rows_of(_connector().extract("events", WINDOW))
    assert fake.released == [("rh-m1", 0)]
    assert fake.deleted == []
    assert not (_FORBIDDEN_CALLS & set(fake.calls))


def test_release_failure_raises_naming_the_original_error(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, [[_message("m1", _at(10, 30))], []])
    failure = RuntimeError("receipt handle expired")
    fake.fail_release = failure
    with pytest.raises(ConnectionError, match="aws-sqs release failed") as excinfo:
        rows_of(_connector().extract("events", WINDOW))
    assert excinfo.value.__cause__ is failure
    assert "receipt handle expired" in str(excinfo.value)


def test_release_failure_never_masks_an_in_flight_error(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _install(monkeypatch, [[_message("m1", _at(10, 30))]])
    fake.fail_receive = RuntimeError("connection reset")
    fake.fail_receive_at = 2
    fake.fail_release = RuntimeError("handle already gone")
    with pytest.raises(ConnectionError, match="aws-sqs receive failed") as excinfo:
        rows_of(_connector().extract("events", WINDOW))
    assert "connection reset" in str(excinfo.value)


# --- batching --------------------------------------------------------------------


def test_batching_at_two_rows_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sqs_connector, "_BATCH_ROWS", 2)
    _install(
        monkeypatch,
        [[_message(f"m{i}", _at(10, i)) for i in range(5)], []],
    )
    batches = list(_connector().extract("events", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert all(batch.schema.equals(ENVELOPE_SCHEMA, check_metadata=False) for batch in batches)
