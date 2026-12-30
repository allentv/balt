"""Unit tests for the Marketo connector: AGENTS.md's five mandated cases plus
job lifecycle, 31-day window splitting, projection, and configuration.

HTTP is faked at the single ``transport=`` seam (recorded calls, canned
responses for the four Bulk Extract endpoints) and polling waits go through
the ``sleep=`` seam, so every test runs instantly with no network.
"""

import json
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest

import balt.connectors.marketo.connector as connector_module
from balt.connectors.marketo import (
    ACTIVITIES_SPEC,
    LEADS_SPEC,
    MarketoApiError,
    MarketoConnector,
    MarketoSettings,
)
from balt.contracts import ExtractWindow, StreamSpec
from balt.testing import assert_connector_contract

BASE_URL = "https://munchkin-1000.mktorest.com"  # sanitized example instance host
ACCESS_TOKEN = "sanitized-access-token"

WINDOW = ExtractWindow(
    start=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
    end=datetime(2026, 1, 1, 1, 0, tzinfo=UTC),
    partition_column="event_date",
)

ACTIVITIES_HEADER = (
    "marketoGUID,leadId,activityDate,activityTypeId,campaignId,"
    "primaryAttributeValueId,primaryAttributeValue,attributes"
)
LEADS_HEADER = "id,email,firstName,lastName,createdAt,updatedAt"

# File order is deliberately shuffled so ordering assertions prove the sort.
_ACTIVITY_ROWS = [
    # Quoted "null" must stay the string "null".
    'guid-b30,103,2026-01-01T00:30:00Z,2,7,303,"null","{""email"":""mid@example.com""}"',
    'guid-a30,103,2026-01-01T00:30:00Z,2,7,303,At Tie,"{""email"":""tie@example.com""}"',
    "guid-end,105,2026-01-01T01:00:00Z,1,,302,At End,null",
    "guid-pre,101,2025-12-31T23:59:59Z,1,,302,Pre Window,null",
    'guid-start,102,2026-01-01T00:00:00Z,1,,302,At Start,"{""email"":""start@example.com""}"',
    # Unquoted literal null must become NULL (along with the empty int columns).
    "guid-45,106,2026-01-01T00:45:00Z,3,,,null,null",
]

_LEAD_ROWS = [
    "202,lead1@example.com,Lead,One,2026-01-01T00:45:00Z,2026-01-01T01:00:00Z",
    "201,lead0@example.com,Lead,Zero,2025-12-30T10:00:00Z,2026-01-01T00:15:00Z",
    "203,lead2@example.com,Lead,Two,2025-11-01T00:00:00Z,2025-12-31T23:00:00Z",
    "204,lead3@example.com,Lead,Three,2026-01-01T00:05:00Z,2026-01-01T00:50:00Z",
]


def _csv(header: str, rows: list[str]) -> bytes:
    return ("\n".join([header, *rows]) + "\n").encode("utf-8")


ACTIVITIES_CSV = _csv(ACTIVITIES_HEADER, _ACTIVITY_ROWS)
LEADS_CSV = _csv(LEADS_HEADER, _LEAD_ROWS)

# A 65-day window's export file (the fake serves the same file to every
# sub-window job, so sub-window boundary records come back more than once).
WIDE_ACTIVITIES_CSV = _csv(
    ACTIVITIES_HEADER,
    [
        "guid-pre,101,2025-12-31T23:59:59Z,1,,302,Pre Window,null",
        "guid-start,102,2026-01-01T00:00:00Z,1,,302,At Start,null",
        # Exactly start + 31 days: the boundary between sub-window jobs 1 and 2.
        "guid-split,103,2026-02-01T00:00:00Z,1,,302,Split Boundary,null",
        "guid-end,104,2026-03-07T00:00:00Z,1,,302,At End,null",
    ],
)

Handler = Callable[[str, str, bytes | None], tuple[int, bytes] | None]
Call = tuple[str, str, dict[str, str], bytes | None]


class _FakeTransport:
    """Records every call; routes the four Bulk Extract endpoints by URL suffix.

    A ``handler`` short-circuits any request it answers (returns non-None);
    everything else falls through to the default create/enqueue/status/file
    responses, with the export file body taken from the constructor CSVs.
    """

    def __init__(
        self,
        activities_csv: bytes | None = None,
        leads_csv: bytes | None = None,
        handler: Handler | None = None,
    ) -> None:
        self.calls: list[Call] = []
        self.activities_csv = ACTIVITIES_CSV if activities_csv is None else activities_csv
        self.leads_csv = LEADS_CSV if leads_csv is None else leads_csv
        self._handler = handler

    def __call__(
        self, method: str, url: str, headers: Mapping[str, str], body: bytes | None
    ) -> tuple[int, bytes]:
        self.calls.append((method, url, dict(headers), body))
        if self._handler is not None:
            response = self._handler(method, url, body)
            if response is not None:
                return response
        return self._route(url)

    def _route(self, url: str) -> tuple[int, bytes]:
        export_id = 9001 if "/activities/" in url else 9002
        if url.endswith("create.json"):
            return 200, json.dumps({"id": export_id, "status": "Created"}).encode("utf-8")
        if url.endswith("enqueue.json"):
            return 200, json.dumps({"id": export_id, "status": "Queued"}).encode("utf-8")
        if url.endswith("status.json"):
            return 200, json.dumps({"id": export_id, "status": "Completed"}).encode("utf-8")
        if url.endswith("file.json"):
            body = self.activities_csv if "/activities/" in url else self.leads_csv
            return 200, body
        raise AssertionError(f"unexpected transport call: {url}")


def _failed_job(method: str, url: str, body: bytes | None) -> tuple[int, bytes] | None:
    if url.endswith("status.json"):
        return 200, b'{"id": 9001, "status": "Failed", "error": "source unavailable"}'
    return None


def _stalled_job(method: str, url: str, body: bytes | None) -> tuple[int, bytes] | None:
    if url.endswith("status.json"):
        return 200, b'{"id": 9001, "status": "Processing"}'
    return None


def _expired_credentials(method: str, url: str, body: bytes | None) -> tuple[int, bytes] | None:
    if url.endswith("create.json"):
        return (
            401,
            b'{"errors": ["Access token is invalid or expired"], "requestId": "req-1"}',
        )
    return None


def _malformed_status(method: str, url: str, body: bytes | None) -> tuple[int, bytes] | None:
    if url.endswith("status.json"):
        return 200, b"<html>bad gateway</html>"
    return None


def _plaintext_file_404(method: str, url: str, body: bytes | None) -> tuple[int, bytes] | None:
    if url.endswith("file.json"):
        return 404, b"Not Found"
    return None


def _sleep_recorder() -> tuple[Callable[[float], None], list[float]]:
    """A ``sleep=`` seam double that records every requested wait."""
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    return sleep, sleeps


def _connector(transport: _FakeTransport | None = None, **kwargs: Any) -> MarketoConnector:
    return MarketoConnector(
        BASE_URL,
        ACCESS_TOKEN,
        transport=transport if transport is not None else _FakeTransport(),
        **kwargs,
    )


def _rows_of(batches: Iterator[pa.RecordBatch]) -> list[dict[str, Any]]:
    return [row for batch in batches for row in batch.to_pylist()]


def _batches_of(batches: Iterator[pa.RecordBatch]) -> list[pa.RecordBatch]:
    return list(batches)


def _summarize(batches: list[pa.RecordBatch]) -> list[tuple[int, list[dict[str, Any]]]]:
    return [(batch.num_rows, batch.to_pylist()) for batch in batches]


def _create_filters(fake: _FakeTransport, resource: str, field: str) -> list[dict[str, str]]:
    """The parsed DateRange filters of every create.json call for one resource."""
    filters: list[dict[str, str]] = []
    for _, url, _, body in fake.calls:
        if url.endswith("create.json") and f"/{resource}/" in url:
            assert body is not None
            document: Any = json.loads(body)
            filters.append(document["filter"][field])
    return filters


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("BALT_MARKETO_BASE_URL", "BALT_MARKETO_ACCESS_TOKEN"):
        monkeypatch.delenv(name, raising=False)


# --- configuration and stream lookup (1.2) ------------------------------------


def test_settings_load_directly_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MARKETO_BASE_URL", "https://env.munchkin.mktorest.com")
    monkeypatch.setenv("BALT_MARKETO_ACCESS_TOKEN", "env-token")
    settings = MarketoSettings()
    assert settings.base_url == "https://env.munchkin.mktorest.com"
    assert settings.access_token == "env-token"
    base_description = MarketoSettings.model_fields["base_url"].description or ""
    token_description = MarketoSettings.model_fields["access_token"].description or ""
    assert "BALT_MARKETO_BASE_URL" in base_description
    assert "BALT_MARKETO_ACCESS_TOKEN" in token_description


def test_env_config_used_when_constructor_omits_them(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MARKETO_BASE_URL", "https://env.munchkin.mktorest.com")
    monkeypatch.setenv("BALT_MARKETO_ACCESS_TOKEN", "env-token")
    fake = _FakeTransport()
    MarketoConnector(transport=fake).extract("activities", WINDOW)
    _, url, headers, _ = fake.calls[0]
    assert url.startswith("https://env.munchkin.mktorest.com/bulk/v1/activities/export/")
    assert headers["Authorization"] == "Bearer env-token"


def test_constructor_config_overrides_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALT_MARKETO_BASE_URL", "https://env.munchkin.mktorest.com")
    monkeypatch.setenv("BALT_MARKETO_ACCESS_TOKEN", "env-token")
    fake = _FakeTransport()
    _connector(fake).extract("activities", WINDOW)
    _, url, headers, _ = fake.calls[0]
    assert url.startswith(f"{BASE_URL}/bulk/v1/activities/export/")
    assert headers["Authorization"] == f"Bearer {ACCESS_TOKEN}"


@pytest.mark.parametrize(
    ("base_url", "access_token", "needle"),
    [
        (None, None, "BALT_MARKETO_BASE_URL"),
        (BASE_URL, None, "BALT_MARKETO_ACCESS_TOKEN"),
        (None, ACCESS_TOKEN, "BALT_MARKETO_BASE_URL"),
    ],
)
def test_missing_configuration_names_environment_variable(
    base_url: str | None, access_token: str | None, needle: str
) -> None:
    fake = _FakeTransport()
    connector = MarketoConnector(base_url, access_token, transport=fake)
    with pytest.raises(ValueError, match=needle):
        _batches_of(connector.extract("activities", WINDOW))
    assert fake.calls == []  # failed before any request


def test_unsupported_date_field_names_supported_values() -> None:
    with pytest.raises(ValueError) as excinfo:
        MarketoConnector(date_field="status")
    message = str(excinfo.value)
    assert "status" in message
    assert "updatedAt" in message and "createdAt" in message


def test_unknown_stream_lists_declared_streams() -> None:
    with pytest.raises(KeyError) as excinfo:
        _connector().extract("nope", WINDOW)
    message = str(excinfo.value)
    assert "activities" in message and "leads" in message


def test_streams_returns_declared_specs_without_config_or_requests() -> None:
    fake = _FakeTransport()
    assert _connector(fake).streams() == (ACTIVITIES_SPEC, LEADS_SPEC)
    assert fake.calls == []


# --- package scaffold verification (1.1) -------------------------------------


def test_stream_spec_rejects_non_utc_timestamps() -> None:
    with pytest.raises(ValueError, match="tz='UTC'"):
        StreamSpec(name="bad", schema=pa.schema([pa.field("ts", pa.timestamp("us"))]))


def test_stream_spec_merge_requires_non_empty_primary_key() -> None:
    with pytest.raises(ValueError, match="non-empty primary_key"):
        StreamSpec(
            name="bad",
            schema=pa.schema([pa.field("id", pa.string())]),
            write_mode="merge",
        )


def test_declared_specs_carry_partition_and_primary_key() -> None:
    activities, leads = _connector().streams()
    assert (activities.primary_key, leads.primary_key) == (("marketoGUID",), ("id",))
    for spec in (activities, leads):
        assert spec.write_mode == "overwrite_partition"
        assert spec.partition_by == ("event_date",)
        assert spec.schema.get_field_index("event_date") >= 0


# --- job lifecycle (2.1) ------------------------------------------------------


def test_lifecycle_call_order_create_enqueue_status_file() -> None:
    fake = _FakeTransport()
    _rows_of(_connector(fake).extract("activities", WINDOW))
    steps = [
        (method, url.rsplit("/", 1)[-1])
        for method, url, _, _ in fake.calls
    ]
    assert steps == [
        ("POST", "create.json"),
        ("POST", "enqueue.json"),
        ("GET", "status.json"),
        ("GET", "file.json"),
    ]
    assert all("/activities/" in url for _, url, _, _ in fake.calls)
    assert fake.calls[0][2]["Authorization"] == f"Bearer {ACCESS_TOKEN}"


def test_lifecycle_runs_per_stream_with_leads_filter() -> None:
    fake = _FakeTransport()
    _rows_of(_connector(fake).extract("leads", WINDOW))
    assert [url.rsplit("/", 1)[-1] for _, url, _, _ in fake.calls] == [
        "create.json",
        "enqueue.json",
        "status.json",
        "file.json",
    ]
    assert all("/leads/" in url for _, url, _, _ in fake.calls)


def test_no_sleep_when_job_completes_immediately() -> None:
    sleep, sleeps = _sleep_recorder()
    _rows_of(_connector(sleep=sleep).extract("activities", WINDOW))
    assert sleeps == []


def test_failed_job_raises_with_zero_batches() -> None:
    fake = _FakeTransport(handler=_failed_job)
    emitted: list[dict[str, Any]] = []
    with pytest.raises(MarketoApiError) as excinfo:
        emitted.extend(_rows_of(_connector(fake).extract("activities", WINDOW)))
    assert "9001" in str(excinfo.value)
    assert "Failed" in str(excinfo.value)
    assert emitted == []
    assert not any(url.endswith("file.json") for _, url, _, _ in fake.calls)


def test_job_timeout_raises_naming_export_job() -> None:
    sleep, sleeps = _sleep_recorder()
    fake = _FakeTransport(handler=_stalled_job)
    connector = _connector(
        fake,
        sleep=sleep,
        poll_interval_seconds=60.0,
        job_timeout_seconds=120.0,
    )
    emitted: list[dict[str, Any]] = []
    with pytest.raises(MarketoApiError) as excinfo:
        emitted.extend(_rows_of(connector.extract("activities", WINDOW)))
    assert "9001" in str(excinfo.value)
    assert emitted == []
    assert sleeps == [60.0, 60.0]
    assert not any(url.endswith("file.json") for _, url, _, _ in fake.calls)


# --- window binding and sub-window splitting (2.2) -----------------------------


def test_create_filter_bounds_are_window_derived_second_precision() -> None:
    fake = _FakeTransport()
    window = ExtractWindow(
        start=datetime(2026, 1, 1, 0, 0, 0, 500_000, tzinfo=UTC),
        end=datetime(2026, 1, 1, 1, 0, 0, 250_000, tzinfo=UTC),
    )
    _connector(fake).extract("activities", window)
    filters = _create_filters(fake, "activities", "createdAt")
    # start floored, end ceiled to whole seconds, ISO-8601 without milliseconds.
    assert filters == [{"startAt": "2026-01-01T00:00:00Z", "endAt": "2026-01-01T01:00:01Z"}]
    assert all(
        "." not in bound
        for parsed in filters
        for bound in (parsed["startAt"], parsed["endAt"])
    )
    _, url, _, body = fake.calls[0]
    assert body is not None
    document: Any = json.loads(body)
    assert "fields" not in document  # activity columns are the documented defaults


def test_leads_create_carries_fields_and_updated_at_filter() -> None:
    fake = _FakeTransport()
    _connector(fake).extract("leads", WINDOW)
    _, url, _, body = fake.calls[0]
    assert body is not None
    document: Any = json.loads(body)
    assert document["fields"] == [
        "id",
        "email",
        "firstName",
        "lastName",
        "createdAt",
        "updatedAt",
    ]
    assert document["filter"] == {
        "updatedAt": {"startAt": "2026-01-01T00:00:00Z", "endAt": "2026-01-01T01:00:00Z"}
    }


def test_leads_createdat_date_field_selects_and_orders_by_createdat() -> None:
    fake = _FakeTransport()
    rows = _rows_of(_connector(fake, date_field="createdAt").extract("leads", WINDOW))
    assert _create_filters(fake, "leads", "createdAt") == [
        {"startAt": "2026-01-01T00:00:00Z", "endAt": "2026-01-01T01:00:00Z"}
    ]
    # 201 has updatedAt in the window but createdAt outside it (and vice versa
    # for 202), so the allowlisted date field fully decides membership/order.
    assert [row["id"] for row in rows] == [204, 202]


def test_boundary_records_kept_at_start_and_dropped_at_end() -> None:
    fake = _FakeTransport()
    connector = _connector(fake)
    activity_rows = _rows_of(connector.extract("activities", WINDOW))
    lead_rows = _rows_of(connector.extract("leads", WINDOW))
    guids = {row["marketoGUID"] for row in activity_rows}
    assert "guid-start" in guids  # == start: emitted
    assert "guid-pre" not in guids  # before start: dropped
    assert "guid-end" not in guids  # == end: dropped
    assert {row["id"] for row in lead_rows} == {201, 204}  # 202 == end, 203 before


def test_wide_window_splits_into_bounded_subwindow_jobs() -> None:
    fake = _FakeTransport(activities_csv=WIDE_ACTIVITIES_CSV)
    window = ExtractWindow(
        start=datetime(2026, 1, 1, tzinfo=UTC),
        end=datetime(2026, 3, 7, tzinfo=UTC),
        partition_column="event_date",
    )
    connector = _connector(fake)
    rows = _rows_of(connector.extract("activities", window))
    lead_rows = _rows_of(connector.extract("leads", window))
    filters = _create_filters(fake, "activities", "createdAt")
    # 65 days -> three gap-free sub-windows of at most 31 days each.
    assert len(filters) == 3
    spans = [
        datetime.fromisoformat(parsed["endAt"]) - datetime.fromisoformat(parsed["startAt"])
        for parsed in filters
    ]
    assert all(span <= timedelta(days=31) for span in spans)
    assert filters[0]["startAt"] == "2026-01-01T00:00:00Z"
    assert filters[-1]["endAt"] == "2026-03-07T00:00:00Z"
    assert [parsed["endAt"] for parsed in filters[:-1]] == [
        parsed["startAt"] for parsed in filters[1:]
    ]
    # One job in flight: each job runs to file download before the next create.
    assert [url.rsplit("/", 1)[-1] for _, url, _, _ in fake.calls] == [
        "create.json",
        "enqueue.json",
        "status.json",
        "file.json",
    ] * 6
    # Every job returns the same file: the boundary record comes back from two
    # sub-windows yet is emitted exactly once, and nothing is triplicated.
    assert [row["marketoGUID"] for row in rows] == ["guid-start", "guid-split"]
    # Leads split the same way: three sub-window jobs, deduped to one row each
    # and ordered by updatedAt (201 00:15, 204 00:50, 202 01:00).
    assert len(_create_filters(fake, "leads", "updatedAt")) == 3
    assert [row["id"] for row in lead_rows] == [201, 204, 202]


def test_historical_window_is_independent_of_current_time() -> None:
    # WINDOW lies in the past relative to today; bounds derive only from the
    # window and the over-selecting fake file cannot leak records outside it.
    fake = _FakeTransport()
    connector = _connector(fake)
    activity_rows = _rows_of(connector.extract("activities", WINDOW))
    lead_rows = _rows_of(connector.extract("leads", WINDOW))
    assert {row["marketoGUID"] for row in activity_rows} == {
        "guid-start",
        "guid-a30",
        "guid-b30",
        "guid-45",
    }
    assert {row["id"] for row in lead_rows} == {201, 204}
    expected = [{"startAt": "2026-01-01T00:00:00Z", "endAt": "2026-01-01T01:00:00Z"}]
    assert _create_filters(fake, "activities", "createdAt") == expected
    assert _create_filters(fake, "leads", "updatedAt") == expected


# --- CSV parse, projection, deterministic emission (2.3) -----------------------


def test_extra_file_column_leaves_stream_unchanged() -> None:
    fake = _FakeTransport(
        activities_csv=_csv(ACTIVITIES_HEADER + ",customField", [f"{row},x" for row in _ACTIVITY_ROWS])
    )
    batches = _batches_of(_connector(fake).extract("activities", WINDOW))
    assert batches
    for batch in batches:
        assert batch.schema.equals(ACTIVITIES_SPEC.schema, check_metadata=False)
    rows = [row for batch in batches for row in batch.to_pylist()]
    assert "customField" not in rows[0]


def test_declared_column_missing_from_header_raises_zero_batches() -> None:
    header = "marketoGUID,leadId,activityDate,campaignId,primaryAttributeValueId,primaryAttributeValue,attributes"
    fake = _FakeTransport(
        activities_csv=_csv(header, ["guid-x,101,2026-01-01T00:30:00Z,,302,Value,null"])
    )
    emitted: list[dict[str, Any]] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_rows_of(_connector(fake).extract("activities", WINDOW)))
    message = str(excinfo.value)
    assert "activities" in message and "activityTypeId" in message
    assert emitted == []


def test_leads_declared_column_missing_from_header_raises_zero_batches() -> None:
    header = "id,email,firstName,lastName,createdAt"
    fake = _FakeTransport(leads_csv=_csv(header, ["201,lead0@example.com,Lead,Zero,2025-12-30T10:00:00Z"]))
    emitted: list[dict[str, Any]] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_rows_of(_connector(fake).extract("leads", WINDOW)))
    message = str(excinfo.value)
    assert "leads" in message and "updatedAt" in message
    assert emitted == []


@pytest.mark.parametrize(
    ("csv_bytes", "needle"),
    [
        # leadId is int64 in the declared schema: not-a-number cannot parse.
        (
            _csv(ACTIVITIES_HEADER, ["guid-x,not-a-number,2026-01-01T00:30:00Z,1,,302,V,null"]),
            "failed to parse as CSV",
        ),
        (b"\xff\xfe\x00,garbage\n\xde\xad", "not valid UTF-8"),
    ],
)
def test_malformed_file_raises_before_any_batch(csv_bytes: bytes, needle: str) -> None:
    fake = _FakeTransport(activities_csv=csv_bytes)
    emitted: list[dict[str, Any]] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_rows_of(_connector(fake).extract("activities", WINDOW)))
    assert needle in str(excinfo.value)
    assert emitted == []


def test_literal_null_becomes_null_and_quoted_null_stays_string() -> None:
    rows = _rows_of(_connector().extract("activities", WINDOW))
    by_guid = {row["marketoGUID"]: row for row in rows}
    assert by_guid["guid-45"]["primaryAttributeValue"] is None
    assert by_guid["guid-45"]["campaignId"] is None
    assert by_guid["guid-45"]["attributes"] is None
    assert by_guid["guid-b30"]["primaryAttributeValue"] == "null"
    assert by_guid["guid-b30"]["attributes"] == '{"email":"mid@example.com"}'


def test_deterministic_ordering_by_date_field_then_primary_key() -> None:
    connector = _connector()
    activity_rows = _rows_of(connector.extract("activities", WINDOW))
    # activityDate ascending; marketoGUID breaks the 00:30 tie — despite the
    # shuffled file order.
    assert [row["marketoGUID"] for row in activity_rows] == [
        "guid-start",
        "guid-a30",
        "guid-b30",
        "guid-45",
    ]
    lead_rows = _rows_of(connector.extract("leads", WINDOW))
    assert [row["id"] for row in lead_rows] == [201, 204]


def test_timestamp_and_event_date_round_trip() -> None:
    rows = _rows_of(_connector().extract("activities", WINDOW))
    row = next(candidate for candidate in rows if candidate["marketoGUID"] == "guid-start")
    assert row["activityDate"] == datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    assert row["event_date"] == date(2026, 1, 1)
    assert isinstance(row["marketoGUID"], str)
    assert isinstance(row["leadId"], int)


def test_batches_are_capped_at_batch_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(connector_module, "_BATCH_ROWS", 2)
    batches = _batches_of(_connector().extract("activities", WINDOW))
    assert [batch.num_rows for batch in batches] == [2, 2]
    for batch in batches:
        assert batch.schema.equals(ACTIVITIES_SPEC.schema, check_metadata=False)


# --- the five mandated cases (AGENTS.md "Required Tests & Verification") -------


def test_1_populated_window_matches_spec() -> None:
    """Case 1 — populated window matching spec.schema."""
    counts = assert_connector_contract(_connector(), WINDOW)
    assert counts == {"activities": 4, "leads": 2}


def test_2_empty_window_yields_valid_zero_row_stream() -> None:
    """Case 2 — a zero-row window yields a valid stream with spec.schema."""
    header_only = _FakeTransport(
        activities_csv=_csv(ACTIVITIES_HEADER, []), leads_csv=_csv(LEADS_HEADER, [])
    )
    counts = assert_connector_contract(_connector(header_only), WINDOW)
    assert counts == {"activities": 0, "leads": 0}
    assert _batches_of(_connector(header_only).extract("activities", WINDOW)) == []
    # A zero-byte file is a zero-row result too, never schema drift.
    zero_bytes = _FakeTransport(activities_csv=b"", leads_csv=b"")
    counts = assert_connector_contract(_connector(zero_bytes), WINDOW)
    assert counts == {"activities": 0, "leads": 0}


def test_3_idempotent_rerun_emits_identical_batches() -> None:
    """Case 3 — rerunning the exact same ExtractWindow yields identical batches."""
    connector = _connector()
    first_activities = _summarize(_batches_of(connector.extract("activities", WINDOW)))
    first_leads = _summarize(_batches_of(connector.extract("leads", WINDOW)))
    second_activities = _summarize(_batches_of(connector.extract("activities", WINDOW)))
    second_leads = _summarize(_batches_of(connector.extract("leads", WINDOW)))
    assert first_activities == second_activities
    assert first_leads == second_leads
    assert first_activities[0][1][0]["marketoGUID"] == "guid-start"


@pytest.mark.parametrize(
    ("handler", "error", "needle"),
    [
        (_expired_credentials, MarketoApiError, "Access token is invalid or expired"),
        (_failed_job, MarketoApiError, "9001"),
        (_malformed_status, ValueError, "malformed JSON payload"),
        (_plaintext_file_404, MarketoApiError, "HTTP 404"),
    ],
)
def test_4_error_handling_raises_with_zero_batches(
    handler: Handler, error: type[Exception], needle: str
) -> None:
    """Case 4 — rejected credentials, failed jobs, and malformed payloads emit nothing."""
    fake = _FakeTransport(handler=handler)
    emitted: list[dict[str, Any]] = []
    with pytest.raises(error) as excinfo:
        emitted.extend(_rows_of(_connector(fake).extract("activities", WINDOW)))
    assert needle in str(excinfo.value)
    assert emitted == []


def test_5_schema_drift_both_directions() -> None:
    """Case 5 — added source column leaves the stream unchanged; a declared
    column missing from the source raises with zero batches (never NULL-filled)."""
    # Added column: extraction succeeds and the stream schema is unchanged.
    extended = _FakeTransport(
        activities_csv=_csv(
            ACTIVITIES_HEADER + ",customField",
            [f"{row},extra" for row in _ACTIVITY_ROWS],
        )
    )
    counts = assert_connector_contract(_connector(extended), WINDOW)
    assert counts == {"activities": 4, "leads": 2}
    # Declared column missing: raises naming stream and column, zero batches.
    drifted = _FakeTransport(
        activities_csv=_csv(
            "marketoGUID,leadId,activityDate,campaignId,primaryAttributeValueId,"
            "primaryAttributeValue,attributes",
            ["guid-x,101,2026-01-01T00:30:00Z,,302,Value,null"],
        )
    )
    emitted: list[dict[str, Any]] = []
    with pytest.raises(ValueError) as excinfo:
        emitted.extend(_rows_of(_connector(drifted).extract("activities", WINDOW)))
    message = str(excinfo.value)
    assert "activities" in message and "activityTypeId" in message
    assert emitted == []
