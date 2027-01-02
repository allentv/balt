"""Marketo source connector: window-bounded Bulk Extract streams.

Marketo exposes activity and lead history only through the asynchronous Bulk
Extract APIs, so ``extract()`` drives the documented four-step job lifecycle
per window segment — ``POST .../export/create.json`` (never skipped),
``POST .../export/{exportId}/enqueue.json`` (a ``Created`` job never runs
without it), ``GET .../status.json`` polled every 60 seconds (the documented
status-update cadence) until ``Completed``, then ``GET .../file.json``
downloaded into memory — and parses the resulting CSV natively with pyarrow.

Window semantics derive solely from the ``ExtractWindow`` (never the wall
clock): the server-side ``DateRange`` filter is built from the window start
floored and end ceiled to whole seconds (ISO-8601 without milliseconds, the
documented literal precision), so the API can only over-select, and every
parsed record timestamp is re-checked client-side against the exact half-open
``[start, end)`` interval. Because one job's date-range filter covers 31 days
or fewer, a wider window is split into gap-free sequential sub-window jobs
(one in flight, keeping the connector inside the 10-job queue / 2-processing
limits); records returned by more than one sub-window are deduplicated by the
stream's primary key before the exact window filter. Jobs are always created
and enqueued per sub-window, and a ``Failed`` or timed-out job raises naming
the export job with zero batches emitted.

CSV handling is spec-driven: the file header is validated against the
declared columns first (a declared column missing raises naming the stream
and column before any batch; undeclared file columns are dropped), Marketo's
literal ``null`` becomes NULL while a quoted ``"null"`` stays a string, and
rows are sorted by ``(window date field, primary key)`` ascending so reruns
of an unchanged window emit identical batches of 10,000 rows.

Configuration comes from the constructor's ``base_url``/``access_token``
falling back to ``BALT_MARKETO_BASE_URL`` and ``BALT_MARKETO_ACCESS_TOKEN``
via the ``pydantic-settings`` class ``MarketoSettings``; the OAuth
client-credentials token exchange at the identity endpoint happens outside
the connector. HTTP is the standard library (``urllib.request``) behind an
injectable ``transport=`` seam, and polling waits go through an injectable
``sleep=`` seam, so tests run instantly with no network.
"""

import csv
import io
import json
import logging
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.marketo.schemas import (
    ACTIVITIES_SPEC,
    ACTIVITY_FIELDS,
    LEAD_FIELDS,
    LEADS_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "MarketoApiError",
    "MarketoConnector",
    "MarketoSettings",
    "Transport",
]

_BASE_URL_ENV = "BALT_MARKETO_BASE_URL"
_ACCESS_TOKEN_ENV = "BALT_MARKETO_ACCESS_TOKEN"
_ENV_VARS = {"base_url": _BASE_URL_ENV, "access_token": _ACCESS_TOKEN_ENV}

# Job status updates at most once every 60 seconds, so polling more often
# gains nothing (design.md Decision 5).
_POLL_INTERVAL_SECONDS = 60.0
# A job that has not completed within this window raises naming the export id;
# the orchestrator's task timeout is the outer backstop.
_JOB_TIMEOUT_SECONDS = 3600.0
_REQUEST_TIMEOUT_SECONDS = 30
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
# One export job's DateRange filter covers 31 days or fewer.
_MAX_RANGE = timedelta(days=31)
# The allowed leads date filters; updatedAt is the usual incremental key and
# createdAt the documented fallback for subscriptions without updatedAt support.
_DATE_FIELDS = ("updatedAt", "createdAt")

Transport = Callable[[str, str, Mapping[str, str], bytes | None], tuple[int, bytes]]
"""One synchronous HTTP call: ``(method, url, headers, body) -> (status, body_bytes)``."""

_BY_NAME: dict[str, StreamSpec] = {"activities": ACTIVITIES_SPEC, "leads": LEADS_SPEC}
_SOURCE_FIELDS: dict[str, tuple[str, ...]] = {
    "activities": ACTIVITY_FIELDS,
    "leads": LEAD_FIELDS,
}


class MarketoSettings(BaseSettings):
    """Environment configuration for the Marketo connector.

    Loadable via ``MarketoSettings()`` directly from the environment; every
    field description names its ``BALT_MARKETO_*`` variable so the class
    surfaces the exact variable in IDEs. Explicit ``MarketoConnector``
    constructor arguments take precedence over these environment values.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_MARKETO_")

    base_url: str = Field(
        min_length=1,
        description=(
            "Marketo instance identity host, e.g. "
            "https://munchkin-1000.mktorest.com "
            f"(environment variable: {_BASE_URL_ENV})."
        ),
    )
    access_token: str = Field(
        min_length=1,
        description=(
            "OAuth 2.0 access token minted outside the connector via the "
            "/identity/oauth/token client-credentials grant, sent as "
            f"'Authorization: Bearer <token>' on every request "
            f"(environment variable: {_ACCESS_TOKEN_ENV})."
        ),
    )


class MarketoApiError(Exception):
    """A Marketo Bulk Extract failure: HTTP error body, ``Failed`` job, or stalled job.

    HTTP failures carry the reported ``errors`` (which hold the Marketo error
    code, e.g. ``1035`` or ``1029``) and ``requestId`` context; job failures
    name the export job id.
    """


class MarketoConnector:
    """Extract window-bounded ``activities`` and ``leads`` Bulk Extract streams.

    The stream set is fixed: ``streams()`` returns the declared specs without
    contacting the API. For ``leads``, ``date_field`` picks the window/filter
    date (``updatedAt`` by default, ``createdAt`` the allowlisted alternative);
    for ``activities`` the API requires ``filter.createdAt`` while records are
    windowed on ``activityDate``. ``transport=`` swaps the stdlib HTTP call
    and ``sleep=`` swaps the polling wait for test doubles; ``poll_interval_``
    and ``job_timeout_`` seconds tune the documented poll cadence and the
    stall limit.
    """

    name = "marketo"

    def __init__(
        self,
        base_url: str | None = None,
        access_token: str | None = None,
        *,
        date_field: str = "updatedAt",
        transport: Transport | None = None,
        sleep: Callable[[float], None] | None = None,
        poll_interval_seconds: float = _POLL_INTERVAL_SECONDS,
        job_timeout_seconds: float = _JOB_TIMEOUT_SECONDS,
    ) -> None:
        if date_field not in _DATE_FIELDS:
            raise ValueError(
                f"unsupported date_field {date_field!r}; supported date fields: "
                f"{sorted(_DATE_FIELDS)}"
            )
        self._base_url = base_url
        self._access_token = access_token
        self._date_field = date_field
        self._transport = transport
        self._sleep: Callable[[float], None] = sleep if sleep is not None else time.sleep
        self._poll_interval_seconds = poll_interval_seconds
        self._job_timeout_seconds = job_timeout_seconds

    def streams(self) -> tuple[StreamSpec, ...]:
        return (ACTIVITIES_SPEC, LEADS_SPEC)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        spec = self._resolve(stream)
        base_url, access_token = self._config()
        transport = self._transport if self._transport is not None else _stdlib_transport
        headers = {"Authorization": f"Bearer {access_token}", "Accept": "application/json"}
        # Window column (client-side filter + ordering) vs. server-side filter
        # field: activities are filtered server-side by createdAt (the API's
        # only DateRange) and windowed on activityDate; leads use date_field
        # for both.
        date_column = "activityDate" if spec.name == "activities" else self._date_field
        filter_field = "createdAt" if spec.name == "activities" else self._date_field
        endpoint = f"{base_url}/bulk/v1/{spec.name}/export"
        create_extra: dict[str, Any] = (
            {} if spec.name == "activities" else {"fields": list(_SOURCE_FIELDS[spec.name])}
        )
        # Phase 1: one job lifecycle per sub-window, sequentially — a failure
        # here raises before any batch exists and later jobs are never enqueued.
        files = [
            self._job_file(transport, headers, endpoint, filter_field, create_extra, start, end)
            for start, end in _split_window(window)
        ]
        # Phase 2: parse, validate, dedupe, filter, order — all failures raise
        # with zero batches emitted.
        table = _collect(spec, files, date_column, window)
        if table.num_rows == 0:
            return iter([])
        # Phase 3: deterministic batches with schema exactly spec.schema.
        return iter(table.to_batches(max_chunksize=_BATCH_ROWS))

    def _resolve(self, stream: str) -> StreamSpec:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; declared streams: {sorted(_BY_NAME)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments win over the environment: pydantic
        # gives init values precedence, and None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("base_url", self._base_url),
                ("access_token", self._access_token),
            )
            if value is not None
        }
        try:
            settings = MarketoSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.base_url.rstrip("/"), settings.access_token

    def _job_file(
        self,
        transport: Transport,
        headers: Mapping[str, str],
        endpoint: str,
        filter_field: str,
        create_extra: Mapping[str, Any],
        start: datetime,
        end: datetime,
    ) -> bytes:
        """Run create → enqueue → poll → download for one sub-window's export job."""
        create_url = f"{endpoint}/create.json"
        body: dict[str, Any] = {
            "filter": {
                filter_field: {"startAt": _format_instant(start), "endAt": _format_instant(end)}
            }
        }
        body.update(create_extra)
        payload = self._request(
            transport,
            "POST",
            create_url,
            _json_headers(headers),
            json.dumps(body).encode("utf-8"),
        )
        export_id = _export_id(payload, create_url)
        self._request(
            transport,
            "POST",
            f"{endpoint}/{export_id}/enqueue.json",
            _json_headers(headers),
            b"",
        )
        status_url = f"{endpoint}/{export_id}/status.json"
        elapsed = 0.0
        while True:
            payload = self._request(transport, "GET", status_url, headers, None)
            status, document = _job_status(payload, status_url, export_id)
            if status == "Completed":
                break
            if status == "Failed":
                detail = document.get("error") or document.get("message")
                message = f"Marketo export job {export_id} reported status 'Failed'"
                if isinstance(detail, str) and detail:
                    message += f": {detail}"
                raise MarketoApiError(message)
            if elapsed >= self._job_timeout_seconds:
                raise MarketoApiError(
                    f"Marketo export job {export_id} did not complete within "
                    f"{self._job_timeout_seconds:g} seconds (last status {status!r}); "
                    f"stalled export job at {status_url}"
                )
            self._sleep(self._poll_interval_seconds)
            elapsed += self._poll_interval_seconds
        return self._request(transport, "GET", f"{endpoint}/{export_id}/file.json", headers, None)

    def _request(
        self,
        transport: Transport,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | None,
    ) -> bytes:
        """One HTTP call through the transport seam; raise on any non-2xx status."""
        try:
            status, payload = transport(method, url, dict(headers), body)
        except urllib.error.URLError as exc:
            raise ConnectionError(f"Marketo {method} {url} failed: {exc}") from exc
        if not 200 <= status < 300:
            raise MarketoApiError(_error_message(method, url, status, payload))
        return payload


def _settings_error(exc: ValidationError) -> ValueError:
    """Re-name pydantic's field-level errors after the ``BALT_MARKETO_*`` variables."""
    missing = [
        str(error["loc"][0])
        for error in exc.errors()
        if error["type"] == "missing" and error["loc"]
    ]
    variables = [_ENV_VARS[field] for field in missing if field in _ENV_VARS]
    if not variables:
        return ValueError(f"invalid Marketo configuration: {exc}")
    if len(missing) == 1:
        override = f"pass {missing[0]}=... to the constructor or "
    else:
        override = "pass base_url=/access_token= to the constructor or "
    return ValueError(f"no Marketo configuration: {override}set {', '.join(variables)}")


def _json_headers(headers: Mapping[str, str]) -> dict[str, str]:
    return {**headers, "Content-Type": "application/json"}


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> tuple[int, bytes]:
    """Default transport: one stdlib call returning ``(status, body_bytes)``."""
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    try:
        with urllib.request.urlopen(request, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def _export_id(payload: bytes, url: str) -> Any:
    """The export job id from a ``create.json`` response."""
    document = _json_document(payload, f"Marketo create response from {url}")
    export_id = document.get("id")
    if export_id is None:
        raise ValueError(f"Marketo create response from {url} is missing the export job 'id'")
    return export_id


def _job_status(payload: bytes, url: str, export_id: Any) -> tuple[str, dict[str, Any]]:
    """The job state plus full status document from a ``status.json`` response."""
    document = _json_document(
        payload, f"Marketo export job {export_id} status response from {url}"
    )
    status = document.get("status")
    if not isinstance(status, str):
        raise ValueError(
            f"Marketo export job {export_id}: status response from {url} is missing "
            f"the string 'status' field"
        )
    return status, document


def _json_document(payload: bytes, context: str) -> dict[str, Any]:
    """Parse a response body as a JSON object, describing any parse failure."""
    try:
        document = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"{context}: malformed JSON payload ({exc})") from exc
    if not isinstance(document, dict):
        raise ValueError(
            f"{context}: expected a JSON object, got {type(document).__name__}"
        )
    return document


def _error_message(method: str, url: str, status: int, payload: bytes) -> str:
    """HTTP failure text including the reported error code/failure context."""
    message = f"Marketo {method} {url} failed with HTTP {status}"
    try:
        document = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        snippet = " ".join(payload.decode("utf-8", errors="replace").split())[:200]
        return f"{message}: {snippet}" if snippet else message
    if isinstance(document, dict):
        errors = document.get("errors")
        if isinstance(errors, list):
            details = "; ".join(str(item) for item in errors)
            if details:
                message += f": {details}"
        request_id = document.get("requestId")
        if isinstance(request_id, str) and request_id:
            message += f" (requestId {request_id})"
    return message


def _floor_second(moment: datetime) -> datetime:
    utc = moment.astimezone(UTC)
    return utc.replace(microsecond=0)


def _ceil_second(moment: datetime) -> datetime:
    floored = _floor_second(moment)
    return floored if floored == moment.astimezone(UTC) else floored + timedelta(seconds=1)


def _format_instant(moment: datetime) -> str:
    """ISO-8601 whole-second UTC instant without milliseconds (documented precision)."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _split_window(window: ExtractWindow) -> list[tuple[datetime, datetime]]:
    """Gap-free sequential sub-windows of at most 31 days covering ``[floor(start), ceil(end))``.

    The server-side range can only over-select: bounds are floored/ceiled to
    whole seconds, and the exact ``[start, end)`` filter is re-applied to
    every record later.
    """
    cursor = _floor_second(window.start)
    stop = _ceil_second(window.end)
    segments: list[tuple[datetime, datetime]] = []
    while cursor < stop:
        next_cursor = min(cursor + _MAX_RANGE, stop)
        segments.append((cursor, next_cursor))
        cursor = next_cursor
    return segments


def _collect(
    spec: StreamSpec,
    files: list[bytes],
    date_column: str,
    window: ExtractWindow,
) -> pa.Table:
    """Parse every sub-window export into ``spec.schema``, then dedupe, filter, and order.

    All work happens before the first batch exists, so a header drift or a
    malformed file raises with zero batches emitted.
    """
    source_columns = _SOURCE_FIELDS[spec.name]
    tables = [_read_export(spec, source_columns, date_column, raw) for raw in files]
    table = tables[0] if len(tables) == 1 else pa.concat_tables(tables)
    if len(tables) > 1:
        # Sub-window boundary inclusivity is unspecified, so a record can come
        # back from two jobs: first occurrence wins.
        table = _deduplicate(table, spec)
    start = pa.scalar(window.start.astimezone(UTC), type=pa.timestamp("us", tz="UTC"))
    end = pa.scalar(window.end.astimezone(UTC), type=pa.timestamp("us", tz="UTC"))
    # Half-open [start, end): the server range is only a coarse predicate. A
    # null timestamp can never satisfy the interval and drops out with the mask.
    within_start = pc.call_function("greater_equal", [table[date_column], start])
    within_end = pc.call_function("less", [table[date_column], end])
    table = table.filter(pc.call_function("and", [within_start, within_end]))
    if table.num_rows == 0:
        return table
    order = [(date_column, "ascending"), *((key, "ascending") for key in spec.primary_key)]
    return table.sort_by(order)


def _read_export(
    spec: StreamSpec,
    source_columns: tuple[str, ...],
    date_column: str,
    raw: bytes,
) -> pa.Table:
    """Parse one export file into ``spec.schema`` (header validated before any read)."""
    if not raw.strip():
        # A zero-byte file is a zero-row result, not schema drift.
        return pa.table(
            {name: pa.array([], spec.schema.field(name).type) for name in spec.schema.names},
            schema=spec.schema,
        )
    header = _header_names(spec, raw)
    missing = [column for column in source_columns if column not in header]
    if missing:
        raise ValueError(
            f"stream {spec.name!r}: declared column {missing[0]!r} is missing from the "
            f"Marketo export file header (dropped or renamed?)"
        )
    column_types = {column: spec.schema.field(column).type for column in source_columns}
    try:
        table = pacsv.read_csv(
            io.BytesIO(raw),
            convert_options=pacsv.ConvertOptions(
                column_types=column_types,
                include_columns=list(source_columns),
                # Marketo's literal null is a NULL; a quoted "null" stays a string.
                null_values=["", "null"],
                strings_can_be_null=True,
                quoted_strings_can_be_null=False,
            ),
        )
    except (pa.ArrowException, UnicodeDecodeError, csv.Error) as exc:
        raise ValueError(
            f"stream {spec.name!r}: Marketo export file failed to parse as CSV: {exc}"
        ) from exc
    table = table.append_column("event_date", pc.cast(table[date_column], pa.date32()))
    return table.select(spec.schema.names)


def _header_names(spec: StreamSpec, raw: bytes) -> list[str]:
    """The export file's column names from its first line (undeclared ones are dropped)."""
    first_line = raw.split(b"\n", 1)[0].rstrip()
    try:
        text = first_line.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(
            f"stream {spec.name!r}: Marketo export file is not valid UTF-8 CSV: {exc}"
        ) from exc
    try:
        return next(csv.reader([text]))
    except csv.Error as exc:
        raise ValueError(
            f"stream {spec.name!r}: Marketo export file header is malformed: {exc}"
        ) from exc


def _deduplicate(table: pa.Table, spec: StreamSpec) -> pa.Table:
    """Keep the first row per primary key so sub-window boundary records emit once."""
    keys = spec.primary_key
    if table.num_rows == 0 or not keys:
        return table
    if len(keys) == 1:
        values: list[Any] = table[keys[0]].to_pylist()
    else:
        values = list(zip(*(table[key].to_pylist() for key in keys), strict=True))
    seen: set[Any] = set()
    keep: list[int] = []
    for index, value in enumerate(values):
        if value not in seen:
            seen.add(value)
            keep.append(index)
    if len(keep) == table.num_rows:
        return table
    return table.take(keep)
