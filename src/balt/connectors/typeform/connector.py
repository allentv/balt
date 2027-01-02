"""Typeform source connector: window-bounded form responses from the Responses API.

Fetches responses with ``GET https://api.typeform.com/forms/{form_id}/responses``
(parameters ``since``, ``until``, ``page_size``, ``sort``, ``response_type``,
and ``after``), following ``after=<token of the last received response>``
cursors until a page returns fewer than ``page_size`` items. Requests
authenticate with ``Authorization: Bearer <token>``; the token comes from the
constructor's ``token`` argument or the ``BALT_TYPEFORM_TOKEN`` environment
variable and is never hardcoded.

HTTP uses the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam, so core stays pyarrow-only and tests never
touch the network. Projection and schema-drift rules follow the house
pattern: only declared fields are parsed, undeclared response fields
(``metadata``, ``hidden``, ``calculated``, ``token``, ...) are dropped, and
a required declared field missing from a response raises before any batch is
emitted. Because Typeform's ``since``/``until`` are inclusive at both ends,
every response's parsed ``submitted_at`` is re-checked against the half-open
``[start, end)`` window: ``== start`` is kept, ``== end`` is dropped. All
pages are collected, deduplicated by ``response_id``, and emitted in
ascending (``submitted_at``, ``response_id``) order in batches of 10,000 for
deterministic reruns. Typeform warns that responses submitted within roughly
the last 30 minutes may not be returned yet.
"""

import json
import logging
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.typeform.schemas import responses_stream_spec
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "TypeformApiError",
    "TypeformConnector",
    "TypeformSettings",
    "TypeformStream",
    "Transport",
]

_TOKEN_ENV = "BALT_TYPEFORM_TOKEN"
_ENDPOINT = "https://api.typeform.com/forms"
_PAGE_SIZE = 1000
# Mirrors _BATCH_ROWS in the postgres connector.
_BATCH_ROWS = 10_000
# Fields every response must carry; landed_at is sparse (NULL when absent).
_REQUIRED_FIELDS = ("response_id", "submitted_at", "answers")
_MISSING_TOKEN = f"no Typeform token: pass token=... to the constructor or set {_TOKEN_ENV}"


class TypeformSettings(BaseSettings):
    """Environment configuration for the Typeform connector, loaded from ``BALT_TYPEFORM_*``.

    ``TypeformSettings()`` reads the environment directly with no other
    arguments; the field description names its exact variable so IDEs surface
    the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_TYPEFORM_")

    token: str = Field(
        description=(
            "Typeform personal access token or OAuth token sent as "
            f"'Authorization: Bearer <token>' on every request "
            f"(environment variable: {_TOKEN_ENV})."
        ),
    )


#: One synchronous HTTP call: ``(url, headers) -> (status, body)``.
Transport = Callable[[str, Mapping[str, str]], tuple[int, str]]


class TypeformApiError(Exception):
    """An HTTP-level rejection from the Typeform Responses API, carrying status and message."""


@dataclass(frozen=True, slots=True)
class TypeformStream:
    """Binds a declared stream schema to a Typeform form id."""

    spec: StreamSpec
    form_id: str


class TypeformConnector:
    """Extract window-bounded response streams from Typeform forms.

    Each stream is one entry of ``forms={"<stream-name>": "<form-id>"}``;
    stream names double as dataset names, so callers choose readable ones.
    The token comes from the constructor, falling back to the
    ``BALT_TYPEFORM_TOKEN`` environment variable.
    """

    name = "typeform"

    def __init__(
        self,
        forms: Mapping[str, str],
        *,
        token: str | None = None,
        transport: Transport | None = None,
    ) -> None:
        self._token = token
        self._transport = transport
        self._bindings = {
            stream_name: TypeformStream(
                spec=responses_stream_spec(stream_name), form_id=form_id
            )
            for stream_name, form_id in forms.items()
        }

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(definition.spec for definition in self._bindings.values())

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        # An explicit constructor argument (including empty string) wins over
        # the environment; a missing value names the variable either way.
        token = self._token if self._token is not None else _environment_token()
        if not token:
            raise ValueError(_MISSING_TOKEN)
        transport = self._transport if self._transport is not None else _urllib_transport
        # Fetch every page, then dedupe, filter, and order — errors on any page
        # or on the payload shape raise before a single batch is constructed.
        items = _fetch_responses(transport, token, definition, window)
        rows = _project(items, definition, window)
        return iter(_batches(rows, definition.spec.schema))

    def _resolve(self, stream: str) -> TypeformStream:
        try:
            return self._bindings[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._bindings)}"
            ) from None


def _urllib_transport(url: str, headers: Mapping[str, str]) -> tuple[int, str]:
    """Default transport: one stdlib GET returning ``(status, body)``."""
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def _environment_token() -> str:
    """Load the token via ``TypeformSettings``, translating pydantic's error."""
    try:
        return TypeformSettings().token
    except ValidationError as exc:
        raise ValueError(_MISSING_TOKEN) from exc


def _request_url(form_id: str, window: ExtractWindow, cursor: str | None) -> str:
    params = {
        "since": _bound(window.start, up=False),
        "until": _bound(window.end, up=True),
        "page_size": str(_PAGE_SIZE),
        "sort": "submitted_at,asc",
        "response_type": "completed",
    }
    if cursor:
        params["after"] = cursor
    quoted = urllib.parse.quote(form_id, safe="")
    return f"{_ENDPOINT}/{quoted}/responses?{urllib.parse.urlencode(params)}"


def _bound(moment: datetime, *, up: bool) -> str:
    """Format a window bound as an inclusive ``YYYY-MM-DDTHH:MM:SS`` UTC second.

    ``up=False`` floors to the second; ``up=True`` ceils it — widening only,
    because both ``since`` and ``until`` are inclusive at the API.
    """
    utc = moment.astimezone(UTC)
    if up and utc.microsecond:
        utc += timedelta(seconds=1)
    return utc.replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%S")


def _fetch_responses(
    transport: Transport,
    token: str,
    definition: TypeformStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Fetch every page of ``responses`` for the window, following ``after`` cursors."""
    headers = {"Authorization": f"Bearer {token}"}
    items: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        url = _request_url(definition.form_id, window, cursor)
        try:
            status, body = transport(url, headers)
        except OSError as exc:
            raise ConnectionError(f"typeform responses request failed: {exc}") from exc
        payload = _payload(status, body, definition)
        page = payload.get("items")
        if not isinstance(page, list) or not all(isinstance(item, dict) for item in page):
            raise _malformed(definition, "expected 'items' to be a list of objects")
        items.extend(page)
        if len(page) < _PAGE_SIZE:
            return items  # a short page ends pagination
        last_token = page[-1].get("token")
        if not isinstance(last_token, str) or not last_token:
            raise _malformed(definition, "expected the last item of a full page to carry 'token'")
        cursor = last_token


def _payload(status: int, body: str, definition: TypeformStream) -> dict[str, Any]:
    if status in (401, 403):
        raise PermissionError(
            f"typeform authentication failed: HTTP {status} for form "
            f"{definition.form_id!r}: {_api_message(body)}; check {_TOKEN_ENV}"
        )
    if status == 404:
        raise TypeformApiError(
            f"typeform responses request failed for form {definition.form_id!r}: "
            f"HTTP 404: {_api_message(body)}"
        )
    if status == 429:
        raise TypeformApiError(
            f"typeform rate limit exceeded (HTTP 429) for form "
            f"{definition.form_id!r}: {_api_message(body)}"
        )
    if not 200 <= status < 300:
        raise TypeformApiError(
            f"typeform responses request failed: HTTP {status}: {_api_message(body)}"
        )
    try:
        parsed = json.loads(body)
    except ValueError as exc:
        raise _malformed(definition, f"invalid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise _malformed(definition, f"expected a JSON object, got {type(parsed).__name__}")
    return parsed


def _api_message(body: str) -> str:
    """Best-effort error text: the JSON body's message, else a snippet of the raw body."""
    try:
        parsed = json.loads(body)
    except ValueError:
        parsed = None
    if isinstance(parsed, dict):
        for key in ("message", "msg", "error"):
            value = parsed.get(key)
            if isinstance(value, str) and value:
                return value
    return " ".join(body.split())[:200] or "empty body"


def _malformed(definition: TypeformStream, detail: str) -> ValueError:
    return ValueError(
        f"typeform responses for form {definition.form_id!r} "
        f"returned a malformed payload: {detail}"
    )


def _project(
    items: list[dict[str, Any]], definition: TypeformStream, window: ExtractWindow
) -> list[dict[str, Any]]:
    """Project declared columns, filter to ``[start, end)``, dedupe, and order ascending."""
    spec = definition.spec
    rows: dict[str, dict[str, Any]] = {}
    for item in items:
        for field in _REQUIRED_FIELDS:
            if field not in item:
                raise ValueError(
                    f"stream {spec.name!r}: Typeform response is missing the declared "
                    f"field {field!r}"
                )
        submitted = _parse_timestamp(item["submitted_at"], spec.name, "submitted_at")
        if not (window.start <= submitted < window.end):
            continue  # half-open [start, end): keep submitted_at == start, drop == end
        response_id = item["response_id"]
        if not isinstance(response_id, str):
            raise ValueError(
                f"stream {spec.name!r}: field 'response_id' expected a string, "
                f"got {type(response_id).__name__}"
            )
        landed_raw = item.get("landed_at")
        landed = (
            None
            if landed_raw is None
            else _parse_timestamp(landed_raw, spec.name, "landed_at")
        )
        row: dict[str, Any] = {
            "response_id": response_id,
            "submitted_at": submitted,
            "landed_at": landed,
            "answers_json": json.dumps(item["answers"], sort_keys=True, separators=(",", ":")),
            "event_date": submitted.date(),
        }
        rows.setdefault(response_id, row)  # dedupe across page boundaries: first wins
    return sorted(rows.values(), key=lambda row: (row["submitted_at"], row["response_id"]))


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected an ISO 8601 timestamp, "
            f"got {type(value).__name__}"
        )
    text = value.strip()
    if text[-1:] in ("Z", "z"):
        text = text[:-1] + "+00:00"
    text = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has an unparseable timestamp {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _batches(rows: list[dict[str, Any]], schema: pa.Schema) -> list[pa.RecordBatch]:
    return [
        pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=schema)
        for offset in range(0, len(rows), _BATCH_ROWS)
    ]
