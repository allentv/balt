"""Slack source connector: window-bounded channel history from the Slack Web API.

Fetches top-level channel messages with ``GET
https://slack.com/api/conversations.history`` (parameters ``channel``,
``oldest``, ``latest``, ``inclusive=true``, ``limit``, and ``cursor``),
following ``response_metadata.next_cursor`` pagination until Slack reports no
further cursor. Requests authenticate with ``Authorization: Bearer <token>``;
the bot token comes from the constructor's ``token`` argument or the
``BALT_SLACK_BOT_TOKEN`` environment variable and is never hardcoded.

HTTP uses the standard library (``urllib.request``) behind an injectable
``transport=`` constructor seam, so core stays pyarrow-only and tests never
touch the network. Projection and schema-drift rules follow the
``stream-schema-projection`` capability: only declared fields are parsed,
undeclared response fields (``blocks``, ``attachments``, ...) are dropped, and
a required declared field missing from the response raises before any batch
is emitted. Because Slack's boundary flags are inclusive at both ends, every
message's parsed ``ts`` is re-checked against the half-open ``[start, end)``
window: ``ts == start`` is kept, ``ts == end`` is dropped. Pages arrive
newest-first, so rows are collected and emitted in ascending ``ts`` order in
batches of 10,000 for deterministic reruns.
"""

import json
import logging
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.slack.schemas import messages_stream_spec
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["SlackApiError", "SlackConnector", "SlackSettings", "SlackStream", "Transport"]

_TOKEN_ENV = "BALT_SLACK_BOT_TOKEN"
_ENDPOINT = "https://slack.com/api/conversations.history"
_PAGE_LIMIT = 200
_BATCH_ROWS = 10_000
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# Fields every message must carry; thread_ts/reply_count are sparse (NULL when absent).
_REQUIRED_FIELDS = ("ts", "user", "text", "type")
_MISSING_TOKEN = f"no Slack bot token: pass token=... to the constructor or set {_TOKEN_ENV}"


class SlackSettings(BaseSettings):
    """Environment configuration for the Slack connector, loaded from ``BALT_SLACK_*``.

    ``SlackSettings()`` reads the environment directly with no other
    arguments; each field's description names its exact variable so IDEs
    surface the setting where operators configure integrations.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_SLACK_")

    bot_token: str = Field(
        description=(
            "Slack bot token sent as 'Authorization: Bearer <token>' on every "
            f"request (environment variable: {_TOKEN_ENV})."
        ),
    )


Transport = Callable[[str, Mapping[str, str]], bytes]
"""Performs one GET ``url`` with ``headers`` and returns the raw response body."""


class SlackApiError(Exception):
    """A Slack API-level rejection (``ok: false``) carrying the Slack error code."""


@dataclass(frozen=True, slots=True)
class SlackStream:
    """Binds a declared stream schema to a Slack channel id."""

    spec: StreamSpec
    channel_id: str


class SlackConnector:
    """Extract window-bounded message streams from Slack channels.

    Each stream is one entry of ``channels={"<stream-name>": "<channel-id>"}``;
    stream names double as dataset names, so callers choose readable ones.
    The bot token comes from the constructor, falling back to the
    ``BALT_SLACK_BOT_TOKEN`` environment variable.
    """

    name = "slack"

    def __init__(
        self,
        channels: Mapping[str, str],
        *,
        token: str | None = None,
        transport: Transport | None = None,
    ) -> None:
        self._token = token
        self._transport = transport
        self._bindings = {
            stream_name: SlackStream(
                spec=messages_stream_spec(stream_name), channel_id=channel_id
            )
            for stream_name, channel_id in channels.items()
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
        # Fetch every page, then project, filter, and order — errors on any page
        # or on the payload shape raise before a single batch is constructed.
        messages = _fetch_messages(transport, token, definition, window)
        rows = _project(messages, definition, window)
        return iter(_batches([row for _, row in rows], definition.spec.schema))

    def _resolve(self, stream: str) -> SlackStream:
        try:
            return self._bindings[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._bindings)}"
            ) from None


def _urllib_transport(url: str, headers: Mapping[str, str]) -> bytes:
    """Default transport: stdlib urllib GET raising ``HTTPError``/``URLError`` on failure."""
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read()


def _environment_token() -> str:
    """Load the bot token via ``SlackSettings``, translating pydantic's error."""
    try:
        return SlackSettings().bot_token
    except ValidationError as exc:
        raise ValueError(_MISSING_TOKEN) from exc


def _request_url(channel_id: str, window: ExtractWindow, cursor: str | None) -> str:
    params = {
        "channel": channel_id,
        "oldest": _epoch_seconds(window.start),
        "latest": _epoch_seconds(window.end),
        "inclusive": "true",
        "limit": str(_PAGE_LIMIT),
    }
    if cursor:
        params["cursor"] = cursor
    return f"{_ENDPOINT}?{urllib.parse.urlencode(params)}"


def _epoch_seconds(moment: datetime) -> str:
    """Format a datetime as an exact Unix-epoch string with microsecond precision."""
    micros = _micros(moment)
    return f"{micros // 1_000_000}.{micros % 1_000_000:06d}"


def _micros(moment: datetime) -> int:
    """Exact epoch microseconds of a tz-aware datetime (no float rounding)."""
    delta = moment - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _ts_micros(raw_ts: object, stream: str) -> int:
    """Parse a Slack ``ts`` string to epoch microseconds, exactly."""
    if not isinstance(raw_ts, str):
        raise ValueError(
            f"stream {stream!r}: malformed message ts {raw_ts!r}: expected a Unix timestamp string"
        )
    seconds, dot, fraction = raw_ts.partition(".")
    if not seconds.isdigit() or (dot and (not fraction.isdigit() or len(fraction) > 6)):
        raise ValueError(
            f"stream {stream!r}: malformed message ts {raw_ts!r}: expected 'seconds[.micros]'"
        )
    return int(seconds) * 1_000_000 + int(fraction.ljust(6, "0"))


def _fetch_messages(
    transport: Transport,
    token: str,
    definition: SlackStream,
    window: ExtractWindow,
) -> list[Any]:
    """Fetch every page of ``conversations.history`` for the window."""
    headers = {"Authorization": f"Bearer {token}"}
    messages: list[Any] = []
    cursor: str | None = None
    while True:
        url = _request_url(definition.channel_id, window, cursor)
        try:
            body = transport(url, headers)
        except OSError as exc:
            raise ConnectionError(
                f"slack conversations.history request failed: {exc}"
            ) from exc
        payload = _payload(body, definition)
        if payload.get("ok") is not True:
            code = payload.get("error") or "unknown_error"
            raise SlackApiError(
                f"slack conversations.history failed for channel "
                f"{definition.channel_id!r}: error={code}"
            )
        page = payload.get("messages")
        if not isinstance(page, list) or not all(isinstance(item, dict) for item in page):
            raise _malformed(definition, "expected 'messages' to be a list of objects")
        messages.extend(page)
        metadata: dict[str, Any] = payload.get("response_metadata") or {}
        if not isinstance(metadata, dict):
            raise _malformed(definition, "expected 'response_metadata' to be an object")
        next_cursor = metadata.get("next_cursor") or ""
        if not next_cursor:
            return messages
        cursor = str(next_cursor)


def _payload(body: bytes, definition: SlackStream) -> Any:
    try:
        parsed = json.loads(body)
    except ValueError as exc:
        raise _malformed(definition, f"invalid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise _malformed(definition, f"expected a JSON object, got {type(parsed).__name__}")
    return parsed


def _malformed(definition: SlackStream, detail: str) -> ValueError:
    return ValueError(
        f"slack conversations.history for channel {definition.channel_id!r} "
        f"returned a malformed payload: {detail}"
    )


def _project(
    messages: list[Any], definition: SlackStream, window: ExtractWindow
) -> list[tuple[int, dict[str, Any]]]:
    """Project declared columns, filter to ``[start, end)``, and order ascending by ``ts``."""
    spec = definition.spec
    start = _micros(window.start)
    end = _micros(window.end)
    rows: list[tuple[int, dict[str, Any]]] = []
    for message in messages:
        for field in _REQUIRED_FIELDS:
            if field not in message:
                raise ValueError(
                    f"stream {spec.name!r}: Slack response is missing the declared field {field!r}"
                )
        raw_ts = message["ts"]
        ts_micros = _ts_micros(raw_ts, spec.name)
        if ts_micros < start or ts_micros >= end:
            continue  # half-open [start, end): keep ts == start, drop ts == end
        ts_utc = _EPOCH + timedelta(microseconds=ts_micros)
        rows.append(
            (
                ts_micros,
                {
                    "ts": raw_ts,
                    "user": message["user"],
                    "text": message["text"],
                    "thread_ts": message.get("thread_ts"),
                    "reply_count": message.get("reply_count"),
                    "type": message["type"],
                    "channel_id": definition.channel_id,
                    "ts_utc": ts_utc,
                    "event_date": ts_utc.date(),
                },
            )
        )
    rows.sort(key=lambda item: item[0])
    return rows


def _batches(rows: list[dict[str, Any]], schema: pa.Schema) -> list[pa.RecordBatch]:
    return [
        pa.RecordBatch.from_pylist(rows[offset : offset + _BATCH_ROWS], schema=schema)
        for offset in range(0, len(rows), _BATCH_ROWS)
    ]
