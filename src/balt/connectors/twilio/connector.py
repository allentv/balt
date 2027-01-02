"""Twilio source connector: window-bounded usage records and messages over HTTP.

Reads two Twilio REST API resources under ``https://api.twilio.com/2010-04-01``:

``GET /2010-04-01/Accounts/{AccountSid}/Usage/Records/Daily.json``
    One record per usage category per GMT day. The window maps to inclusive
    ``StartDate``/``EndDate`` day bounds plus an exact client-side
    ``[start, end)`` filter on ``start_date`` (day granularity, materialized
    as UTC midnight).

``GET /2010-04-01/Accounts/{AccountSid}/Messages.json``
    The message log. The window maps to the date filters the Messages
    resource supports (``DateSent>=``/``DateSent<=``, day bounds) plus an
    exact client-side filter on the parsed RFC 2822 ``date_sent``. The
    Messages list exposes no ``DateCreated`` filter, so ``date_created`` is
    a declared column but never drives window selection.

Both endpoints paginate through ``next_page_uri`` until it is null, dropping
the original query string when following it (the URI re-encodes the filters
and the page cursor), and authenticate with HTTP Basic credentials derived
from the Account SID and Auth Token. Configuration comes from constructor
arguments falling back to the ``BALT_TWILIO_ACCOUNT_SID`` and
``BALT_TWILIO_AUTH_TOKEN`` environment variables; no credentials are ever
hardcoded and the Basic header is never logged.

HTTP uses the standard library; environment configuration loads through a
``pydantic-settings`` ``BaseSettings`` class (``TwilioSettings``) whose
field descriptions name each variable. Tests inject a fake through the
``transport=`` constructor seam instead of touching the network.
"""

import base64
import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.twilio.schemas import MESSAGES_SPEC, USAGE_RECORDS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "TwilioApiError",
    "TwilioConnector",
    "TwilioSettings",
    "TwilioStream",
    "Transport",
]

_ACCOUNT_SID_ENV = "BALT_TWILIO_ACCOUNT_SID"
_AUTH_TOKEN_ENV = "BALT_TWILIO_AUTH_TOKEN"
_API_HOST = "https://api.twilio.com"
_API_VERSION = "2010-04-01"
_PAGE_SIZE = 1000
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so Twilio ``code``/``message`` error payloads can be
surfaced first.
"""


class TwilioApiError(Exception):
    """A Twilio error payload: carries status, code, and message."""


class TwilioSettings(BaseSettings):
    """Twilio credentials loaded from the ``BALT_TWILIO_*`` environment.

    ``TwilioSettings()`` reads the environment with no other arguments; the
    connector composes explicit constructor arguments on top (init values win
    over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_TWILIO_")

    account_sid: str = Field(
        min_length=1,
        description=(
            "Twilio Account SID used as the HTTP Basic username and in the "
            f"Accounts path segment; environment variable {_ACCOUNT_SID_ENV}."
        ),
    )
    auth_token: str = Field(
        min_length=1,
        description=(
            "Twilio Auth Token used as the HTTP Basic password on every request; "
            f"environment variable {_AUTH_TOKEN_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "account_sid": ("account sid", "account_sid", _ACCOUNT_SID_ENV),
    "auth_token": ("auth token", "auth_token", _AUTH_TOKEN_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Twilio {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


def _stdlib_transport(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
    """Default transport: one stdlib GET returning ``(status, body)``."""
    request = Request(url, headers=dict(headers), method="GET")
    try:
        with urlopen(request, timeout=30) as response:  # noqa: S310 - URL from connector config
            return response.status, response.read()
    except HTTPError as exc:
        return exc.code, exc.read()


def _parse_gmt_day(value: str) -> datetime:
    """Parse a Twilio GMT day (``YYYY-MM-DD``) as that day's UTC midnight."""
    day = date.fromisoformat(value.strip())
    return datetime.combine(day, datetime.min.time(), tzinfo=UTC)


def _parse_rfc2822(value: str) -> datetime:
    """Parse an RFC 2822 GMT timestamp to a tz-aware UTC instant."""
    parsed = parsedate_to_datetime(value.strip())
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


@dataclass(frozen=True, slots=True)
class TwilioStream:
    """Binds a declared stream schema to one Twilio list resource.

    ``path`` is the resource path under ``/2010-04-01/Accounts/{AccountSid}/``,
    ``resource`` the envelope key holding the row array, ``time_column`` the
    declared window timestamp, and ``mandatory`` the declared fields whose
    absence from a response is schema drift (absent optional keys become NULL).
    """

    spec: StreamSpec
    path: str
    resource: str
    time_column: str
    tie_break: str
    mandatory: frozenset[str]
    parse_time: Callable[[str], datetime]
    start_param: str
    end_param: str
    fixed_params: tuple[tuple[str, str], ...] = ()


_DEFAULT_STREAMS: tuple[TwilioStream, ...] = (
    TwilioStream(
        spec=USAGE_RECORDS_SPEC,
        path="Usage/Records/Daily.json",
        resource="usage_records",
        time_column="start_date",
        tie_break="category",
        mandatory=frozenset({"category", "start_date", "end_date"}),
        parse_time=_parse_gmt_day,
        start_param="StartDate",
        end_param="EndDate",
        # Scope to the configured account regardless of the documented default
        # (true) — one less source of drift between accounts and reruns.
        fixed_params=(("IncludeSubaccounts", "false"),),
    ),
    TwilioStream(
        spec=MESSAGES_SPEC,
        path="Messages.json",
        resource="messages",
        time_column="date_sent",
        tie_break="sid",
        mandatory=frozenset(
            {"sid", "date_created", "from", "to", "direction", "status"}
        ),
        parse_time=_parse_rfc2822,
        # The Messages list exposes no DateCreated filter — only DateSent,
        # DateSent<, DateSent> — so the window binds to date_sent. The '=' in
        # DateSent>=<date>/DateSent<=<date> is the query separator: Twilio's
        # parameter names are 'DateSent>' and 'DateSent<'.
        start_param="DateSent>",
        end_param="DateSent<",
    ),
)


class TwilioConnector:
    """Extract window-bounded Twilio usage records and message logs.

    Two fixed streams are declared up front (``usage_records`` and
    ``messages``). Credentials come from constructor arguments, falling back
    to the ``BALT_TWILIO_*`` environment variables, and are resolved when
    ``extract()`` is called.
    """

    name = "twilio"

    def __init__(
        self,
        account_sid: str | None = None,
        auth_token: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._account_sid = account_sid
        self._auth_token = auth_token
        self._transport = transport
        self._by_name = {binding.spec.name: binding for binding in _DEFAULT_STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(binding.spec for binding in _DEFAULT_STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        account_sid, auth_token = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        credentials = base64.b64encode(f"{account_sid}:{auth_token}".encode()).decode()
        headers = {"Authorization": f"Basic {credentials}", "Accept": "application/json"}
        url = _page_url(account_sid, definition, window)
        # The whole window is buffered before the first batch: a failed page or
        # a drifted row raises here and can never emit partial results.
        rows = _fetch_window(transport, url, headers, definition, window)
        rows.sort(key=lambda row: (row[definition.time_column], row[definition.tie_break] or ""))
        return iter(_batches(rows, definition.spec))

    def _resolve(self, stream: str) -> TwilioStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("account_sid", self._account_sid),
                ("auth_token", self._auth_token),
            )
            if value is not None
        }
        try:
            settings = TwilioSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.account_sid, settings.auth_token


def _page_url(account_sid: str, definition: TwilioStream, window: ExtractWindow) -> str:
    """Build the first page URL: window-derived inclusive day bounds."""
    since = window.start.astimezone(UTC).date().isoformat()
    until = window.end.astimezone(UTC).date().isoformat()
    params: dict[str, str] = dict(definition.fixed_params)
    params[definition.start_param] = since
    params[definition.end_param] = until
    params["PageSize"] = str(_PAGE_SIZE)
    path = f"{_API_VERSION}/Accounts/{account_sid}/{definition.path}"
    return f"{_API_HOST}/{path}?{urlencode(params)}"


def _fetch_window(
    transport: Transport,
    url: str,
    headers: Mapping[str, str],
    definition: TwilioStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Page through the resource, project rows, filter to ``[start, end)``."""
    rows: list[dict[str, Any]] = []
    while True:
        records, next_uri = _fetch_page(transport, url, headers, definition)
        for record in records:
            row = _parse_record(record, definition)
            timestamp = row[definition.time_column]
            if timestamp is None:
                continue  # null date_sent cannot be placed in any window
            # Exact half-open re-check: inclusive day bounds may return the
            # boundary day; keep only rows whose timestamp lies inside.
            if window.start <= timestamp < window.end:
                rows.append(row)
        if next_uri is None:
            return rows
        # The URI already re-encodes the filters and the page cursor: follow
        # it as-is against the API host, without the original query string.
        url = next_uri if next_uri.startswith(("http://", "https://")) else f"{_API_HOST}{next_uri}"


def _fetch_page(
    transport: Transport, url: str, headers: Mapping[str, str], definition: TwilioStream
) -> tuple[list[Any], str | None]:
    """Fetch one page; return its resource array and the ``next_page_uri`` path.

    Raises before returning on Twilio ``code``/``message`` error payloads
    (surfaced first, since the API reports them with 4xx statuses), HTTP-level
    failures, and payloads that are not the expected JSON object with the
    declared resource list.
    """
    try:
        status, body = transport(url, headers)
    except URLError as exc:
        raise ConnectionError(
            f"twilio request to {url} could not be reached: {exc.reason}"
        ) from exc
    try:
        payload = json.loads(body)
    except ValueError as exc:
        if not 200 <= status < 300:
            raise _http_error(status, url, body) from exc
        raise ValueError(f"twilio response from {url} is not valid JSON: {exc}") from exc
    if isinstance(payload, dict) and {"status", "code", "message"} <= payload.keys():
        raise _api_error(payload, status, url)
    if not 200 <= status < 300:
        raise _http_error(status, url, body)
    if not isinstance(payload, dict):
        raise ValueError(
            f"twilio response from {url} is not the expected JSON object with a "
            f"{definition.resource!r} list (got {type(payload).__name__})"
        )
    records = payload.get(definition.resource)
    if not isinstance(records, list):
        raise ValueError(
            f"twilio response from {url} is not the expected JSON object with a "
            f"{definition.resource!r} list"
        )
    next_uri: str | None = None
    candidate = payload.get("next_page_uri")
    if isinstance(candidate, str) and candidate:
        next_uri = candidate
    return records, next_uri


def _api_error(payload: dict[str, Any], status: int, url: str) -> TwilioApiError:
    """Build an actionable error from a Twilio ``code``/``message`` payload."""
    code = payload.get("code", "unknown")
    message = payload.get("message") or "no error message reported"
    api_status = payload.get("status") or status
    return TwilioApiError(
        f"twilio request to {url} failed with HTTP {api_status}, code {code}: {message}"
    )


def _http_error(status: int, url: str, body: bytes) -> Exception:
    """HTTP-level failure with status, endpoint, and a body snippet."""
    snippet = " ".join(body.decode("utf-8", errors="replace").split())[:200]
    message = f"twilio request to {url} failed with HTTP {status}"
    if snippet:
        message = f"{message}: {snippet}"
    if status in (401, 403):
        return PermissionError(message)
    return RuntimeError(message)


def _parse_record(record: object, definition: TwilioStream) -> dict[str, Any]:
    """Project one row onto exactly ``spec.schema`` (spec-driven)."""
    spec = definition.spec
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object row, "
            f"got {type(record).__name__}"
        )
    row: dict[str, Any] = {}
    for field in spec.schema:
        name = field.name
        if name == _EVENT_DATE:
            continue  # derived from the window timestamp
        if name not in record:
            if name in definition.mandatory:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {name!r} missing from the response; "
                    "the source schema has drifted (field dropped or renamed?)"
                )
            row[name] = None  # absent optional key -> NULL
            continue
        row[name] = _coerce(field, record[name], definition)
    window_timestamp = row[definition.time_column]
    row[_EVENT_DATE] = window_timestamp.date() if window_timestamp is not None else None
    return row


def _coerce(field: pa.Field, value: Any, definition: TwilioStream) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    stream = definition.spec.name
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a timestamp string, "
                f"got {type(value).__name__}"
            )
        try:
            return definition.parse_time(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} has an unparseable timestamp {value!r}"
            ) from exc
    if pa.types.is_integer(field_type):
        try:
            return int(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not an integer: {value!r}"
            ) from exc
    if pa.types.is_floating(field_type):
        try:
            return float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not numeric: {value!r}"
            ) from exc
    return value


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> list[pa.RecordBatch]:
    """Flush sorted rows in fixed-size batches matching ``spec.schema``."""
    return [
        pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
        for start in range(0, len(rows), _BATCH_ROWS)
    ]
