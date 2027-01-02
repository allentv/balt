"""Facebook Ads source connector: window-bounded daily insights over HTTP.

Reads daily campaign and ad performance from the Graph API Marketing insights
edge:

``GET https://graph.facebook.com/v27.0/act_<ad_account_id>/insights``

with ``level`` (``campaign``/``ad``), inclusive ``time_ranges`` dates derived
from the window, ``time_increment=1``, ``fields`` mirroring the declared
schema, and ``limit`` page size; pages are followed through ``paging.next``
until it is absent. An exact client-side ``[start, end)`` filter on each
row's ``date_start`` keeps the half-open window semantics exact.

Authentication is a Meta OAuth access token (system-user or long-lived user
token, acquired outside the connector) sent as ``Authorization: Bearer
<access_token>``. Configuration comes from constructor arguments falling back
to the ``BALT_FACEBOOK_ACCESS_TOKEN`` and ``BALT_FACEBOOK_AD_ACCOUNT_ID``
environment variables; no credentials are ever hardcoded.

HTTP uses the standard library; environment configuration loads through a
``pydantic-settings`` ``BaseSettings`` class (``FacebookAdsSettings``) whose
field descriptions name each variable, so ``FacebookAdsSettings()`` loads
directly from the environment. Tests inject a fake through the ``transport=``
constructor seam instead of touching the network.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.facebook_ads.schemas import ADS_SPEC, CAMPAIGNS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "FacebookAdsApiError",
    "FacebookAdsConnector",
    "FacebookAdsSettings",
    "FacebookAdsStream",
    "Transport",
]

_ACCESS_TOKEN_ENV = "BALT_FACEBOOK_ACCESS_TOKEN"
_AD_ACCOUNT_ID_ENV = "BALT_FACEBOOK_AD_ACCOUNT_ID"
_ENDPOINT = "https://graph.facebook.com"
_API_VERSION = "v27.0"
_PAGE_SIZE = 100
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so Graph ``error`` objects can be surfaced first.
"""


class FacebookAdsApiError(Exception):
    """A Graph API ``error`` object: carries type, code, and message."""


class FacebookAdsSettings(BaseSettings):
    """Facebook Ads credentials loaded from the ``BALT_FACEBOOK_*`` environment.

    ``FacebookAdsSettings()`` reads the environment with no other arguments;
    the connector composes explicit constructor arguments on top (init values
    win over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_FACEBOOK_")

    access_token: str = Field(
        min_length=1,
        description=(
            "Meta Marketing API OAuth access token sent as 'Authorization: Bearer "
            f"<token>' on every request; environment variable {_ACCESS_TOKEN_ENV}."
        ),
    )
    ad_account_id: str = Field(
        min_length=1,
        description=(
            "Ad account id used as 'act_<id>' in the insights path, with or without "
            f"the 'act_' prefix; environment variable {_AD_ACCOUNT_ID_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "access_token": ("access token", "access_token", _ACCESS_TOKEN_ENV),
    "ad_account_id": ("ad account id", "ad_account_id", _AD_ACCOUNT_ID_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Facebook Ads {label}: pass {ctor}=... to the constructor or set {env_var}"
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


@dataclass(frozen=True, slots=True)
class FacebookAdsStream:
    """Binds a declared stream schema to one insights ``level``.

    ``level`` is the endpoint's row granularity (``campaign`` or ``ad``) and
    also names the entity id column (``<level>_id``) used to break sort ties.
    """

    spec: StreamSpec
    level: str


_DEFAULT_STREAMS: tuple[FacebookAdsStream, ...] = (
    FacebookAdsStream(spec=CAMPAIGNS_SPEC, level="campaign"),
    FacebookAdsStream(spec=ADS_SPEC, level="ad"),
)


class FacebookAdsConnector:
    """Extract window-bounded Facebook Ads daily insights from the Graph API.

    Two fixed streams are declared up front (``campaigns`` and ``ads``).
    Credentials come from constructor arguments, falling back to the
    ``BALT_FACEBOOK_*`` environment variables, and are resolved when
    ``extract()`` is called.
    """

    name = "facebook_ads"

    def __init__(
        self,
        access_token: str | None = None,
        ad_account_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._ad_account_id = ad_account_id
        self._transport = transport
        self._by_name = {binding.spec.name: binding for binding in _DEFAULT_STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(binding.spec for binding in _DEFAULT_STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        token, account_id = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        endpoint = f"{_ENDPOINT}/{_API_VERSION}/act_{account_id}/insights"
        # The whole window is buffered before the first batch: a failed page or
        # a drifted row raises here and can never emit partial results.
        rows = _fetch_window(transport, endpoint, headers, definition, window)
        id_column = f"{definition.level}_id"
        rows.sort(key=lambda row: (row["date_start"], row[id_column] or ""))
        return iter(_batches(rows, definition.spec))

    def _resolve(self, stream: str) -> FacebookAdsStream:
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
                ("access_token", self._access_token),
                ("ad_account_id", self._ad_account_id),
            )
            if value is not None
        }
        try:
            settings = FacebookAdsSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        # Normalized without the act_ prefix; _insights_url re-adds it in the path.
        return settings.access_token, settings.ad_account_id.removeprefix("act_")


def _fetch_window(
    transport: Transport,
    endpoint: str,
    headers: Mapping[str, str],
    definition: FacebookAdsStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Page through the insights edge, project rows, filter to ``[start, end)``."""
    spec = definition.spec
    rows: list[dict[str, Any]] = []
    url = _insights_url(endpoint, definition, spec, window)
    while True:
        records, next_url = _fetch_page(transport, url, headers)
        for record in records:
            row = _parse_record(record, spec)
            # Exact half-open re-check: inclusive `time_ranges` bounds may
            # return the end day (or boundary rows); keep only rows whose
            # date's UTC midnight lies inside the window.
            if window.start <= row["date_start"] < window.end:
                rows.append(row)
        if next_url is None:
            return rows
        url = next_url


def _fetch_page(
    transport: Transport, url: str, headers: Mapping[str, str]
) -> tuple[list[Any], str | None]:
    """Fetch one insights page; return its records and the ``paging.next`` URL.

    Raises before returning on Graph ``error`` objects (surfaced first, since
    the API reports them with 4xx statuses), HTTP-level failures, and payloads
    that are not the expected JSON object with a ``data`` list.
    """
    try:
        status, body = transport(url, headers)
    except URLError as exc:
        raise ConnectionError(
            f"facebook ads insights request to {url} could not be reached: {exc.reason}"
        ) from exc
    try:
        payload = json.loads(body)
    except ValueError as exc:
        if not 200 <= status < 300:
            raise _http_error(status, url, body) from exc
        raise ValueError(
            f"facebook ads insights response from {url} is not valid JSON: {exc}"
        ) from exc
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        raise _graph_error(payload["error"], url)
    if not 200 <= status < 300:
        raise _http_error(status, url, body)
    if not isinstance(payload, dict):
        raise ValueError(
            f"facebook ads insights response from {url} is not the expected JSON "
            f"object with a 'data' list (got {type(payload).__name__})"
        )
    records = payload.get("data")
    if not isinstance(records, list):
        raise ValueError(
            f"facebook ads insights response from {url} is not the expected JSON "
            "object with a 'data' list"
        )
    next_url: str | None = None
    paging = payload.get("paging")
    if isinstance(paging, dict):
        candidate = paging.get("next")
        if isinstance(candidate, str) and candidate:
            next_url = candidate
    return records, next_url


def _graph_error(error: object, url: str) -> FacebookAdsApiError:
    """Build an actionable error from a Graph API ``error`` object."""
    details = error if isinstance(error, dict) else {}
    error_type = details.get("type") or "unknown"
    code = details.get("code", "unknown")
    message = details.get("message") or "no error message reported"
    return FacebookAdsApiError(
        f"facebook ads insights request to {url} failed: {error_type} code {code}: {message}"
    )


def _http_error(status: int, url: str, body: bytes) -> Exception:
    """HTTP-level failure with status, endpoint, and a body snippet."""
    snippet = " ".join(body.decode("utf-8", errors="replace").split())[:200]
    message = f"facebook ads insights request to {url} failed with HTTP {status}"
    if snippet:
        message = f"{message}: {snippet}"
    if status in (401, 403):
        return PermissionError(message)
    return RuntimeError(message)


def _insights_url(
    endpoint: str, definition: FacebookAdsStream, spec: StreamSpec, window: ExtractWindow
) -> str:
    """Build the insights URL: inclusive window dates, level, projection, page size."""
    since = window.start.astimezone(UTC).date().isoformat()
    until = window.end.astimezone(UTC).date().isoformat()
    time_ranges = json.dumps([{"since": since, "until": until}], separators=(",", ":"))
    # event_date is derived locally; the API only knows the declared source fields.
    fields = [name for name in spec.schema.names if name != _EVENT_DATE]
    params = {
        "level": definition.level,
        "time_ranges": time_ranges,
        "time_increment": "1",
        "fields": ",".join(fields),
        "limit": str(_PAGE_SIZE),
    }
    return f"{endpoint}?{urlencode(params)}"


def _parse_record(record: object, spec: StreamSpec) -> dict[str, Any]:
    """Project one insight row onto exactly ``spec.schema`` (spec-driven)."""
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object insight row, "
            f"got {type(record).__name__}"
        )
    row: dict[str, Any] = {}
    for field in spec.schema:
        name = field.name
        if name == _EVENT_DATE:
            continue  # derived from date_start, which the schema must declare
        if name not in record:
            raise ValueError(
                f"stream {spec.name!r}: declared field {name!r} missing from the response; "
                "the source schema has drifted (field dropped or renamed?)"
            )
        value = _coerce(field, record[name], spec.name)
        row[name] = value
        if name == "date_start":
            if not isinstance(value, datetime):
                raise ValueError(
                    f"stream {spec.name!r}: field 'date_start' must parse to a datetime, "
                    f"got {type(value).__name__}"
                )
            row[_EVENT_DATE] = value.date()
    return row


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a date string, "
                f"got {type(value).__name__}"
            )
        try:
            day = date.fromisoformat(value.strip())
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} has an unparseable date {value!r}"
            ) from exc
        # Insights days are daily aggregates: materialize UTC midnight of the day.
        return datetime.combine(day, datetime.min.time(), tzinfo=UTC)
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
