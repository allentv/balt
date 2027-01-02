"""LinkedIn Ads source connector: window-bounded daily Ad Analytics streams.

Reads daily campaign and creative performance from the LinkedIn Marketing API
Ad Analytics finder:

``GET https://api.linkedin.com/rest/adAnalytics?q=analytics``

with ``pivot=CAMPAIGN``/``pivot=CREATIVE`` (one stream per extract),
``timeGranularity=DAILY``, an inclusive ``dateRange`` derived solely from the
``ExtractWindow``, ``accounts=List(<account URN>)`` scoping, and an explicit
``fields`` projection mirroring the declared schema. The endpoint does not
paginate (documented cap: 15,000 elements), so the connector issues exactly
one request per stream per extract, raises with zero batches if a response
reaches that cap, re-checks every element against the half-open
``[start, end)`` window client-side, and emits rows in stable
(``date``, ``pivot_values``) order.

Authentication is a LinkedIn Marketing API OAuth access token (acquired
outside the connector) sent as ``Authorization: Bearer <token>`` together
with the required ``LinkedIn-Version`` and ``X-Restli-Protocol-Version``
headers. Configuration comes from constructor arguments falling back to
``BALT_LINKEDIN_ADS_ACCESS_TOKEN``, ``BALT_LINKEDIN_ADS_ACCOUNT_URN``, and
``BALT_LINKEDIN_ADS_API_VERSION`` (pinned version, default ``202601``); no
credentials are ever hardcoded.

HTTP uses the standard library; environment configuration loads through a
``pydantic-settings`` ``BaseSettings`` class (``LinkedInAdsSettings``) whose
field descriptions name each variable. Tests inject a fake through the
``transport=`` constructor seam instead of touching the network.
"""

import json
import logging
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Any, NoReturn
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.linkedin_ads.schemas import CAMPAIGNS_SPEC, CREATIVES_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "LinkedInAdsApiError",
    "LinkedInAdsConnector",
    "LinkedInAdsSettings",
    "LinkedInAdsStream",
    "Transport",
]

_ACCESS_TOKEN_ENV = "BALT_LINKEDIN_ADS_ACCESS_TOKEN"
_ACCOUNT_URN_ENV = "BALT_LINKEDIN_ADS_ACCOUNT_URN"
_API_VERSION_ENV = "BALT_LINKEDIN_ADS_API_VERSION"
_DEFAULT_API_VERSION = "202601"
_ENDPOINT = "https://api.linkedin.com/rest/adAnalytics"
_RESTLI_PROTOCOL_VERSION = "2.0.0"
# adAnalytics "currently does not support pagination"; responses are capped at
# 15,000 elements — a cap-length response must raise, never silently truncate.
_ELEMENT_CAP = 15_000
_BATCH_ROWS = 10_000
_ACCOUNT_URN_PATTERN = re.compile(r"urn:li:sponsoredAccount:\d+")
# Declared column -> the Ad Analytics field that feeds it (the ``fields``
# projection is exactly this set, in schema order).
_API_FIELD_BY_COLUMN: dict[str, str] = {
    "date": "dateRange",
    "pivot_values": "pivotValues",
    "impressions": "impressions",
    "clicks": "clicks",
    "cost_in_local_currency": "costInLocalCurrency",
}

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so LinkedIn error bodies can be surfaced first.
"""


class LinkedInAdsApiError(Exception):
    """One failed Ad Analytics response, preserved as the chained cause.

    Carries the HTTP status, the endpoint URL, the API's reported ``message``
    (or a body snippet, plus a hint for 401/429), and the raw response text.
    """

    def __init__(self, status: int, url: str, message: str, body: str) -> None:
        detail = f": {message}" if message else ""
        super().__init__(f"HTTP {status} from {url}{detail}")
        self.status = status
        self.url = url
        self.message = message
        self.body = body


class LinkedInAdsSettings(BaseSettings):
    """LinkedIn Ads credentials loaded from the ``BALT_LINKEDIN_ADS_*`` environment.

    ``LinkedInAdsSettings()`` reads the environment with no other arguments;
    the connector composes explicit constructor arguments on top (init values
    win over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_LINKEDIN_ADS_")

    access_token: str = Field(
        min_length=1,
        description=(
            "LinkedIn Marketing API OAuth access token sent as 'Authorization: Bearer "
            f"<token>' on every request; environment variable {_ACCESS_TOKEN_ENV}."
        ),
    )
    account_urn: str = Field(
        min_length=1,
        description=(
            "Sponsored account URN of the shape 'urn:li:sponsoredAccount:<id>', scoping "
            f"every analytics query via accounts=List(...); environment variable {_ACCOUNT_URN_ENV}."
        ),
    )
    api_version: str = Field(
        default=_DEFAULT_API_VERSION,
        min_length=1,
        description=(
            "Pinned LinkedIn Marketing API version sent as the 'LinkedIn-Version' header, "
            f"default {_DEFAULT_API_VERSION}; environment variable {_API_VERSION_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "access_token": ("access token", "access_token", _ACCESS_TOKEN_ENV),
    "account_urn": ("account URN", "account_urn", _ACCOUNT_URN_ENV),
    "api_version": ("API version", "api_version", _API_VERSION_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no LinkedIn Ads {label}: pass {ctor}=... to the constructor or set {env_var}"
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
class LinkedInAdsStream:
    """Binds a declared stream schema to one Ad Analytics ``pivot``."""

    spec: StreamSpec
    pivot: str


_DEFAULT_STREAMS: tuple[LinkedInAdsStream, ...] = (
    LinkedInAdsStream(spec=CAMPAIGNS_SPEC, pivot="CAMPAIGN"),
    LinkedInAdsStream(spec=CREATIVES_SPEC, pivot="CREATIVE"),
)


class LinkedInAdsConnector:
    """Extract window-bounded LinkedIn Ad Analytics daily streams.

    Two fixed streams are declared up front (``campaigns`` and ``creatives``).
    Credentials come from constructor arguments, falling back to the
    ``BALT_LINKEDIN_ADS_*`` environment variables, and are resolved when
    ``extract()`` is called.
    """

    name = "linkedin-ads"

    def __init__(
        self,
        access_token: str | None = None,
        account_urn: str | None = None,
        api_version: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._account_urn = account_urn
        self._api_version = api_version
        self._transport = transport
        self._by_name = {binding.spec.name: binding for binding in _DEFAULT_STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(binding.spec for binding in _DEFAULT_STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        token, account_urn, api_version = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {
            "Authorization": f"Bearer {token}",
            "LinkedIn-Version": api_version,
            "X-Restli-Protocol-Version": _RESTLI_PROTOCOL_VERSION,
            "Accept": "application/json",
        }
        url = _analytics_url(definition, window, account_urn)
        # The whole window is buffered before the first batch: a failed request,
        # a capped response, or a drifted row raises here and can never emit
        # partial results.
        elements = _fetch(transport, url, headers, definition)
        rows = [
            row
            for row in (_parse_element(element, definition.spec) for element in elements)
            # Exact half-open re-check: the inclusive dateRange may return the
            # end day; keep only rows whose day's UTC midnight lies in the window.
            if window.start
            <= datetime.combine(row["date"], time.min, tzinfo=UTC)
            < window.end
        ]
        rows.sort(key=lambda row: (row["date"], row["pivot_values"]))
        return iter(_batches(rows, definition.spec))

    def _resolve(self, stream: str) -> LinkedInAdsStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("access_token", self._access_token),
                ("account_urn", self._account_urn),
                ("api_version", self._api_version),
            )
            if value is not None
        }
        try:
            settings = LinkedInAdsSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        if not _ACCOUNT_URN_PATTERN.fullmatch(settings.account_urn):
            raise ValueError(
                f"invalid LinkedIn Ads account URN: expected the "
                f"'urn:li:sponsoredAccount:<id>' shape from {_ACCOUNT_URN_ENV} "
                f"(or account_urn=... on the constructor), got {settings.account_urn!r}"
            )
        return settings.access_token, settings.account_urn, settings.api_version


def _day_parts(day: date) -> str:
    return f"year:{day.year},month:{day.month},day:{day.day}"


def _analytics_url(
    definition: LinkedInAdsStream, window: ExtractWindow, account_urn: str
) -> str:
    """Build the Ad Analytics finder URL from the window alone (never wall clock).

    ``dateRange`` is inclusive on the API side (over-fetching at most one
    boundary day); every element is re-checked client-side against the
    half-open window. ``urlencode`` percent-encodes the parenthesized finder
    expressions so they cannot break the query string.
    """
    start_day = window.start.astimezone(UTC).date()
    end_day = window.end.astimezone(UTC).date()
    date_range = f"(start:({_day_parts(start_day)}),end:({_day_parts(end_day)}))"
    fields = ",".join(_API_FIELD_BY_COLUMN[name] for name in definition.spec.schema.names)
    params = {
        "q": "analytics",
        "pivot": definition.pivot,
        "timeGranularity": "DAILY",
        "dateRange": date_range,
        "accounts": f"List({account_urn})",
        "fields": fields,
    }
    return f"{_ENDPOINT}?{urlencode(params)}"


def _fetch(
    transport: Transport, url: str, headers: Mapping[str, str], definition: LinkedInAdsStream
) -> list[Any]:
    """One request: translate the response into elements, enforcing the element cap."""
    try:
        status, body = transport(url, headers)
    except URLError as exc:
        raise ConnectionError(
            f"linkedin ads request to {url} could not be reached: {exc.reason}"
        ) from exc
    text = body.decode("utf-8", errors="replace")
    if not 200 <= status < 300:
        _raise_http_failure(status, url, text)
    try:
        payload = json.loads(text)
    except ValueError as exc:
        raise ValueError(f"linkedin ads response from {url} is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError(
            f"linkedin ads response from {url} is not the expected JSON object with an "
            f"'elements' array (got {type(payload).__name__})"
        )
    elements = payload.get("elements")
    if not isinstance(elements, list):
        raise ValueError(
            f"linkedin ads response from {url} is not the expected JSON object with an "
            f"'elements' array (got {type(payload).__name__} without one)"
        )
    if len(elements) >= _ELEMENT_CAP:
        raise ValueError(
            f"linkedin ads stream {definition.spec.name!r}: response reached the "
            f"endpoint's {_ELEMENT_CAP}-element cap ({len(elements)} elements; adAnalytics "
            "does not paginate) — shorten the extraction window and re-run; the connector "
            "never truncates"
        )
    return elements


def _raise_http_failure(status: int, url: str, text: str) -> NoReturn:
    """Raise an actionable failure for a non-2xx response, preserving the body."""
    detail = ""
    try:
        payload = json.loads(text)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        reported = payload.get("message")
        if isinstance(reported, str) and reported:
            detail = reported
    if not detail:
        detail = " ".join(text.split())[:200]
    hints = {
        401: f"the access token is invalid or expired (check {_ACCESS_TOKEN_ENV})",
        429: "rate limited; retry after the reported cooldown",
    }
    if status in hints:
        detail = f"{detail}: {hints[status]}" if detail else hints[status]
    cause = LinkedInAdsApiError(status, url, detail, text)
    raise ConnectionError(f"linkedin ads request failed: {cause}") from cause


def _row_day(value: Any, stream: str, column: str) -> date:
    """Parse a row's ``dateRange`` start as its UTC calendar day."""
    if not isinstance(value, dict) or not isinstance(value.get("start"), dict):
        raise ValueError(
            f"stream {stream!r}: field {column!r} must be a dateRange object with a "
            f"'start' day, got {value!r}"
        )
    start = value["start"]
    try:
        return date(int(start["year"]), int(start["month"]), int(start["day"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(
            f"stream {stream!r}: field {column!r} has an unparseable start day: {value!r}"
        ) from exc


def _coerce(column: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    field_type = column.type
    if pa.types.is_date(field_type):
        return _row_day(value, stream, column.name)
    if pa.types.is_string(field_type):
        # pivotValues is a list of URNs; joined "," so multi-valued pivots
        # never collapse silently and single-element lists round-trip exactly.
        if isinstance(value, list):
            return ",".join(str(item) for item in value)
        if isinstance(value, str):
            return value
        raise ValueError(
            f"stream {stream!r}: field {column.name!r} must be a list of URN strings, "
            f"got {type(value).__name__}"
        )
    if pa.types.is_integer(field_type):
        try:
            return int(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {column.name!r} is not an integer: {value!r}"
            ) from exc
    if pa.types.is_floating(field_type):
        try:
            return float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {column.name!r} is not numeric: {value!r}"
            ) from exc
    return value


def _parse_element(element: Any, spec: StreamSpec) -> dict[str, Any]:
    """Project one Ad Analytics element onto exactly ``spec.schema`` (spec-driven).

    Undeclared response fields never reach the output; a declared field absent
    from a successful element raises naming stream and field before any batch.
    """
    if not isinstance(element, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object analytics element, "
            f"got {type(element).__name__}"
        )
    row: dict[str, Any] = {}
    for column in spec.schema:
        source = _API_FIELD_BY_COLUMN[column.name]
        if source not in element:
            raise ValueError(
                f"stream {spec.name!r}: declared field {column.name!r} missing from the "
                "response; the source schema has drifted (field dropped or renamed?)"
            )
        row[column.name] = _coerce(column, element[source], spec.name)
    return row


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> list[pa.RecordBatch]:
    """Flush sorted rows in fixed-size batches matching ``spec.schema``."""
    return [
        pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
        for start in range(0, len(rows), _BATCH_ROWS)
    ]
