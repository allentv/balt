"""Google Ads source connector: fixed-schema, window-bounded campaign statistics over HTTP.

Extracts the ``campaigns`` stream from the Google Ads REST API v26
``searchStream`` endpoint:

    POST https://googleads.googleapis.com/v26/customers/<customer_id>/googleAds:searchStream

with a JSON body ``{"query": "<GAQL>"}``. Request headers are
``Authorization: Bearer <access token>`` on every call and ``login-customer-id``
(hyphens stripped) only when a manager account is configured. Developer tokens
were sunset on 2026-09-09 and are neither required nor sent.

Configuration comes from constructor arguments falling back to the
``BALT_GOOGLE_ADS_ACCESS_TOKEN``, ``BALT_GOOGLE_ADS_CUSTOMER_ID``, and
``BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID`` environment variables; the OAuth access
token is acquired outside the connector (never minted or refreshed here) and
credentials are never hardcoded. HTTP uses the standard library;
environment configuration loads through a ``pydantic-settings``
``BaseSettings`` class (``GoogleAdsSettings``) whose field descriptions name
each variable, so ``GoogleAdsSettings()`` loads directly from the environment.
Tests inject a fake through the ``transport=`` constructor seam instead of
touching the network.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.google_ads.schemas import CAMPAIGNS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = ["GoogleAdsConnector", "GoogleAdsSettings", "GoogleAdsStream"]

_API_VERSION = "v26"
_BASE_URL = f"https://googleads.googleapis.com/{_API_VERSION}"
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"
_SEGMENTS_DATE = "segments_date"

Transport = Callable[[str, str, Mapping[str, str], bytes | None], bytes]

# Declared field name -> GAQL path: the SELECT list mirrors the declared
# schema exactly, and parsing reads only these keys of each response row.
_GAQL_FIELDS = {
    "campaign_id": "campaign.id",
    "campaign_name": "campaign.name",
    "campaign_status": "campaign.status",
    "segments_date": "segments.date",
    "impressions": "metrics.impressions",
    "clicks": "metrics.clicks",
    "cost_micros": "metrics.cost_micros",
}


class GoogleAdsSettings(BaseSettings):
    """Google Ads credentials loaded from the ``BALT_GOOGLE_ADS_*`` environment.

    ``GoogleAdsSettings()`` reads the environment with no other arguments; the
    connector composes explicit constructor arguments on top (init values win
    over the environment). Every field description names its exact environment
    variable so the settings surface in IDEs. There is no developer-token
    setting: the credential was sunset on 2026-09-09 and Google documents the
    header as optional and ignored.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_GOOGLE_ADS_")

    access_token: str = Field(
        min_length=1,
        description=(
            "OAuth 2.0 access token sent as 'Authorization: Bearer' on every "
            "request, acquired outside the connector; environment variable "
            "BALT_GOOGLE_ADS_ACCESS_TOKEN."
        ),
    )
    customer_id: str = Field(
        min_length=1,
        description=(
            "Google Ads customer id identifying the account in the endpoint "
            "path (hyphens stripped); environment variable "
            "BALT_GOOGLE_ADS_CUSTOMER_ID."
        ),
    )
    login_customer_id: str | None = Field(
        default=None,
        description=(
            "Optional manager account id sent as the 'login-customer-id' "
            "header (hyphens stripped); environment variable "
            "BALT_GOOGLE_ADS_LOGIN_CUSTOMER_ID."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "access_token": ("access token", "access_token", "BALT_GOOGLE_ADS_ACCESS_TOKEN"),
    "customer_id": ("customer id", "customer_id", "BALT_GOOGLE_ADS_CUSTOMER_ID"),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no Google Ads {label}: pass {ctor}=... to the constructor or set {env_var}"
        )
    return ValueError("; ".join(problems))


def _stdlib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None
) -> bytes:
    """Default transport: one HTTP round-trip via ``urllib`` (HTTPError/URLError propagate)."""
    request = Request(url, data=body, headers=dict(headers), method=method)
    with urlopen(request) as response:  # noqa: S310 - URL comes from connector config
        return response.read()


@dataclass(frozen=True, slots=True)
class GoogleAdsStream:
    """Binds a declared stream schema to one GAQL resource (the ``FROM`` target)."""

    spec: StreamSpec
    resource: str


_DEFAULT_STREAMS = (
    GoogleAdsStream(spec=CAMPAIGNS_SPEC, resource="campaign"),
)


class GoogleAdsConnector:
    """Extract window-bounded streams from the Google Ads ``searchStream`` endpoint.

    Streams are declared, never introspected: the default binding carries the
    fixed ``campaigns`` ``StreamSpec``. Credentials come from constructor
    arguments, falling back to ``BALT_GOOGLE_ADS_*`` environment variables,
    and are resolved when ``extract()`` is called.
    """

    name = "google_ads"

    def __init__(
        self,
        access_token: str | None = None,
        customer_id: str | None = None,
        login_customer_id: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._customer_id = customer_id
        self._login_customer_id = login_customer_id
        self._transport = transport
        self._by_name = {binding.spec.name: binding for binding in _DEFAULT_STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(binding.spec for binding in _DEFAULT_STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        settings = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        spec = definition.spec
        url = _search_url(settings.customer_id)
        query = _gaql_query(spec, definition.resource, window)
        body = json.dumps({"query": query}).encode()
        # One request, then full validation and projection before any batch is
        # yielded: a failed response or a drifted row emits zero batches.
        raw = _send(transport, url, _headers(settings), body)
        rows = _parse_payload(raw, url, spec, window)
        rows.sort(key=lambda row: (row[_SEGMENTS_DATE], row["campaign_id"]))
        return _batches(rows, spec)

    def _resolve(self, stream: str) -> GoogleAdsStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> GoogleAdsSettings:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; empty constructor strings keep their
        # original fall-through (login customer id) or failure (credentials)
        # semantics.
        overrides: dict[str, str] = {}
        if self._access_token is not None:
            overrides["access_token"] = self._access_token
        if self._customer_id is not None:
            overrides["customer_id"] = self._customer_id
        if self._login_customer_id is not None:
            overrides["login_customer_id"] = self._login_customer_id
        try:
            return GoogleAdsSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc


def _search_url(customer_id: str) -> str:
    return f"{_BASE_URL}/customers/{customer_id.replace('-', '')}/googleAds:searchStream"


def _headers(settings: GoogleAdsSettings) -> dict[str, str]:
    headers = {
        "Authorization": f"Bearer {settings.access_token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    if settings.login_customer_id:
        headers["login-customer-id"] = settings.login_customer_id.replace("-", "")
    return headers


def _gaql_query(spec: StreamSpec, resource: str, window: ExtractWindow) -> str:
    """Build the GAQL query: window-derived inclusive date bounds, stable order.

    Bounds come solely from ``ExtractWindow`` (never the wall clock); the
    inclusive query range over-fetches the boundary days and the exact
    client-side ``[start, end)`` filter decides which rows are emitted.
    """
    start = window.start.astimezone(UTC).date().isoformat()
    end = window.end.astimezone(UTC).date().isoformat()
    select = ", ".join(
        _GAQL_FIELDS[name] for name in spec.schema.names if name != _EVENT_DATE
    )
    return (
        f"SELECT {select} FROM {resource} "
        f"WHERE segments.date >= '{start}' AND segments.date <= '{end}' "
        f"ORDER BY segments.date ASC, campaign.id ASC"
    )


def _send(transport: Transport, url: str, headers: Mapping[str, str], body: bytes) -> bytes:
    """One transport call with Google Ads error translation."""
    try:
        return transport("POST", url, headers, body)
    except HTTPError as exc:
        detail = _error_message(exc)
        status = f"HTTP {exc.code} {exc.reason}"
        message = f"google ads searchStream {url} failed with {status}"
        if detail:
            message = f"{message}: {detail}"
        if exc.code in (401, 403):
            raise PermissionError(message) from exc
        if exc.code == 400:
            raise ValueError(f"invalid GAQL query: {message}") from exc
        raise RuntimeError(message) from exc
    except URLError as exc:
        raise ConnectionError(
            f"google ads searchStream {url} could not be reached: {exc.reason}"
        ) from exc


def _error_message(exc: HTTPError) -> str:
    """The Google ``error.message`` from an HTTPError body, else a truncated raw body."""
    fp = getattr(exc, "fp", None)
    raw = fp.read() if fp is not None else b""
    if not raw:
        return ""
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict):
            message = error.get("message")
            if isinstance(message, str) and message:
                return message
    return raw.decode("utf-8", errors="replace")[:300]


def _decode(raw: bytes, url: str, what: str) -> object:
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"{what} from {url} is not valid JSON: {exc}") from exc


def _parse_payload(
    raw: bytes, url: str, spec: StreamSpec, window: ExtractWindow
) -> list[dict[str, Any]]:
    """Parse the streamed JSON array: every result object, projected and window-filtered.

    Raises before any batch is produced: a non-array or malformed body, a
    result object without its ``results`` array, or a row missing a declared
    field. Parsed rows are re-checked against the exact ``[start, end)``
    window, so the query's inclusive date bounds never leak past the window.
    """
    payload = _decode(raw, url, "google ads searchStream response")
    if not isinstance(payload, list):
        raise ValueError(
            f"google ads searchStream response from {url} must be a JSON array "
            f"of result objects, got {type(payload).__name__}"
        )
    rows: list[dict[str, Any]] = []
    for element in payload:
        if not isinstance(element, dict) or not isinstance(element.get("results"), list):
            raise ValueError(
                f"google ads searchStream response from {url} contains a result "
                f"object without a 'results' array"
            )
        for record in element["results"]:
            row = _parse_record(record, spec)
            # Exact half-open re-check on UTC midnight of the reported day.
            if window.start <= row[_SEGMENTS_DATE] < window.end:
                rows.append(row)
    return rows


def _parse_record(record: object, spec: StreamSpec) -> dict[str, Any]:
    """Project one response row onto exactly ``spec.schema`` (spec-driven)."""
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object row, got {type(record).__name__}"
        )
    row: dict[str, Any] = {}
    for field in spec.schema:
        name = field.name
        if name == _EVENT_DATE:
            continue  # derived from segments_date, which the schema must declare
        gaql_path = _GAQL_FIELDS[name]
        value: Any = record
        for key in gaql_path.split("."):
            if not isinstance(value, dict) or key not in value:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {name!r} missing from "
                    f"the response (GAQL {gaql_path}); the source schema has "
                    "drifted (field dropped or renamed?)"
                )
            value = value[key]
        row[name] = _coerce(field, value, spec.name)
    if not isinstance(row[_SEGMENTS_DATE], datetime):
        raise ValueError(
            f"stream {spec.name!r}: field {_SEGMENTS_DATE!r} must parse to a "
            f"datetime, got {type(row[_SEGMENTS_DATE]).__name__}"
        )
    row[_EVENT_DATE] = row[_SEGMENTS_DATE].date()
    return row


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        # segments.date is a YYYY-MM-DD string; anchor it at UTC midnight.
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} must be a date string, "
                f"got {type(value).__name__}"
            )
        try:
            day = date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} has an unparseable "
                f"date {value!r}"
            ) from exc
        return datetime.combine(day, time.min, tzinfo=UTC)
    if pa.types.is_integer(field_type):
        # int64 metrics arrive JSON-encoded as strings; accept both.
        if isinstance(value, str):
            try:
                return int(value)
            except ValueError as exc:
                raise ValueError(
                    f"stream {stream!r}: field {field.name!r} is not an integer: {value!r}"
                ) from exc
        if isinstance(value, int):
            return value
        raise ValueError(
            f"stream {stream!r}: field {field.name!r} is not an integer: {value!r}"
        )
    return value


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> Iterator[pa.RecordBatch]:
    for start in range(0, len(rows), _BATCH_ROWS):
        yield pa.RecordBatch.from_pylist(
            rows[start : start + _BATCH_ROWS], schema=spec.schema
        )
