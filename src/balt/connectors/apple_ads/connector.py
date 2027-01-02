"""Apple Ads source connector: window-bounded daily report streams over HTTP.

Reads daily campaign and ad group performance from the Apple Ads Platform API
(v1) report endpoints:

``POST https://api.ads.apple.com/v1/reports/apps/campaigns/query``
``POST https://api.ads.apple.com/v1/reports/apps/adgroups/query``

Every request carries ``Authorization: Bearer <access_token>`` (a token
minted outside the connector via Apple's client-credentials flow — this
connector never mints or refreshes tokens) and
``X-AP-Context: adAccountId=<ad_account_id>``, with a body of
``timeRange {start, end, timeZone}`` derived solely from the
``ExtractWindow`` (inclusive UTC dates over-fetching at most one boundary
day, ``DAILY`` granularity chunked at 90-day spans, single-day chunks
omitting ``granularity`` and reading ``totalMetrics``), ``fields`` mirroring
the declared schema, ``pagination {offset, pageSize}``, and ``sorting`` on
the entity id. Every flattened row is re-checked client-side against the
half-open ``[start, end)`` window before it is emitted.

Ad group reports require a ``campaignId`` filter, so extracting
``ad_groups`` first enumerates campaign ids with the campaigns report for
the same time range using ``options.includeRows=["EMPTY_METRICS"]``
(inactive campaigns included), then issues one ad groups query per campaign
id and merges the results.

Configuration comes from constructor arguments falling back to the
``BALT_APPLE_ADS_ACCESS_TOKEN``, ``BALT_APPLE_ADS_AD_ACCOUNT_ID``, and
``BALT_APPLE_ADS_TIME_ZONE`` (default ``UTC``, accepted ``UTC``/``ORTZ``)
environment variables; no credentials are ever hardcoded. HTTP uses the
standard library behind an injectable ``transport=`` seam, and environment
configuration loads through a ``pydantic-settings`` ``BaseSettings`` class
(``AppleAdsSettings``) whose field descriptions name each variable. Tests
inject a fake through ``transport=`` instead of touching the network.
"""

import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.apple_ads.schemas import AD_GROUPS_SPEC, CAMPAIGNS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "AppleAdsApiError",
    "AppleAdsConnector",
    "AppleAdsSettings",
    "AppleAdsStream",
    "Transport",
]

_BASE_URL = "https://api.ads.apple.com"
_QUERY_PATH = "/v1/reports/apps/{entity}/query"
_ACCESS_TOKEN_ENV = "BALT_APPLE_ADS_ACCESS_TOKEN"
_AD_ACCOUNT_ID_ENV = "BALT_APPLE_ADS_AD_ACCOUNT_ID"
_TIME_ZONE_ENV = "BALT_APPLE_ADS_TIME_ZONE"
# Documented maximum pagination.pageSize for the report endpoints.
_PAGE_SIZE = 5000
# Documented maximum span of one DAILY-granularity report request.
_MAX_CHUNK_DAYS = 90
# Mirrors _BATCH_ROWS in the facebook-ads connector.
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"

Transport = Callable[[str, Mapping[str, str], bytes], tuple[int, str]]
"""One synchronous HTTP call: ``(url, headers, json_body) -> (status, text)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so the report ``error`` envelope is surfaced first.
"""

_STATUS_HINTS = {
    400: "invalid input",
    401: "invalid access token",
    403: "forbidden",
    404: "not found",
    429: "rate limited",
}


class AppleAdsApiError(Exception):
    """A report response ``error`` envelope: carries status, code, and message."""


class AppleAdsSettings(BaseSettings):
    """Apple Ads credentials loaded from the ``BALT_APPLE_ADS_*`` environment.

    ``AppleAdsSettings()`` reads the environment with no other arguments; the
    connector composes explicit constructor arguments on top (init values win
    over the environment). Every field description names its exact
    environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_APPLE_ADS_")

    access_token: str = Field(
        min_length=1,
        description=(
            "Apple Ads Platform API OAuth access token sent as 'Authorization: Bearer "
            f"<token>' on every request, minted outside the connector; environment "
            f"variable {_ACCESS_TOKEN_ENV}."
        ),
    )
    ad_account_id: str = Field(
        min_length=1,
        description=(
            "Ad account id carried as 'X-AP-Context: adAccountId=<id>' on every "
            f"report request; environment variable {_AD_ACCOUNT_ID_ENV}."
        ),
    )
    time_zone: Literal["UTC", "ORTZ"] = Field(
        default="UTC",
        description=(
            "Report time zone for timeRange day boundaries: 'UTC' (default) or the "
            f"organization time zone 'ORTZ'; environment variable {_TIME_ZONE_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "access_token": ("access token", "access_token", _ACCESS_TOKEN_ENV),
    "ad_account_id": ("ad account id", "ad_account_id", _AD_ACCOUNT_ID_ENV),
    "time_zone": ("report time zone", "time_zone", _TIME_ZONE_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        if error["type"] == "missing":
            problems.append(
                f"no Apple Ads {label}: pass {ctor}=... to the constructor or set {env_var}"
            )
        elif error["type"] == "literal_error":
            problems.append(
                f"invalid Apple Ads {label}: pass {ctor}=... to the constructor or set "
                f"{env_var} (expected UTC or ORTZ)"
            )
        else:
            problems.append(
                f"invalid Apple Ads {label}: {error['msg']}; pass {ctor}=... to the "
                f"constructor or set {env_var}"
            )
    return ValueError("; ".join(problems))


@dataclass(frozen=True, slots=True)
class AppleAdsStream:
    """Binds a declared stream schema to one report endpoint.

    ``entity`` is the API path segment (``campaigns``/``adgroups``),
    ``entity_field`` the request-side id field used for ``sorting`` (and the
    ``campaignId`` filter on ad group queries), ``id_column`` the declared
    column that breaks ordering ties, and ``campaign_filtered`` marks streams
    the API only serves per campaign.
    """

    spec: StreamSpec
    entity: str
    entity_field: str
    id_column: str
    campaign_filtered: bool = False


_CAMPAIGNS_STREAM = AppleAdsStream(
    spec=CAMPAIGNS_SPEC, entity="campaigns", entity_field="campaignId", id_column="campaign_id"
)
_AD_GROUPS_STREAM = AppleAdsStream(
    spec=AD_GROUPS_SPEC,
    entity="adgroups",
    entity_field="adGroupId",
    id_column="ad_group_id",
    campaign_filtered=True,
)
_DEFAULT_STREAMS: tuple[AppleAdsStream, ...] = (_CAMPAIGNS_STREAM, _AD_GROUPS_STREAM)

# Declared column -> source path inside the row's roots. ``metadata`` carries
# the entity identifiers, ``metrics`` is the granular (DAILY) or total
# (single-day) metric object. ``event_date`` is excluded: it derives from the
# granular entry's ``date`` or the chunk's single day.
_COLUMN_SOURCES: dict[str, dict[str, tuple[str, ...]]] = {
    "campaigns": {
        "campaign_id": ("metadata", "campaignId"),
        "campaign_name": ("metadata", "campaignName"),
        "impressions": ("metrics", "impressions"),
        "taps": ("metrics", "taps"),
        "local_spend": ("metrics", "localSpend", "amount"),
        "currency": ("metrics", "localSpend", "currency"),
    },
    "ad_groups": {
        "ad_group_id": ("metadata", "adGroupId"),
        "ad_group_name": ("metadata", "adGroupName"),
        "campaign_id": ("metadata", "campaignId"),
        "impressions": ("metrics", "impressions"),
        "taps": ("metrics", "taps"),
        "local_spend": ("metrics", "localSpend", "amount"),
        "currency": ("metrics", "localSpend", "currency"),
    },
}

# Declared metric column -> the report's ``fields`` entry. Only metrics are
# projected server-side: identifiers come back in every row's ``metadata``
# and ``event_date`` derives from the day column.
_METRIC_FIELDS = {
    "impressions": "impressions",
    "taps": "taps",
    "local_spend": "localSpend",
}


class AppleAdsConnector:
    """Extract window-bounded Apple Ads daily reports from the Platform API.

    Two fixed streams are declared up front (``campaigns`` and
    ``ad_groups``). Credentials come from constructor arguments, falling back
    to the ``BALT_APPLE_ADS_*`` environment variables, and are resolved when
    ``extract()`` is called.
    """

    name = "apple-ads"

    def __init__(
        self,
        access_token: str | None = None,
        ad_account_id: str | None = None,
        time_zone: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._access_token = access_token
        self._ad_account_id = ad_account_id
        self._time_zone = time_zone
        self._transport = transport
        self._by_name = {binding.spec.name: binding for binding in _DEFAULT_STREAMS}

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(binding.spec for binding in _DEFAULT_STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        token, account_id, time_zone = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {
            "Authorization": f"Bearer {token}",
            "X-AP-Context": f"adAccountId={account_id}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        # The whole window is buffered before the first batch: a failed chunk
        # or a drifted row raises here and can never emit partial results.
        rows = _fetch_window(transport, headers, definition, window, time_zone)
        rows.sort(key=lambda row: (row[_EVENT_DATE], row[definition.id_column] or ""))
        return iter(_batches(rows, definition.spec))

    def _resolve(self, stream: str) -> AppleAdsStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> tuple[str, str, str]:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None means "not provided". Pydantic
        # validates the values (e.g. the time_zone literal) at runtime.
        overrides: dict[str, Any] = {
            name: value
            for name, value in (
                ("access_token", self._access_token),
                ("ad_account_id", self._ad_account_id),
                ("time_zone", self._time_zone),
            )
            if value is not None
        }
        try:
            settings = AppleAdsSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        return settings.access_token, settings.ad_account_id, settings.time_zone


def _chunks(window: ExtractWindow) -> list[tuple[date, date]]:
    """Inclusive UTC date spans of at most ``_MAX_CHUNK_DAYS`` covering the window.

    Bounds derive only from the window (never the wall clock): the query
    covers ``[date(start), date(end)]`` inclusive, over-fetching at most the
    boundary day the half-open filter then drops.
    """
    first = window.start.astimezone(UTC).date()
    last = window.end.astimezone(UTC).date()
    spans: list[tuple[date, date]] = []
    chunk_start = first
    while chunk_start <= last:
        chunk_end = min(chunk_start + timedelta(days=_MAX_CHUNK_DAYS - 1), last)
        spans.append((chunk_start, chunk_end))
        chunk_start = chunk_end + timedelta(days=1)
    return spans


def _request_body(
    definition: AppleAdsStream,
    start_day: date,
    end_day: date,
    time_zone: str,
    *,
    campaign_id: str | None = None,
    include_empty_metrics: bool = False,
) -> dict[str, Any]:
    """One ``AppsReportingRequest``: window-derived time range and declared projection."""
    spec = definition.spec
    body: dict[str, Any] = {
        "timeRange": {
            "start": start_day.isoformat(),
            "end": end_day.isoformat(),
            "timeZone": time_zone,
        },
        "fields": [
            _METRIC_FIELDS[name] for name in spec.schema.names if name in _METRIC_FIELDS
        ],
        "sorting": [{"field": definition.entity_field, "sortOrder": "ASCENDING"}],
        "pagination": {"offset": 0, "pageSize": _PAGE_SIZE},
    }
    if start_day < end_day:
        body["granularity"] = "DAILY"
    # Single-day chunk: granularity omitted per the documented one-day shape,
    # results come back in ``totalMetrics`` only.
    if campaign_id is not None:
        body["filters"] = [
            {"field": "campaignId", "operator": "EQUALS", "value": [campaign_id]}
        ]
    if include_empty_metrics:
        body["options"] = {"includeRows": ["EMPTY_METRICS"]}
    return body


def _fetch_window(
    transport: Transport,
    headers: Mapping[str, str],
    definition: AppleAdsStream,
    window: ExtractWindow,
    time_zone: str,
) -> list[dict[str, Any]]:
    """Collect every in-window row across chunks (and campaigns, when required)."""
    rows: list[dict[str, Any]] = []
    for start_day, end_day in _chunks(window):
        if definition.campaign_filtered:
            campaign_ids = _enumerate_campaign_ids(
                transport, headers, start_day, end_day, time_zone
            )
            for campaign_id in campaign_ids:
                rows.extend(
                    _fetch_chunk(
                        transport,
                        headers,
                        definition,
                        window,
                        start_day,
                        end_day,
                        time_zone,
                        campaign_id=campaign_id,
                    )
                )
        else:
            rows.extend(
                _fetch_chunk(
                    transport, headers, definition, window, start_day, end_day, time_zone
                )
            )
    return rows


def _enumerate_campaign_ids(
    transport: Transport,
    headers: Mapping[str, str],
    start_day: date,
    end_day: date,
    time_zone: str,
) -> list[str]:
    """Every campaign id for the chunk, including zero-activity campaigns.

    Phase 1 of the ad group flow: the campaigns report for the same time
    range with ``options.includeRows=["EMPTY_METRICS"]`` so inactive
    campaigns are not missed. Only ``metadata`` is read here.
    """
    definition = _CAMPAIGNS_STREAM
    url = _BASE_URL + _QUERY_PATH.format(entity=definition.entity)
    body = _request_body(
        definition, start_day, end_day, time_zone, include_empty_metrics=True
    )
    campaign_ids: dict[str, None] = {}
    for row in _query_pages(transport, headers, url, body):
        metadata = row.get("metadata")
        if isinstance(metadata, dict):
            campaign_id = metadata.get("campaignId")
            if campaign_id:
                campaign_ids[str(campaign_id)] = None
    return sorted(campaign_ids)


def _fetch_chunk(
    transport: Transport,
    headers: Mapping[str, str],
    definition: AppleAdsStream,
    window: ExtractWindow,
    start_day: date,
    end_day: date,
    time_zone: str,
    campaign_id: str | None = None,
) -> list[dict[str, Any]]:
    """One chunk: paginate the report, project rows, keep only ``[start, end)``."""
    url = _BASE_URL + _QUERY_PATH.format(entity=definition.entity)
    body = _request_body(
        definition, start_day, end_day, time_zone, campaign_id=campaign_id
    )
    raw_rows = _query_pages(transport, headers, url, body)
    rows = [
        projected
        for raw_row in raw_rows
        for projected in _flatten(
            raw_row, definition, single_day=start_day == end_day, default_day=start_day
        )
        if _in_window(projected[_EVENT_DATE], window)
    ]
    return rows


def _query_pages(
    transport: Transport,
    headers: Mapping[str, str],
    url: str,
    body: dict[str, Any],
) -> list[dict[str, Any]]:
    """Follow ``pagination`` until the reported total is collected or a page is empty."""
    rows: list[dict[str, Any]] = []
    offset = 0
    while True:
        page_body = dict(body, pagination={"offset": offset, "pageSize": _PAGE_SIZE})
        page, pagination = _fetch_page(transport, headers, url, page_body)
        rows.extend(page)
        if not page:
            return rows
        total = pagination.get("totalResults")
        if isinstance(total, int) and len(rows) >= total:
            return rows
        offset += len(page)


def _fetch_page(
    transport: Transport,
    headers: Mapping[str, str],
    url: str,
    body: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """One report page: raise on failures, else return its rows and pagination block."""
    try:
        status, text = transport(url, headers, json.dumps(body).encode("utf-8"))
    except URLError as exc:
        raise ConnectionError(
            f"Apple Ads report request to {url} could not be reached: {exc.reason}"
        ) from exc
    try:
        payload = json.loads(text)
    except ValueError as exc:
        if not 200 <= status < 300:
            raise _http_error(status, url, text) from exc
        raise ValueError(
            f"Apple Ads report response from {url} is not valid JSON: {exc}"
        ) from exc
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        raise _api_error(status, url, payload["error"])
    if not 200 <= status < 300:
        raise _http_error(status, url, text)
    if not isinstance(payload, dict):
        raise ValueError(
            f"Apple Ads report response from {url} is not the expected JSON object "
            f"with a 'result' envelope (got {type(payload).__name__})"
        )
    result = payload.get("result")
    rows = result.get("rows") if isinstance(result, dict) else None
    if not isinstance(rows, list):
        raise ValueError(
            f"Apple Ads report response from {url} is missing the expected 'result' "
            f"envelope with a 'rows' list; refusing to emit batches"
        )
    pagination = payload.get("pagination")
    return rows, pagination if isinstance(pagination, dict) else {}


def _flatten(
    row: object, definition: AppleAdsStream, single_day: bool, default_day: date
) -> list[dict[str, Any]]:
    """One report row -> zero or more schema-projected daily rows (spec-driven)."""
    spec = definition.spec
    if not isinstance(row, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object report row, "
            f"got {type(row).__name__}"
        )
    metadata = row.get("metadata")
    if not isinstance(metadata, dict):
        raise ValueError(
            f"stream {spec.name!r}: report row is missing its 'metadata' object; "
            f"cannot project the declared identifier columns"
        )
    days: list[tuple[Any, date]] = []
    if single_day:
        # Documented single-day shape: totalMetrics IS that day's row.
        days.append((row.get("totalMetrics"), default_day))
    else:
        granular = row.get("granularMetrics")
        if not isinstance(granular, list):
            raise ValueError(
                f"stream {spec.name!r}: report row from a DAILY request is missing "
                f"its 'granularMetrics' list; cannot derive per-day rows"
            )
        for entry in granular:
            if not isinstance(entry, dict):
                raise ValueError(
                    f"stream {spec.name!r}: expected a granularMetrics object, "
                    f"got {type(entry).__name__}"
                )
            days.append((entry, _parse_day(entry.get("date"), spec.name)))
    return [
        _project({"metadata": metadata, "metrics": metrics}, day, spec)
        for metrics, day in days
    ]


def _parse_day(raw: object, stream: str) -> date:
    """A granular entry's calendar day; a missing or broken date raises naming it."""
    if not isinstance(raw, str):
        raise ValueError(
            f"stream {stream!r}: declared field '{_EVENT_DATE}' missing from the "
            f"response (no granular 'date'); the source schema has drifted "
            f"(field dropped or renamed?)"
        )
    try:
        return date.fromisoformat(raw.strip())
    except ValueError as exc:
        raise ValueError(
            f"stream {stream!r}: field '{_EVENT_DATE}' has an unparseable date {raw!r}"
        ) from exc


def _project(roots: dict[str, Any], day: date, spec: StreamSpec) -> dict[str, Any]:
    """Project one (metadata, metrics) pair onto exactly ``spec.schema``.

    Spec-driven: every declared column is read from its source path and
    missing columns raise naming stream and field before any batch; columns
    the response adds beyond the schema are never read.
    """
    row: dict[str, Any] = {}
    sources = _COLUMN_SOURCES[spec.name]
    for field in spec.schema:
        if field.name == _EVENT_DATE:
            row[_EVENT_DATE] = day
            continue
        path = sources[field.name]
        current: Any = roots
        for key in path:
            if not isinstance(current, dict) or key not in current:
                raise ValueError(
                    f"stream {spec.name!r}: declared field {field.name!r} missing from "
                    f"the response (no {'.'.join(path)}); the source schema has "
                    f"drifted (field dropped or renamed?)"
                )
            current = current[key]
        row[field.name] = _coerce(field, current, spec.name)
    return row


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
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
    if pa.types.is_string(field_type) and not isinstance(value, str):
        raise ValueError(
            f"stream {stream!r}: field {field.name!r} must be a string, "
            f"got {type(value).__name__}"
        )
    return value


def _in_window(day: date, window: ExtractWindow) -> bool:
    """Exact half-open re-check: emit iff the day's UTC midnight is inside the window."""
    midnight = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
    return window.start <= midnight < window.end


def _api_error(status: int, url: str, error: Mapping[str, Any]) -> AppleAdsApiError:
    """Build an actionable error from the report response's ``error`` envelope."""
    code = error.get("code") or "unknown"
    message = error.get("message") or "no error message reported"
    return AppleAdsApiError(
        f"Apple Ads report request to {url} failed with HTTP {status} "
        f"({_status_hint(status)}): {code}: {message}"
    )


def _http_error(status: int, url: str, text: str) -> Exception:
    """HTTP-level failure with status, endpoint, and a body snippet."""
    snippet = " ".join(text.split())[:200]
    message = (
        f"Apple Ads report request to {url} failed with HTTP {status} "
        f"({_status_hint(status)})"
    )
    if snippet:
        message = f"{message}: {snippet}"
    if status in (401, 403):
        return PermissionError(message)
    return RuntimeError(message)


def _status_hint(status: int) -> str:
    return _STATUS_HINTS.get(status, "report request failed")


def _stdlib_transport(url: str, headers: Mapping[str, str], body: bytes) -> tuple[int, str]:
    """Default transport: one stdlib POST returning ``(status, text)``."""
    request = Request(url, data=body, headers=dict(headers), method="POST")
    try:
        with urlopen(request, timeout=30) as response:  # noqa: S310 - fixed API host
            return response.status, response.read().decode("utf-8", errors="replace")
    except HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> list[pa.RecordBatch]:
    """Flush sorted rows in fixed-size batches matching ``spec.schema``."""
    return [
        pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
        for start in range(0, len(rows), _BATCH_ROWS)
    ]
