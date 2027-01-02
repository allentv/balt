"""Facebook Marketing source connector: window-bounded object metadata over HTTP.

Reads three Graph API object-metadata edges (never the insights edge, which
belongs to the ``facebook_ads`` connector):

- ``GET https://graph.facebook.com/v27.0/act_<ad_account_id>/customaudiences``
  — custom audiences, windowed on ``time_created`` (epoch seconds);
- ``GET https://graph.facebook.com/v27.0/act_<ad_account_id>/adsets``
  — ad sets, windowed on ``created_time`` (ISO 8601);
- ``GET https://graph.facebook.com/v27.0/act_<ad_account_id>/ads`` with
  ``creative{id,name,status,title,body,object_type}`` field expansion —
  creative usage rows keyed on the owning ad's ``created_time`` (the
  ``AdCreative`` object has no creation timestamp of its own).

Every request carries ``Authorization: Bearer <access_token>`` (a Meta OAuth
token acquired outside the connector — never minted or refreshed here), an
explicit ``fields`` list mirroring exactly the declared schema, and ``limit``
at the page size; pages are followed through ``paging.next`` until it is
absent. The window is applied purely client-side: an object is emitted iff
its creation timestamp lies in the exact half-open ``[start, end)`` interval
derived only from the ``ExtractWindow`` (never wall clock), so creation-time
windowing stays deterministic — edits to an object never move it between
windows.

Authentication and account come from constructor arguments falling back to
the ``BALT_FACEBOOK_MARKETING_ACCESS_TOKEN`` and
``BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID`` environment variables (distinct
from the archived ``facebook_ads`` connector's ``BALT_FACEBOOK_*`` variables
so the two connectors configure independently); values load through the
``FacebookMarketingSettings`` class (``pydantic-settings``) whose field
descriptions name each variable. HTTP uses the standard library behind an
injectable ``transport=`` seam, so core stays pyarrow-only and tests never
touch the network.

Projection is spec-driven: undeclared response fields are dropped, and a
declared field missing from a row of a successful response raises naming the
stream and the field before any batch is emitted. Pages are fully buffered,
ordered by ``event_date`` ascending with the entity id as tie-breaker, then
batched at 10,000 rows, so a failed page aborts with zero batches and
repeated extraction of an unchanged window is identical.
"""

import json
import logging
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.facebook_marketing.schemas import (
    AD_SETS_SPEC,
    CREATIVES_SPEC,
    CUSTOM_AUDIENCES_SPEC,
)
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "FacebookMarketingApiError",
    "FacebookMarketingConnector",
    "FacebookMarketingSettings",
    "FacebookMarketingStream",
    "Transport",
]

_ACCESS_TOKEN_ENV = "BALT_FACEBOOK_MARKETING_ACCESS_TOKEN"
_AD_ACCOUNT_ID_ENV = "BALT_FACEBOOK_MARKETING_AD_ACCOUNT_ID"
_ENDPOINT = "https://graph.facebook.com"
_API_VERSION = "v27.0"
_PAGE_SIZE = 100
_BATCH_ROWS = 10_000
_EVENT_DATE = "event_date"
_CREATED_AT = "created_at"

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so Graph ``error`` objects can be surfaced first.
"""


class FacebookMarketingApiError(Exception):
    """A Graph API ``error`` object: carries type, code, and message."""


class FacebookMarketingSettings(BaseSettings):
    """Facebook Marketing credentials loaded from the ``BALT_FACEBOOK_MARKETING_*`` environment.

    ``FacebookMarketingSettings()`` reads the environment with no other
    arguments; the connector composes explicit constructor arguments on top
    (init values win over the environment). Every field description names its
    exact environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_FACEBOOK_MARKETING_")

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
            "Ad account id used as 'act_<id>' in every edge path, with or without "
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
            f"no Facebook Marketing {label}: pass {ctor}=... to the constructor or set {env_var}"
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
class FacebookMarketingStream:
    """Binds a declared stream schema to one Graph edge and its creation field.

    ``edge`` is the account sub-path (e.g. ``adsets``); ``creation_field`` is
    the top-level source key holding the creation timestamp that anchors the
    window (emitted as ``created_at``); ``column_map`` maps every other
    declared column to its source key (dotted keys read inside the ``creative``
    expansion); ``id_columns`` break sort ties after ``event_date``.
    """

    spec: StreamSpec
    edge: str
    creation_field: str
    column_map: tuple[tuple[str, str], ...]
    id_columns: tuple[str, ...]

    @property
    def sources(self) -> tuple[tuple[str, str], ...]:
        """Every declared column (except the derived ``event_date``) and its source key."""
        return (*self.column_map, (_CREATED_AT, self.creation_field))

    @property
    def api_fields(self) -> str:
        """The ``fields`` query value: exactly the declared source keys.

        Dotted keys (``creative.id``) collapse into one expansion group
        (``creative{id,...}``), mirroring the declared schema back to the API.
        """
        groups: dict[str, list[str]] = {}
        order: list[str] = []
        for _, source in self.sources:
            top, dot, sub = source.partition(".")
            if top not in groups:
                groups[top] = []
                order.append(top)
            if dot and sub not in groups[top]:
                groups[top].append(sub)
        return ",".join(
            top if not groups[top] else f"{top}{{{','.join(groups[top])}}}"
            for top in order
        )


_STREAMS: tuple[FacebookMarketingStream, ...] = (
    FacebookMarketingStream(
        spec=CUSTOM_AUDIENCES_SPEC,
        edge="customaudiences",
        creation_field="time_created",
        column_map=(
            ("audience_id", "id"),
            ("audience_name", "name"),
            ("description", "description"),
            ("subtype", "subtype"),
            ("audience_size", "audience_size"),
        ),
        id_columns=("audience_id",),
    ),
    FacebookMarketingStream(
        spec=AD_SETS_SPEC,
        edge="adsets",
        creation_field="created_time",
        column_map=(
            ("ad_set_id", "id"),
            ("ad_set_name", "name"),
            ("campaign_id", "campaign_id"),
            ("configured_status", "configured_status"),
        ),
        id_columns=("ad_set_id",),
    ),
    FacebookMarketingStream(
        spec=CREATIVES_SPEC,
        edge="ads",
        creation_field="created_time",
        column_map=(
            ("creative_id", "creative.id"),
            ("ad_id", "id"),
            ("creative_name", "creative.name"),
            ("status", "creative.status"),
            ("title", "creative.title"),
            ("body", "creative.body"),
            ("object_type", "creative.object_type"),
        ),
        id_columns=("creative_id", "ad_id"),
    ),
)

_BY_NAME: dict[str, FacebookMarketingStream] = {
    binding.spec.name: binding for binding in _STREAMS
}


class FacebookMarketingConnector:
    """Extract window-bounded Facebook Marketing object metadata from the Graph API.

    Three fixed streams are declared up front (``custom_audiences``,
    ``ad_sets``, and ``creatives``). Credentials come from constructor
    arguments, falling back to the ``BALT_FACEBOOK_MARKETING_*`` environment
    variables, and are resolved when ``extract()`` is called. ``transport``
    swaps the stdlib HTTP call for a test double.
    """

    name = "facebook-marketing"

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

    def streams(self) -> tuple[StreamSpec, ...]:
        return tuple(binding.spec for binding in _STREAMS)

    def extract(self, stream: str, window: ExtractWindow) -> Iterator[pa.RecordBatch]:
        logger = logging.getLogger(__name__)
        logger.info("extract stream=%s window=%s..%s", stream, window.start, window.end)
        definition = self._resolve(stream)
        token, account_id = self._config()
        transport = _stdlib_transport if self._transport is None else self._transport
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        params = {"fields": definition.api_fields, "limit": str(_PAGE_SIZE)}
        url = (
            f"{_ENDPOINT}/{_API_VERSION}/act_{account_id}/{definition.edge}"
            f"?{urlencode(params)}"
        )
        # The whole window is buffered before the first batch: a failed page or
        # a drifted row raises here and can never emit partial results.
        rows = _fetch_window(transport, url, headers, definition, window)
        rows.sort(
            key=lambda row: (row[_EVENT_DATE],)
            + tuple(row[column] or "" for column in definition.id_columns)
        )
        return iter(_batches(rows, definition.spec))

    def _resolve(self, stream: str) -> FacebookMarketingStream:
        try:
            return _BY_NAME[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(_BY_NAME)}"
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
            settings = FacebookMarketingSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc
        # Normalized without the act_ prefix; the edge URL re-adds it.
        return settings.access_token, settings.ad_account_id.removeprefix("act_")


def _fetch_window(
    transport: Transport,
    url: str,
    headers: Mapping[str, str],
    definition: FacebookMarketingStream,
    window: ExtractWindow,
) -> list[dict[str, Any]]:
    """Page through the edge, project rows, and keep only ``[start, end)`` rows."""
    rows: list[dict[str, Any]] = []
    while True:
        records, next_url = _fetch_page(transport, url, headers)
        for record in records:
            row = _parse_record(record, definition)
            created = row[_CREATED_AT]
            # Exact half-open check on the creation timestamp: creation time is
            # stable, so reruns of an unchanged window select identical rows.
            if window.start <= created < window.end:
                rows.append(row)
        if next_url is None:
            return rows
        url = next_url


def _fetch_page(
    transport: Transport, url: str, headers: Mapping[str, str]
) -> tuple[list[Any], str | None]:
    """Fetch one edge page; return its records and the ``paging.next`` URL.

    Raises before returning on Graph ``error`` objects (surfaced first, since
    the API reports them alongside 4xx statuses), HTTP-level failures, and
    payloads that are not the expected JSON object with a ``data`` list.
    """
    try:
        status, body = transport(url, headers)
    except URLError as exc:
        raise ConnectionError(
            f"facebook marketing request to {url} could not be reached: {exc.reason}"
        ) from exc
    try:
        payload = json.loads(body)
    except ValueError as exc:
        if not 200 <= status < 300:
            raise _http_error(status, url, body) from exc
        raise ValueError(
            f"facebook marketing response from {url} is not valid JSON: {exc}"
        ) from exc
    if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
        raise _graph_error(payload["error"], url)
    if not 200 <= status < 300:
        raise _http_error(status, url, body)
    if not isinstance(payload, dict):
        raise ValueError(
            f"facebook marketing response from {url} is not the expected JSON "
            f"object with a 'data' list (got {type(payload).__name__})"
        )
    records = payload.get("data")
    if not isinstance(records, list):
        raise ValueError(
            f"facebook marketing response from {url} is not the expected JSON "
            "object with a 'data' list"
        )
    next_url: str | None = None
    paging = payload.get("paging")
    if isinstance(paging, dict):
        candidate = paging.get("next")
        if isinstance(candidate, str) and candidate:
            next_url = candidate
    return records, next_url


def _graph_error(error: object, url: str) -> FacebookMarketingApiError:
    """Build an actionable error from a Graph API ``error`` object."""
    details = error if isinstance(error, dict) else {}
    error_type = details.get("type") or "unknown"
    code = details.get("code", "unknown")
    message = details.get("message") or "no error message reported"
    return FacebookMarketingApiError(
        f"facebook marketing request to {url} failed: {error_type} code {code}: {message}"
    )


def _http_error(status: int, url: str, body: bytes) -> Exception:
    """HTTP-level failure with status, endpoint, and a body snippet."""
    snippet = " ".join(body.decode("utf-8", errors="replace").split())[:200]
    message = f"facebook marketing request to {url} failed with HTTP {status}"
    if snippet:
        message = f"{message}: {snippet}"
    if status in (401, 403):
        return PermissionError(message)
    return RuntimeError(message)


def _parse_record(record: object, definition: FacebookMarketingStream) -> dict[str, Any]:
    """Project one edge row onto exactly ``spec.schema`` (spec-driven)."""
    spec = definition.spec
    if not isinstance(record, dict):
        raise ValueError(
            f"stream {spec.name!r}: expected a JSON object row, "
            f"got {type(record).__name__}"
        )
    row: dict[str, Any] = {}
    for column, source in definition.sources:
        present, value = _lookup(record, source)
        if not present:
            raise ValueError(
                f"stream {spec.name!r}: declared field {column!r} (source key "
                f"{source!r}) is missing from the response; the source schema has "
                "drifted (field dropped or renamed?)"
            )
        field = spec.schema.field(column)
        coerced = _coerce(field, value, spec.name)
        row[column] = coerced
        if column == _CREATED_AT:
            if coerced is None:
                raise ValueError(
                    f"stream {spec.name!r}: field {column!r} is null; the creation "
                    "timestamp anchors the window and cannot be empty"
                )
            row[_EVENT_DATE] = coerced.date()
    return row


def _lookup(record: Mapping[str, Any], source: str) -> tuple[bool, Any]:
    """Read ``source`` (``top`` or ``top.sub``) from ``record``; report presence."""
    top, dot, sub = source.partition(".")
    if top not in record:
        return False, None
    value = record[top]
    if dot:
        if not isinstance(value, dict) or sub not in value:
            return False, None
        return True, value[sub]
    return True, value


def _coerce(field: pa.Field, value: Any, stream: str) -> Any:
    """Convert one JSON value to its declared Arrow type, or fail naming the field."""
    if value is None:
        return None
    field_type = field.type
    if pa.types.is_timestamp(field_type):
        return _parse_timestamp(value, stream, field.name)
    if pa.types.is_integer(field_type):
        if isinstance(value, bool):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not an integer: {value!r}"
            )
        try:
            return int(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} is not an integer: {value!r}"
            ) from exc
    if pa.types.is_string(field_type):
        if not isinstance(value, str):
            raise ValueError(
                f"stream {stream!r}: field {field.name!r} expected a string, "
                f"got {type(value).__name__}"
            )
        return value
    return value


def _parse_timestamp(value: Any, stream: str, column: str) -> datetime:
    """Parse epoch seconds or an ISO 8601 string into a tz-aware UTC datetime."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError(
            f"stream {stream!r}: field {column!r} expected an epoch-seconds number or "
            f"an ISO 8601 timestamp, got {type(value).__name__}"
        )
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(value, UTC)  # epoch seconds
        except (OverflowError, OSError, ValueError) as exc:
            raise ValueError(
                f"stream {stream!r}: field {column!r} has an unparseable epoch "
                f"timestamp {value!r}"
            ) from exc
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


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> list[pa.RecordBatch]:
    """Flush sorted rows in fixed-size batches matching ``spec.schema``."""
    return [
        pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
        for start in range(0, len(rows), _BATCH_ROWS)
    ]
