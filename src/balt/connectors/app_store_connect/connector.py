"""App Store Connect source connector: window-bounded Sales and Trends reports.

Reads daily Summary Sales and Subscription reports from Apple's synchronous
sales reports endpoint:

``GET https://api.appstoreconnect.apple.com/v1/salesReports``

with one request per UTC calendar day spanned by the window:
``filter[reportDate]=YYYY-MM-DD`` (URL-encoded), ``filter[frequency]=DAILY``,
the stream's own ``filter[reportType]``/``filter[reportSubType]``/
``filter[version]`` (``SALES``/``SUMMARY``/``1_0`` for ``sales``,
``SUBSCRIPTION``/``SUMMARY``/``1_3`` for ``subscriptions``), and the required
``filter[vendorNumber]``, sent with ``Accept: application/a-gzip``. Bodies are
gzipped, header-labeled TSV — gzip is sniffed by its ``1f 8b`` magic rather
than trusted from headers — and projected by header label onto exactly the
declared columns. A ``404`` for a date means no report is published for that
date yet (daily reports publish after midnight Pacific) and contributes zero
rows. Dates and the exact half-open ``[start, end)`` row filter derive only
from the ``ExtractWindow`` — never the wall clock — and every requested date
is buffered before the first batch, so a failed date emits nothing.

Authentication mints an ES256 JWT per extract from the account's ``.p8``
private key (``kid`` in the token header, ``iss`` = issuer id,
``aud = appstoreconnect-v1``, ``exp`` at most 1200 s after ``iat``) because
Apple tokens cannot outlive 20 minutes and cannot be pre-minted; signing
needs the optional ``app-store-connect`` extra (``balt-etl[app-store-connect]``,
lazily imported per ADR 0003). Configuration comes from constructor
arguments falling back to ``BALT_APP_STORE_CONNECT_ISSUER_ID``,
``BALT_APP_STORE_CONNECT_KEY_ID``,
``BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH`` and
``BALT_APP_STORE_CONNECT_VENDOR_NUMBER``; no credentials are ever hardcoded.
HTTP uses the standard library behind an injectable ``transport=`` seam, and
environment configuration loads through a ``pydantic-settings``
``BaseSettings`` class (``AppStoreConnectSettings``) whose field descriptions
name each variable.
"""

import csv
import gzip
import io
import json
import logging
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pyarrow as pa
from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from balt.connectors.app_store_connect.schemas import SALES_SPEC, SUBSCRIPTIONS_SPEC
from balt.contracts import ExtractWindow, StreamSpec

__all__ = [
    "AppStoreConnectConnector",
    "AppStoreConnectSettings",
    "AppStoreConnectStream",
    "Transport",
]

_ENDPOINT = "https://api.appstoreconnect.apple.com/v1/salesReports"
_BATCH_ROWS = 10_000
_GZIP_MAGIC = b"\x1f\x8b"
_TOKEN_TTL_SECONDS = 1200  # Apple caps exp at 20 minutes after iat
_REPORT_DATE = "report_date"
_EVENT_DATE = "event_date"
_BEGIN_DATE = "Begin Date"

_ISSUER_ID_ENV = "BALT_APP_STORE_CONNECT_ISSUER_ID"
_KEY_ID_ENV = "BALT_APP_STORE_CONNECT_KEY_ID"
_PRIVATE_KEY_PATH_ENV = "BALT_APP_STORE_CONNECT_PRIVATE_KEY_PATH"
_VENDOR_NUMBER_ENV = "BALT_APP_STORE_CONNECT_VENDOR_NUMBER"

Transport = Callable[[str, Mapping[str, str]], tuple[int, bytes]]
"""Performs one GET ``url`` with ``headers`` and returns ``(status, raw body)``.

Connection-level failures raise ``urllib.error.URLError``; non-2xx statuses
come back as status codes so JSON:API error documents can be surfaced first.
"""


class AppStoreConnectSettings(BaseSettings):
    """App Store Connect credentials loaded from the ``BALT_APP_STORE_CONNECT_*`` env.

    ``AppStoreConnectSettings()`` reads the environment with no other
    arguments; the connector composes explicit constructor arguments on top
    (init values win over the environment). Every field description names its
    exact environment variable so the settings surface in IDEs.
    """

    model_config = SettingsConfigDict(env_prefix="BALT_APP_STORE_CONNECT_")

    issuer_id: str = Field(
        min_length=1,
        description=(
            "App Store Connect API issuer id (Users and Access -> Integrations), "
            f"the JWT 'iss' claim; environment variable {_ISSUER_ID_ENV}."
        ),
    )
    key_id: str = Field(
        min_length=1,
        description=(
            "App Store Connect API key id carried in the JWT 'kid' header; "
            f"environment variable {_KEY_ID_ENV}."
        ),
    )
    private_key_path: str = Field(
        min_length=1,
        description=(
            "Filesystem path to the account's .p8 ES256 private key, read at "
            f"extract time; environment variable {_PRIVATE_KEY_PATH_ENV}."
        ),
    )
    vendor_number: str = Field(
        min_length=1,
        description=(
            "App Store vendor number required by filter[vendorNumber]; "
            f"environment variable {_VENDOR_NUMBER_ENV}."
        ),
    )


# Pydantic validation errors name fields; operators need the full variable.
_SETTING_HINTS = {
    "issuer_id": ("issuer id", "issuer_id", _ISSUER_ID_ENV),
    "key_id": ("key id", "key_id", _KEY_ID_ENV),
    "private_key_path": ("private key path", "private_key_path", _PRIVATE_KEY_PATH_ENV),
    "vendor_number": ("vendor number", "vendor_number", _VENDOR_NUMBER_ENV),
}


def _settings_error(exc: ValidationError) -> ValueError:
    problems = []
    for error in exc.errors():
        loc = error["loc"] or ("settings",)
        label, ctor, env_var = _SETTING_HINTS.get(
            str(loc[-1]), ("settings", "settings", str(loc[-1]))
        )
        problems.append(
            f"no App Store Connect {label}: pass {ctor}=... to the constructor "
            f"or set {env_var}"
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
class AppStoreConnectStream:
    """Binds a declared stream schema to one salesReports filter combination."""

    spec: StreamSpec
    report_type: str
    report_subtype: str
    frequency: str
    version: str


_DEFAULT_STREAMS: tuple[AppStoreConnectStream, ...] = (
    AppStoreConnectStream(
        spec=SALES_SPEC,
        report_type="SALES",
        report_subtype="SUMMARY",
        frequency="DAILY",
        version="1_0",
    ),
    AppStoreConnectStream(
        spec=SUBSCRIPTIONS_SPEC,
        report_type="SUBSCRIPTION",
        report_subtype="SUMMARY",
        frequency="DAILY",
        version="1_3",
    ),
)


class AppStoreConnectConnector:
    """Extract window-bounded App Store sales and subscription daily reports.

    Two fixed streams are declared up front (``sales`` and ``subscriptions``).
    Credentials come from constructor arguments, falling back to the
    ``BALT_APP_STORE_CONNECT_*`` environment variables, and are resolved when
    ``extract()`` is called; the ``.p8`` key file is read per extract so key
    rotation is a file swap.
    """

    name = "app_store_connect"

    def __init__(
        self,
        issuer_id: str | None = None,
        key_id: str | None = None,
        private_key_path: str | None = None,
        vendor_number: str | None = None,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._issuer_id = issuer_id
        self._key_id = key_id
        self._private_key_path = private_key_path
        self._vendor_number = vendor_number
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
        token = _mint_token(settings.issuer_id, settings.key_id, settings.private_key_path)
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/a-gzip"}
        # Buffer every requested date before the first batch: a failed date, a
        # JSON error body, or a drifted header raises here and emits nothing.
        rows: list[dict[str, Any]] = []
        for day in _window_days(window):
            body = _fetch_report(transport, definition, settings.vendor_number, day, headers)
            if body is None:  # 404: no report published for this date yet
                continue
            rows.extend(_parse_report(body, definition.spec, window))
        spec = definition.spec
        # Deterministic total order: report day first, then the remaining
        # declared columns in declaration order with NULL before any value.
        sort_fields = [_REPORT_DATE, *(n for n in spec.schema.names if n != _REPORT_DATE)]
        rows.sort(key=lambda row: _normalized_key(row, sort_fields))
        return iter(_batches(rows, spec))

    def _resolve(self, stream: str) -> AppStoreConnectStream:
        try:
            return self._by_name[stream]
        except KeyError:
            raise KeyError(
                f"unknown stream {stream!r}; configured streams: {sorted(self._by_name)}"
            ) from None

    def _config(self) -> AppStoreConnectSettings:
        # Explicit constructor arguments are init kwargs, which pydantic-settings
        # ranks above the environment; None means "not provided".
        overrides = {
            name: value
            for name, value in (
                ("issuer_id", self._issuer_id),
                ("key_id", self._key_id),
                ("private_key_path", self._private_key_path),
                ("vendor_number", self._vendor_number),
            )
            if value is not None
        }
        try:
            return AppStoreConnectSettings(**overrides)
        except ValidationError as exc:
            raise _settings_error(exc) from exc


def _mint_token(issuer_id: str, key_id: str, private_key_path: str) -> str:
    """Mint a per-extract ES256 JWT for the salesReports endpoint (ADR 0003)."""
    try:
        import jwt
    except ImportError as exc:
        raise ImportError(
            "the app_store_connect connector requires the optional "
            "'app-store-connect' extra; install it with "
            'pip install "balt-etl[app-store-connect]"'
        ) from exc
    try:
        private_key = Path(private_key_path).read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(
            f"could not read the App Store Connect .p8 private key at "
            f"{private_key_path!r}: {exc.strerror or exc}"
        ) from exc
    # Token freshness only: window bounds never read the wall clock.
    issued_at = datetime.now(UTC)
    claims = {
        "iss": issuer_id,
        "iat": issued_at,
        "exp": issued_at + timedelta(seconds=_TOKEN_TTL_SECONDS),
        "aud": "appstoreconnect-v1",
    }
    try:
        return jwt.encode(
            claims, private_key, algorithm="ES256", headers={"kid": key_id, "typ": "JWT"}
        )
    except Exception as exc:
        # Never echo key material — only the path and the backend's reason.
        raise ValueError(
            f"could not sign the App Store Connect token with the key file "
            f"{private_key_path!r}: {exc}"
        ) from exc


def _window_days(window: ExtractWindow) -> Iterator[date]:
    """UTC calendar days spanned by the window, end boundary day included.

    The end boundary day is fetched but its rows are excluded by the exact
    half-open filter in ``_parse_report``; a day whose UTC midnight lies
    outside ``[start, end)`` never reaches the output.
    """
    day = window.start.astimezone(UTC).date()
    last = window.end.astimezone(UTC).date()
    while day <= last:
        yield day
        day += timedelta(days=1)


def _report_url(definition: AppStoreConnectStream, vendor_number: str, day: date) -> str:
    """Build one per-date salesReports URL with bracketed, encoded filters."""
    params = {
        "filter[reportDate]": day.isoformat(),
        "filter[frequency]": definition.frequency,
        "filter[reportType]": definition.report_type,
        "filter[reportSubType]": definition.report_subtype,
        "filter[version]": definition.version,
        "filter[vendorNumber]": vendor_number,
    }
    return f"{_ENDPOINT}?{urlencode(params)}"


def _fetch_report(
    transport: Transport,
    definition: AppStoreConnectStream,
    vendor_number: str,
    day: date,
    headers: Mapping[str, str],
) -> bytes | None:
    """Fetch one report day; ``None`` means 404 — no report for that date."""
    url = _report_url(definition, vendor_number, day)
    try:
        status, body = transport(url, headers)
    except URLError as exc:
        raise ConnectionError(
            f"App Store Connect sales report request for {day.isoformat()} to {url} "
            f"could not be reached: {exc.reason}"
        ) from exc
    if status == 404:
        return None  # unpublished/empty day: zero rows, never an error
    if not 200 <= status < 300:
        raise _http_error(status, url, body)
    return body


def _jsonapi_error(body: bytes) -> str | None:
    """First ``errors[].title``/``detail`` of Apple's JSON:API document, if any."""
    try:
        payload = json.loads(body)
    except ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    errors = payload.get("errors")
    if not isinstance(errors, list) or not errors or not isinstance(errors[0], dict):
        return None
    first = errors[0]
    title = first.get("title")
    detail = first.get("detail")
    parts = [part for part in (title, detail) if isinstance(part, str)]
    return ": ".join(parts) or None


def _http_error(status: int, url: str, body: bytes) -> Exception:
    """HTTP-level failure with status, endpoint, and a body snippet."""
    message = f"App Store Connect sales report request to {url} failed with HTTP {status}"
    jsonapi = _jsonapi_error(body)
    if jsonapi is not None:
        message = f"{message}: {jsonapi}"
    else:
        snippet = " ".join(body.decode("utf-8", errors="replace").split())[:200]
        if snippet:
            message = f"{message}: {snippet}"
    if status in (401, 403):
        return PermissionError(message)
    return RuntimeError(message)


def _decompress(body: bytes, spec: StreamSpec) -> str:
    """Sniff the ``1f 8b`` gzip magic (never the headers) and decode to text."""
    gzipped = body[:2] == _GZIP_MAGIC
    payload = body
    if gzipped:
        try:
            payload = gzip.decompress(body)
        except OSError as exc:
            raise ValueError(
                f"stream {spec.name!r}: report payload carries the gzip magic "
                f"1f 8b but is not a valid gzip stream: {exc}"
            ) from exc
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        kind = "gzip-compressed" if gzipped else "plain"
        raise ValueError(
            f"stream {spec.name!r}: report payload is {kind} but not UTF-8 text: {exc}"
        ) from exc


def _column_desc(label: str, field: pa.Field) -> str:
    """Name a declared column the way an operator knows it (label, then field)."""
    if label == field.name:
        return f"{label!r}"
    return f"{label!r} (field {field.name!r})"


def _parse_report(body: bytes, spec: StreamSpec, window: ExtractWindow) -> list[dict[str, Any]]:
    """Parse one report into rows projected onto ``spec.schema``, filtered to ``[start, end)``."""
    text = _decompress(body, spec)
    if "\t" not in text.partition("\n")[0]:
        preview = " ".join(text.split())[:120]
        detail = f": {preview}" if preview else ""
        raise ValueError(
            f"stream {spec.name!r}: report payload is not a tab-separated report{detail}"
        )
    reader = csv.DictReader(io.StringIO(text), delimiter="\t")
    fieldnames = reader.fieldnames or []
    for field in spec.schema:
        if field.name == _EVENT_DATE:
            continue  # derived from report_date, never a TSV column
        label = _BEGIN_DATE if field.name == _REPORT_DATE else field.name
        if label not in fieldnames:
            raise ValueError(
                f"stream {spec.name!r}: report header is missing declared column "
                f"{_column_desc(label, field)}; the source schema has drifted"
            )
    rows: list[dict[str, Any]] = []
    for raw in reader:
        row = _parse_row(raw, spec)
        # Exact half-open re-check: the per-date fetch is inclusive server-side;
        # keep a row iff its report day's UTC midnight lies inside the window.
        boundary = datetime.combine(row[_REPORT_DATE], time.min, tzinfo=UTC)
        if window.start <= boundary < window.end:
            rows.append(row)
    return rows


def _parse_row(raw: Mapping[str, Any], spec: StreamSpec) -> dict[str, Any]:
    """Project one TSV row onto exactly ``spec.schema`` (spec-driven by label)."""
    row: dict[str, Any] = {}
    for field in spec.schema:
        if field.name == _EVENT_DATE:
            continue  # derived from report_date after the loop
        label = _BEGIN_DATE if field.name == _REPORT_DATE else field.name
        value = raw.get(label)
        if value is None or value == "":
            if field.nullable:
                row[field.name] = None
                continue
            raise ValueError(
                f"stream {spec.name!r}: declared column {_column_desc(label, field)} "
                f"is empty in a report row; non-nullable columns are never NULL-filled"
            )
        if field.name == _REPORT_DATE:
            row[field.name] = _parse_report_date(value, spec, label, field)
            continue
        if pa.types.is_floating(field.type):
            try:
                row[field.name] = float(value)
            except ValueError as exc:
                raise ValueError(
                    f"stream {spec.name!r}: declared column {_column_desc(label, field)} "
                    f"is not numeric: {value!r}"
                ) from exc
            continue
        row[field.name] = value
    if spec.schema.get_field_index(_EVENT_DATE) >= 0:
        row[_EVENT_DATE] = row[_REPORT_DATE]  # derived event day / partition column
    return row


def _parse_report_date(value: str, spec: StreamSpec, label: str, field: pa.Field) -> date:
    """Parse the report day from ``MM/DD/YYYY`` into the date32 column."""
    try:
        return datetime.strptime(value.strip(), "%m/%d/%Y").date()
    except ValueError as exc:
        raise ValueError(
            f"stream {spec.name!r}: declared column {_column_desc(label, field)} has an "
            f"unparseable report date {value!r} (expected MM/DD/YYYY)"
        ) from exc


def _normalized_key(
    row: Mapping[str, Any], fields: list[str]
) -> tuple[tuple[int, str | date | float], ...]:
    """Sort key ordering NULL before any value without comparing None to str."""
    return tuple((0, "") if row[name] is None else (1, row[name]) for name in fields)


def _batches(rows: list[dict[str, Any]], spec: StreamSpec) -> list[pa.RecordBatch]:
    """Flush sorted rows in fixed-size batches matching ``spec.schema``."""
    return [
        pa.RecordBatch.from_pylist(rows[start : start + _BATCH_ROWS], schema=spec.schema)
        for start in range(0, len(rows), _BATCH_ROWS)
    ]
