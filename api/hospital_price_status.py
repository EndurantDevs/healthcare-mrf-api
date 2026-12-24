# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Cursor-paginated hospital price import status for the control plane."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import time
from collections import OrderedDict
from collections.abc import Mapping
from typing import Any, NamedTuple

from sqlalchemy.exc import SQLAlchemyError

from db.models import db
from process.hospital_hpt_registry import hospital_hpt_registry_groups

_STATUS_ROWS_CACHE: OrderedDict[tuple[int, bool, str], tuple[float, dict[str, dict[str, Any]]]] = OrderedDict()
_STATUS_ROWS_CACHE_MAX_KEYS = 8
_DEFAULT_STATUS_ROWS_CACHE_TTL_SECONDS = 3600.0


class _DbEpochAdapter:
    def __init__(self, database: Any) -> None:
        self._database = database

    def get_bind(self) -> Any:
        """Return the underlying database engine for epoch cache keying."""
        return self._database.engine

    async def execute(self, statement: Any, params: Mapping[str, Any] | None = None) -> Any:
        """Execute a read-only statement through the shared database facade."""
        return await self._database.execute(statement, **(dict(params) if params else {}))


def _status_rows_cache_ttl() -> float:
    raw = os.getenv("HLTHPRT_HOSPITAL_PRICE_STATUS_CACHE_TTL_SECONDS")
    if raw is None:
        return _DEFAULT_STATUS_ROWS_CACHE_TTL_SECONDS
    try:
        return max(0.0, float(raw))
    except ValueError:
        return _DEFAULT_STATUS_ROWS_CACHE_TTL_SECONDS


async def _status_rows_cache_key(include_metadata: bool, ttl_seconds: float) -> tuple[int, bool, str] | None:
    if ttl_seconds <= 0:
        return None
    engine = getattr(db, "engine", None)
    if engine is None or not callable(getattr(db, "execute", None)):
        return None
    from api.serving_epochs import get_domain_serving_epoch

    try:
        epoch = await get_domain_serving_epoch(_DbEpochAdapter(db), "hospital_prices")
    except SQLAlchemyError, OSError:
        return None
    return (id(engine), include_metadata, epoch)


async def _load_status_rows_by_hospital_id(
    *, include_metadata: bool, use_epoch_cache: bool
) -> dict[str, Mapping[str, Any]]:
    ttl_seconds = _status_rows_cache_ttl() if use_epoch_cache else 0.0
    cache_key = await _status_rows_cache_key(include_metadata, ttl_seconds)
    if cache_key is not None:
        cached = _STATUS_ROWS_CACHE.get(cache_key)
        if cached is not None:
            expires_at, rows_by_id = cached
            if time.monotonic() < expires_at:
                _STATUS_ROWS_CACHE.move_to_end(cache_key)
                return rows_by_id
            _STATUS_ROWS_CACHE.pop(cache_key, None)
    status_rows = await db.all(_STATUS_METADATA_SQL if include_metadata else _STATUS_SQL)
    rows_by_hospital_id = {
        str(mapping.get("hospital_id")): dict(mapping)
        for mapping in map(_row_mapping, status_rows)
        if mapping.get("hospital_id")
    }
    if cache_key is not None:
        _STATUS_ROWS_CACHE[cache_key] = (time.monotonic() + ttl_seconds, rows_by_hospital_id)
        _STATUS_ROWS_CACHE.move_to_end(cache_key)
        while len(_STATUS_ROWS_CACHE) > _STATUS_ROWS_CACHE_MAX_KEYS:
            _STATUS_ROWS_CACHE.popitem(last=False)
    return rows_by_hospital_id


def clear_hospital_price_status_cache() -> None:
    """Clear the epoch-keyed in-process hospital price status row cache."""

    _STATUS_ROWS_CACHE.clear()


DEFAULT_HOSPITAL_PRICE_PAGE_SIZE = 50
MAX_HOSPITAL_PRICE_PAGE_SIZE = 200
_CURSOR_PATTERN = re.compile(r"^hospital-[0-9]{6}$")
_ATTEMPT_STATUSES = frozenset(
    {
        "never",
        "queued",
        "running",
        "verified",
        "published",
        "unchanged",
        "failed",
        "superseded",
    }
)
_CMS_V2_ATTESTATION_TEXT = (
    "To the best of its knowledge and belief, the hospital has included all "
    "applicable standard charge information in accordance with the requirements "
    "of 45 CFR 180.50, and the information encoded is true, accurate, and complete "
    "as of the date indicated."
)
_CMS_V3_ATTESTATION_TEXT = (
    "To the best of its knowledge and belief, this hospital has included all "
    "applicable standard charge information in accordance with the requirements "
    "of 45 CFR 180.50, and the information encoded is true, accurate, and complete "
    "as of the date in the file. This hospital has included all payer-specific "
    "negotiated charges in dollars that can be expressed as a dollar amount. For "
    "payer-specific negotiated charges that cannot be expressed as a dollar amount "
    "in the machine-readable file or not knowable in advance, the hospital attests "
    "that the payer-specific negotiated charge is based on a contractual algorithm, "
    "percentage or formula that precludes the provision of a dollar amount and has "
    "provided all necessary information available to the hospital for the public to "
    "be able to derive the dollar amount, including, but not limited to, the specific "
    "fee schedule or components referenced in such percentage, algorithm or formula."
)
_DETECTED_SCHEMA_PROFILE_SQL = f"""
CASE version.attestation_text
  WHEN '{_CMS_V2_ATTESTATION_TEXT}' THEN 'cms-v2'
  WHEN '{_CMS_V3_ATTESTATION_TEXT}' THEN 'cms-v3'
END
""".strip()
_SCHEMA = os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"
if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", _SCHEMA) is None:
    raise RuntimeError("hospital price database schema is invalid")
_STATUS_SQL = f"""
SELECT hospital.hospital_id,
       hospital.facility_anchor_id,
       attempt.attempt_id,
       attempt.status AS attempt_status,
       attempt.started_at,
       attempt.finished_at,
       attempt.error_code,
       current.version_id,
       current.generation,
       current.last_success_at,
       current.service_count,
       current.charge_count,
       current.payer_charge_count,
       current.npi_count,
       current.tax_identity_count,
       version.template_version,
       version.source_format,
       {_DETECTED_SCHEMA_PROFILE_SQL} AS detected_schema_profile,
       version.last_updated_on
  FROM {_SCHEMA}.hospital_price_hospital AS hospital
  LEFT JOIN {_SCHEMA}.hospital_price_current AS current
    ON current.hospital_id = hospital.hospital_id
  LEFT JOIN {_SCHEMA}.hospital_price_import_attempt AS attempt
    ON attempt.hospital_id = current.hospital_id
   AND attempt.attempt_id = current.latest_attempt_id
  LEFT JOIN {_SCHEMA}.hospital_price_version AS version
    ON version.version_id = current.version_id
"""
_STATUS_METADATA_SQL = (
    _STATUS_SQL.replace(
        "version.last_updated_on",
        f"""version.last_updated_on, version.source_hospital_name,
       version.location_count AS source_location_count,
       binding.source_location_ordinal,
       location.location_name,
       location.hospital_address,
       ARRAY(SELECT DISTINCT license.state
             FROM {_SCHEMA}.hospital_price_version_license license
             WHERE license.version_id=version.version_id
             ORDER BY license.state) AS source_license_states""",
    )
    + f"""
  LEFT JOIN {_SCHEMA}.hospital_price_version_hospital AS binding
    ON binding.version_id = current.version_id
   AND binding.hospital_id = hospital.hospital_id
  LEFT JOIN {_SCHEMA}.hospital_price_version_location AS location
    ON location.version_id = binding.version_id
   AND location.location_ordinal = binding.source_location_ordinal
"""
)


def hospital_price_page_limit(value: Any) -> int:
    """Parse and bound one hospital status page limit."""

    if value in (None, ""):
        return DEFAULT_HOSPITAL_PRICE_PAGE_SIZE
    try:
        limit = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("limit must be an integer") from exc
    if limit < 1:
        raise ValueError("limit must be greater than zero")
    return min(limit, MAX_HOSPITAL_PRICE_PAGE_SIZE)


def _row_mapping(row: Any) -> Mapping[str, Any]:
    mapping = getattr(row, "_mapping", row)
    return mapping if isinstance(mapping, Mapping) else {}


def _timestamp_text(value: dt.date | dt.datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _attempt_item(row: Mapping[str, Any]) -> dict[str, Any] | None:
    if not row.get("attempt_id"):
        return None
    return {
        "attempt_id": row["attempt_id"],
        "status": row.get("attempt_status"),
        "started_at": _timestamp_text(row.get("started_at")),
        "finished_at": _timestamp_text(row.get("finished_at")),
        "error_code": row.get("error_code"),
    }


def _publication_item(row: Mapping[str, Any]) -> dict[str, Any] | None:
    if not row.get("version_id"):
        return None
    return {
        "version_id": row["version_id"],
        "template_version": row.get("template_version"),
        "source_format": row.get("source_format"),
        "detected_schema_profile": row.get("detected_schema_profile"),
        "last_updated_on": _timestamp_text(row.get("last_updated_on")),
        "generation": row.get("generation"),
        "last_success_at": _timestamp_text(row.get("last_success_at")),
        "service_count": row.get("service_count"),
        "charge_count": row.get("charge_count"),
        "payer_charge_count": row.get("payer_charge_count"),
        "npi_count": row.get("npi_count"),
        "tax_identity_count": row.get("tax_identity_count"),
    }


def _latest_row(rows: list[Mapping[str, Any]], identity_field: str, timestamp_field: str) -> Mapping[str, Any]:
    candidates = [row for row in rows if row.get(identity_field)]
    return max(
        candidates,
        key=lambda row: row.get(timestamp_field) or dt.datetime.min.replace(tzinfo=dt.UTC),
        default={},
    )


def _status_item(
    hospitals: tuple[Mapping[str, str], ...],
    rows_by_hospital_id: Mapping[str, Mapping[str, Any]],
    include_metadata: bool = False,
) -> dict[str, Any]:
    hospital_by_field = hospitals[0]
    hospital_rows = [rows_by_hospital_id.get(alias["hospital_id"], {}) for alias in hospitals]
    attempt_row = _latest_row(hospital_rows, "attempt_id", "started_at")
    publication_row = _latest_row(hospital_rows, "version_id", "last_success_at")
    status_by_field = {
        "hospital_id": hospital_by_field["hospital_id"],
        "alias_hospital_ids": [alias["hospital_id"] for alias in hospitals[1:]],
        "name": hospital_by_field["name"],
        "cms_hpt_url": hospital_by_field["cms_hpt_url"],
        "facility_anchor_id": next(
            (
                hospital_row.get("facility_anchor_id")
                for hospital_row in hospital_rows
                if hospital_row.get("facility_anchor_id")
            ),
            None,
        ),
        "latest_attempt": _attempt_item(attempt_row),
        "publication": _publication_item(publication_row),
    }
    if include_metadata:
        status_by_field["metadata"] = _source_location_metadata(publication_row)
    return status_by_field


def _source_location_metadata(row: Mapping[str, Any]) -> dict[str, Any]:
    """Expose only a stored hospital-to-location binding, never a source cross product."""

    is_published = bool(row.get("version_id"))
    is_bound = (
        is_published
        and type(row.get("source_location_ordinal")) is int
        and row["source_location_ordinal"] >= 0
        and type(row.get("source_location_count")) is int
        and row["source_location_ordinal"] < row["source_location_count"]
        and isinstance(row.get("hospital_address"), str)
        and bool(row["hospital_address"].strip())
    )
    return {
        "source_hospital_name": row.get("source_hospital_name") if is_published else None,
        "source_location_count": row.get("source_location_count") if is_published else None,
        "source_license_states": list(row.get("source_license_states") or []) if is_published else [],
        "location_binding_status": "bound" if is_bound else "unresolved" if is_published else "unpublished",
        "source_location_ordinal": row["source_location_ordinal"] if is_bound else None,
        "location_name": row.get("location_name") if is_bound else None,
        "hospital_address": row["hospital_address"] if is_bound else None,
    }


def _item_status(item: Mapping[str, Any]) -> str:
    attempt = item.get("latest_attempt")
    if isinstance(attempt, Mapping) and attempt.get("status"):
        return str(attempt["status"])
    return "never"


def _is_status_match(item: Mapping[str, Any], status: str | None) -> bool:
    if status is None:
        return True
    if status == "unpublished":
        return item.get("publication") is None
    if status == "succeeded":
        return item.get("publication") is not None
    return _item_status(item) == status


def _is_registry_group_match(
    hospitals: tuple[Mapping[str, str], ...],
    normalized_query: str,
    *,
    identity_query_only: bool,
) -> bool:
    if not normalized_query:
        return True
    fields = ("hospital_id", "name") if identity_query_only else None
    registry_values = (
        (hospital.get(field, "") for field in fields) if fields is not None else hospital.values()
        for hospital in hospitals
    )
    return (
        normalized_query
        in "\n".join(value for hospital_values in registry_values for value in hospital_values).casefold()
    )


def _summary(hospital_statuses: list[dict[str, Any]]) -> dict[str, Any]:
    count_by_status = {name: 0 for name in ("queued", "running", "succeeded", "failed", "unpublished")}
    count_by_template_version: dict[str, int] = {}
    count_by_source_format: dict[str, int] = {}
    count_by_detected_schema_profile: dict[str, int] = {}
    for hospital_status in hospital_statuses:
        status = _item_status(hospital_status)
        if status in {"queued", "running", "failed"}:
            count_by_status[status] += 1
        if hospital_status["publication"] is not None:
            count_by_status["succeeded"] += 1
            version = hospital_status["publication"].get("template_version")
            if isinstance(version, str) and version:
                count_by_template_version[version] = count_by_template_version.get(version, 0) + 1
            source_format = hospital_status["publication"].get("source_format")
            if isinstance(source_format, str) and source_format:
                count_by_source_format[source_format] = count_by_source_format.get(source_format, 0) + 1
            detected_profile = hospital_status["publication"].get("detected_schema_profile")
            if isinstance(detected_profile, str) and detected_profile:
                count_by_detected_schema_profile[detected_profile] = (
                    count_by_detected_schema_profile.get(detected_profile, 0) + 1
                )
        else:
            count_by_status["unpublished"] += 1
    return {
        "total": len(hospital_statuses),
        **count_by_status,
        "template_versions": dict(sorted(count_by_template_version.items())),
        "source_formats": dict(sorted(count_by_source_format.items())),
        "detected_schema_profiles": dict(sorted(count_by_detected_schema_profile.items())),
    }


class FacilityLocationFilter(NamedTuple):
    """Normalized optional geographic filters for hospital price facility discovery."""

    state: str | None = None
    city: str | None = None
    zip_code: str | None = None

    @classmethod
    def from_raw(
        cls, *, state: str | None = None, city: str | None = None, zip_code: str | None = None
    ) -> FacilityLocationFilter | None:
        """Build a normalized FacilityLocationFilter or return None when no location filters are set."""
        norm_state = str(state or "").strip().upper() or None
        norm_city = str(city or "").strip().casefold() or None
        norm_zip = str(zip_code or "").strip()[:5] or None
        if not (norm_state or norm_city or norm_zip):
            return None
        return cls(state=norm_state, city=norm_city, zip_code=norm_zip)


class _StatusPageSpec(NamedTuple):
    normalized_query: str
    normalized_status: str | None
    normalized_cursor: str | None
    limit: int
    identity_query_only: bool
    include_metadata: bool
    location: FacilityLocationFilter | None


_US_STATE_CODE_BY_NAME: Mapping[str, str] = {
    "alabama": "AL",
    "alaska": "AK",
    "arizona": "AZ",
    "arkansas": "AR",
    "california": "CA",
    "colorado": "CO",
    "connecticut": "CT",
    "delaware": "DE",
    "district of columbia": "DC",
    "florida": "FL",
    "georgia": "GA",
    "hawaii": "HI",
    "idaho": "ID",
    "illinois": "IL",
    "indiana": "IN",
    "iowa": "IA",
    "kansas": "KS",
    "kentucky": "KY",
    "louisiana": "LA",
    "maine": "ME",
    "maryland": "MD",
    "massachusetts": "MA",
    "michigan": "MI",
    "minnesota": "MN",
    "mississippi": "MS",
    "missouri": "MO",
    "montana": "MT",
    "nebraska": "NE",
    "nevada": "NV",
    "new hampshire": "NH",
    "new jersey": "NJ",
    "new mexico": "NM",
    "new york": "NY",
    "north carolina": "NC",
    "north dakota": "ND",
    "ohio": "OH",
    "oklahoma": "OK",
    "oregon": "OR",
    "pennsylvania": "PA",
    "puerto rico": "PR",
    "rhode island": "RI",
    "south carolina": "SC",
    "south dakota": "SD",
    "tennessee": "TN",
    "texas": "TX",
    "utah": "UT",
    "vermont": "VT",
    "virginia": "VA",
    "washington": "WA",
    "west virginia": "WV",
    "wisconsin": "WI",
    "wyoming": "WY",
}
_VALID_US_STATE_CODES = frozenset(_US_STATE_CODE_BY_NAME.values())
_TRAILING_ZIP_RE = re.compile(r"(?:,?\s+|^)(\d{5})(?:-\d{4})?\s*$")
_STATE_NAME_PATTERNS = tuple(
    (code, re.compile(rf"(?:,\s*|\s+){re.escape(name)}\s*$", re.IGNORECASE))
    for name, code in sorted(_US_STATE_CODE_BY_NAME.items(), key=lambda pair: -len(pair[0]))
)
_TRAILING_STATE_CODE_RE = re.compile(r"(?:,\s*|\s+)([A-Z]{2})\s*$")
_STREET_SUFFIX_TAIL_RE = re.compile(
    r"(?:.*\b(?:st|street|ave|avenue|rd|road|blvd|boulevard|dr|drive|ln|lane|ct|court|pl|place|"
    r"way|pkwy|parkway|hwy|highway|cir|circle|ter|terrace|trl|trail|loop|expy|expressway|"
    r"ste|suite|fl|floor|bldg|building|apt|unit|box)\b\.?(?:\s+#?[A-Za-z0-9-]+)?\s+)",
    re.IGNORECASE,
)


def _normalize_city_name(raw_city: str) -> str:
    cleaned = re.sub(r"[^a-z0-9\s]", " ", raw_city.casefold())
    tokens = cleaned.split()
    if tokens and tokens[0] == "st":
        tokens[0] = "saint"
    return " ".join(tokens)


def _extract_trailing_state(prefix: str) -> tuple[str | None, str]:
    for state_code, pattern in _STATE_NAME_PATTERNS:
        matched = pattern.search(prefix)
        if matched is not None:
            return state_code, prefix[: matched.start()].rstrip(" ,")
    code_match = _TRAILING_STATE_CODE_RE.search(prefix)
    if code_match is not None and code_match.group(1) in _VALID_US_STATE_CODES:
        return code_match.group(1), prefix[: code_match.start()].rstrip(" ,")
    return None, prefix


def _parse_physical_address_location(address_text: str) -> tuple[str | None, str | None, str | None]:
    """Parse (normalized_city, state_code, zip5) strictly from the trailing postal section of an address."""
    cleaned = re.sub(r"\s+", " ", address_text).strip().rstrip(".")
    if not cleaned:
        return None, None, None
    cleaned = re.sub(r",?\s+(?:usa|united states(?: of america)?|us)\s*$", "", cleaned, flags=re.IGNORECASE).strip()
    parsed_zip: str | None = None
    zip_match = _TRAILING_ZIP_RE.search(cleaned)
    prefix = cleaned
    if zip_match is not None and zip_match.start() > 0:
        parsed_zip = zip_match.group(1)
        prefix = cleaned[: zip_match.start()].rstrip(" ,")
    parsed_state, city_prefix = _extract_trailing_state(prefix)
    parsed_city: str | None = None
    if parsed_state is not None or parsed_zip is not None:
        if "," in city_prefix:
            city_segment = city_prefix.rsplit(",", 1)[-1].strip()
        else:
            stripped = _STREET_SUFFIX_TAIL_RE.sub("", city_prefix).strip()
            city_segment = (
                stripped
                if stripped != city_prefix
                else ("" if any(ch.isdigit() for ch in city_prefix) else city_prefix)
            )
        norm_city = _normalize_city_name(city_segment)
        parsed_city = norm_city or None
    return parsed_city, parsed_state, parsed_zip


def _is_location_match(status_item: Mapping[str, Any], location: FacilityLocationFilter | None) -> bool:
    if location is None:
        return True
    metadata = status_item.get("metadata")
    if not isinstance(metadata, Mapping):
        return False
    address_text = str(metadata.get("hospital_address") or "")
    parsed_city, parsed_state, parsed_zip = _parse_physical_address_location(address_text)
    license_states = {
        str(st).strip().upper() for st in (metadata.get("source_license_states") or []) if str(st).strip()
    }
    if location.state:
        effective_state = parsed_state
        if effective_state is None and len(license_states) == 1:
            effective_state = next(iter(license_states))
        if effective_state != location.state:
            return False
    if location.city:
        target_city = _normalize_city_name(location.city)
        if not target_city or parsed_city != target_city:
            return False
    if location.zip_code:
        if parsed_zip != location.zip_code:
            return False
    return True


def _strip_internal_metadata(status_item: dict[str, Any], *, keep_metadata: bool) -> dict[str, Any]:
    if keep_metadata or "metadata" not in status_item:
        return status_item
    return {key: val for key, val in status_item.items() if key != "metadata"}


def _summaryless_status_page(
    hospital_groups: tuple[tuple[Mapping[str, str], ...], ...],
    rows_by_hospital_id: Mapping[str, Mapping[str, Any]],
    spec: _StatusPageSpec,
) -> dict[str, Any]:
    load_metadata = spec.include_metadata or spec.location is not None
    page_items: list[dict[str, Any]] = []
    for hospitals in hospital_groups:
        if spec.normalized_cursor and hospitals[0]["hospital_id"] <= spec.normalized_cursor:
            continue
        if not _is_registry_group_match(hospitals, spec.normalized_query, identity_query_only=spec.identity_query_only):
            continue
        status_item = _status_item(hospitals, rows_by_hospital_id, load_metadata)
        if not _is_status_match(status_item, spec.normalized_status):
            continue
        if spec.location is not None and not _is_location_match(status_item, spec.location):
            continue
        page_items.append(_strip_internal_metadata(status_item, keep_metadata=spec.include_metadata))
        if len(page_items) > spec.limit:
            break
    has_more = len(page_items) > spec.limit
    page_slice = page_items[: spec.limit]
    return {
        "items": page_slice,
        "next_cursor": page_slice[-1]["hospital_id"] if has_more and page_slice else None,
        "summary": None,
    }


def _summarized_status_page(
    hospital_groups: tuple[tuple[Mapping[str, str], ...], ...],
    rows_by_hospital_id: Mapping[str, Mapping[str, Any]],
    spec: _StatusPageSpec,
) -> dict[str, Any]:
    load_metadata = spec.include_metadata or spec.location is not None
    status_items = [
        _status_item(hospitals, rows_by_hospital_id, load_metadata)
        for hospitals in hospital_groups
        if _is_registry_group_match(hospitals, spec.normalized_query, identity_query_only=spec.identity_query_only)
    ]
    if spec.location is not None:
        status_items = [item for item in status_items if _is_location_match(item, spec.location)]
    summary = _summary(status_items)
    filtered_items = [
        _strip_internal_metadata(item, keep_metadata=spec.include_metadata)
        for item in status_items
        if _is_status_match(item, spec.normalized_status)
    ]
    if spec.normalized_cursor:
        filtered_items = [item for item in filtered_items if item["hospital_id"] > spec.normalized_cursor]
    page_items = filtered_items[: spec.limit + 1]
    has_more = len(page_items) > spec.limit
    page_slice = page_items[: spec.limit]
    return {
        "items": page_slice,
        "next_cursor": page_slice[-1]["hospital_id"] if has_more and page_slice else None,
        "summary": summary,
    }


async def list_hospital_price_status_page(
    *,
    query: str | None = None,
    status: str | None = None,
    cursor: str | None = None,
    limit: int = DEFAULT_HOSPITAL_PRICE_PAGE_SIZE,
    identity_query_only: bool = False,
    include_metadata: bool = False,
    include_summary: bool | None = None,
    location: FacilityLocationFilter | None = None,
) -> dict[str, Any]:
    """Return reviewed registry rows with latest attempt, LKG, and optional geographic filters."""

    limit = hospital_price_page_limit(limit)
    normalized_status = str(status or "").strip().lower() or None
    if normalized_status not in {None, "unpublished", "succeeded", *_ATTEMPT_STATUSES}:
        raise ValueError("status is invalid")
    normalized_cursor = str(cursor or "").strip() or None
    if normalized_cursor and _CURSOR_PATTERN.fullmatch(normalized_cursor) is None:
        raise ValueError("cursor is invalid")
    normalized_query = str(query or "").strip().casefold()
    wants_summary = (not identity_query_only) if include_summary is None else include_summary
    hospital_groups, rows_by_hospital_id = await asyncio.gather(
        asyncio.to_thread(hospital_hpt_registry_groups),
        _load_status_rows_by_hospital_id(
            include_metadata=(include_metadata or location is not None),
            use_epoch_cache=identity_query_only,
        ),
    )
    page_spec = _StatusPageSpec(
        normalized_query=normalized_query,
        normalized_status=normalized_status,
        normalized_cursor=normalized_cursor,
        limit=limit,
        identity_query_only=identity_query_only,
        include_metadata=include_metadata,
        location=location,
    )
    page_builder = _summarized_status_page if wants_summary else _summaryless_status_page
    return page_builder(hospital_groups, rows_by_hospital_id, page_spec)
